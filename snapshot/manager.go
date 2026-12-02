package snapshot

import (
	"cmp"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"math"
	"slices"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
)

// MaxTransfer mirrors the live data plane: one request moves at most 1 MiB.
const MaxTransfer = 1 << 20

// Manager creates, deletes and serves read-only snapshots of a volume. Writes
// keep flowing to the live volume; the driver's copy-on-write layer pins every
// snapshot to the committed write boundary at which it was taken.
type Manager struct {
	store  *ledger.Store
	device driver.Device
}

func New(store *ledger.Store, device driver.Device) *Manager {
	return &Manager{store: store, device: device}
}

// CreateSpec is the request shape accepted over HTTP.
type CreateSpec struct {
	Name string `json:"name"`
}

type ConnectSpec struct {
	Node string `json:"node"`
}

func (m *Manager) snapshot(volume, name string) (ledger.Snapshot, ledger.SnapshotAttachment, ledger.SnapshotAttachIntent, error) {
	key := ledger.SnapshotKey(volume, name)
	var snap ledger.Snapshot
	var active ledger.SnapshotAttachment
	var pending ledger.SnapshotAttachIntent
	err := m.store.Inspect(func(s *ledger.State) error {
		snap = s.Snapshots[key]
		active = s.SnapAttachments[key]
		pending = s.SnapAttachIntents[key]
		return nil
	})
	return snap, active, pending, err
}

// Create pins the current committed bytes of a live volume. The volume may be
// attached and actively written. The physical snapshot arms copy-on-write
// before its ledger record is published, so a crash between the two leaves at
// worst an unreferenced physical snapshot that startup sweeps away; it can
// never publish a snapshot whose recorded boundary drifts forward.
func (m *Manager) Create(volume string, spec CreateSpec) (ledger.Snapshot, error) {
	if err := ledger.ValidateName("snapshot", spec.Name); err != nil {
		return ledger.Snapshot{}, err
	}
	if err := ledger.ValidateName("volume", volume); err != nil {
		return ledger.Snapshot{}, err
	}
	key := ledger.SnapshotKey(volume, spec.Name)
	var v ledger.Volume
	var existing ledger.Snapshot
	if err := m.store.Inspect(func(s *ledger.State) error {
		v = s.Volumes[volume]
		existing = s.Snapshots[key]
		return nil
	}); err != nil {
		return ledger.Snapshot{}, err
	}
	if v.ID == "" || v.Device != volume {
		return ledger.Snapshot{}, fmt.Errorf("%w: volume %q", ledger.ErrNotFound, volume)
	}
	// A snapshot may be taken while the volume is attached and being written,
	// but only from a live device: Available inventory has never been written
	// and Deleted volumes have no files.
	if v.Phase != ledger.Allocated && v.Phase != ledger.Reclaiming {
		return ledger.Snapshot{}, fmt.Errorf("%w: volume %q is %s", ledger.ErrConflict, volume, v.Phase)
	}
	if existing.Name != "" {
		return existing, nil
	}
	info, err := m.device.SnapshotCreate(driver.SnapshotRequest{Volume: volume, Name: spec.Name})
	if err != nil {
		return ledger.Snapshot{}, fmt.Errorf("create snapshot %s: %w", key, err)
	}
	var result ledger.Snapshot
	err = m.store.Update("snapshot.publish", key, func(s *ledger.State) error {
		fresh := s.Volumes[volume]
		if fresh.ID == "" || fresh.Bytes != info.Bytes {
			return fmt.Errorf("%w: snapshot volume changed", ledger.ErrConflict)
		}
		if _, published := s.Snapshots[key]; published {
			return fmt.Errorf("%w: snapshot %q already published", ledger.ErrConflict, key)
		}
		result = ledger.Snapshot{Name: spec.Name, Volume: volume, Bytes: info.Bytes, Revision: s.Revision}
		s.Snapshots[key] = result
		return nil
	})
	if err != nil {
		// Best effort: remove the physical snapshot we just created.
		_, _ = m.device.SnapshotDelete(driver.SnapshotRequest{Volume: volume, Name: spec.Name})
		return ledger.Snapshot{}, err
	}
	return result, nil
}

// Delete removes one snapshot and its private pre-images. Other snapshots and
// the live volume are untouched because their blocks live in separate files.
// The ledger record is removed first, so a crash before or after the physical
// unlink leaves no attached reference to a half-deleted snapshot; the startup
// sweep finishes any orphan physical directory.
func (m *Manager) Delete(volume, name string) (ledger.Snapshot, error) {
	if err := ledger.ValidateName("snapshot", name); err != nil {
		return ledger.Snapshot{}, err
	}
	key := ledger.SnapshotKey(volume, name)
	var existing ledger.Snapshot
	if err := m.store.Inspect(func(s *ledger.State) error {
		existing = s.Snapshots[key]
		return nil
	}); err != nil {
		return ledger.Snapshot{}, err
	}
	if existing.Name == "" {
		return ledger.Snapshot{}, fmt.Errorf("%w: snapshot %q", ledger.ErrNotFound, key)
	}
	err := m.store.Update("snapshot.delete", key, func(s *ledger.State) error {
		if s.Snapshots[key] != existing {
			return fmt.Errorf("%w: snapshot delete precondition changed", ledger.ErrConflict)
		}
		if _, attached := s.SnapAttachments[key]; attached {
			return fmt.Errorf("%w: snapshot %q is attached", ledger.ErrConflict, key)
		}
		if _, open := s.SnapAttachIntents[key]; open {
			return fmt.Errorf("%w: snapshot %q has a pending attachment", ledger.ErrConflict, key)
		}
		delete(s.Snapshots, key)
		delete(s.SnapEpochs, key)
		return nil
	})
	if err != nil {
		return ledger.Snapshot{}, err
	}
	// The ledger no longer references the snapshot, so its storage may be
	// reclaimed. Failure here is finished by the next startup sweep.
	if _, err := m.device.SnapshotDelete(driver.SnapshotRequest{Volume: volume, Name: name}); err != nil {
		return ledger.Snapshot{}, fmt.Errorf("delete snapshot %s: %w", key, err)
	}
	return existing, nil
}

// Attach fences a read-only reader. Snapshot attachments keep a separate epoch
// space so they never disturb the live volume's own attachment epoch.
func (m *Manager) Attach(volume, name string, spec ConnectSpec) (ledger.SnapshotAttachment, error) {
	if err := ledger.ValidateName("node", spec.Node); err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	snap, active, pending, err := m.snapshot(volume, name)
	if err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	if snap.Name == "" {
		return ledger.SnapshotAttachment{}, fmt.Errorf("%w: snapshot %q", ledger.ErrNotFound, ledger.SnapshotKey(volume, name))
	}
	var node ledger.Node
	if err := m.store.Inspect(func(s *ledger.State) error {
		node = s.Nodes[spec.Node]
		return nil
	}); err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	if node.Name == "" {
		return ledger.SnapshotAttachment{}, fmt.Errorf("%w: node %q", ledger.ErrNotFound, spec.Node)
	}
	if active.Volume != "" {
		if active.Node == spec.Node {
			return active, nil
		}
		return ledger.SnapshotAttachment{}, fmt.Errorf("%w: snapshot %q already attached to %q", ledger.ErrFenced, ledger.SnapshotKey(volume, name), active.Node)
	}
	key := ledger.SnapshotKey(volume, name)
	if pending.Key != "" {
		if pending.Target.Node == spec.Node {
			return m.completeAttach(key)
		}
		return ledger.SnapshotAttachment{}, fmt.Errorf("%w: snapshot attachment transition pending", ledger.ErrConflict)
	}
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	token := hex.EncodeToString(entropy[:])
	err = m.store.Update("snapshot.attach.begin", key, func(s *ledger.State) error {
		if s.Snapshots[key] != snap || s.SnapAttachments[key].Volume != "" || s.SnapAttachIntents[key].Key != "" {
			return fmt.Errorf("%w: snapshot attach precondition changed", ledger.ErrConflict)
		}
		if s.SnapEpochs[key] == math.MaxUint64 {
			return fmt.Errorf("%w: snapshot attach epoch exhausted", ledger.ErrExhausted)
		}
		epoch := s.SnapEpochs[key] + 1
		s.SnapEpochs[key] = epoch
		target := ledger.SnapshotAttachment{
			Volume: snap.Volume, Name: snap.Name, Node: spec.Node, Epoch: epoch, Token: token,
			AttachKey: ledger.SnapshotAttachKey(snap.Volume, snap.Name, epoch),
		}
		s.SnapAttachIntents[key] = ledger.SnapshotAttachIntent{
			Action: ledger.Connect, Key: target.AttachKey, Volume: snap.Volume, Name: snap.Name, Target: target,
		}
		return nil
	})
	if err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	return m.completeAttach(key)
}

func (m *Manager) completeAttach(key string) (ledger.SnapshotAttachment, error) {
	var intent ledger.SnapshotAttachIntent
	if err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.SnapAttachIntents[key]
		return nil
	}); err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	if intent.Key == "" {
		var active ledger.SnapshotAttachment
		if err := m.store.Inspect(func(s *ledger.State) error {
			active = s.SnapAttachments[key]
			return nil
		}); err != nil {
			return ledger.SnapshotAttachment{}, err
		}
		if active.Volume != "" {
			return active, nil
		}
		return ledger.SnapshotAttachment{}, fmt.Errorf("%w: no pending snapshot attach for %q", ledger.ErrNotFound, key)
	}
	if err := m.device.SnapshotConnect(driver.SnapshotConnectRequest{
		Key: intent.Key, Volume: intent.Volume, Name: intent.Name,
		Target: driver.Access{Node: intent.Target.Node, Epoch: intent.Target.Epoch},
	}); err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	var result ledger.SnapshotAttachment
	err := m.store.Update("snapshot.attach.publish", key, func(s *ledger.State) error {
		if s.SnapAttachIntents[key] != intent {
			return fmt.Errorf("%w: snapshot attach intent changed", ledger.ErrConflict)
		}
		result = intent.Target
		s.SnapAttachments[key] = result
		delete(s.SnapAttachIntents, key)
		return nil
	})
	if err != nil {
		return ledger.SnapshotAttachment{}, err
	}
	return result, nil
}

func (m *Manager) Detach(volume, name string, credential attach.Credential) error {
	if err := ledger.ValidateName("node", credential.Node); err != nil {
		return err
	}
	key := ledger.SnapshotKey(volume, name)
	var active ledger.SnapshotAttachment
	if err := m.store.Inspect(func(s *ledger.State) error {
		active = s.SnapAttachments[key]
		return nil
	}); err != nil {
		return err
	}
	if !matches(active, credential) {
		return fmt.Errorf("%w: snapshot %q has no matching active attachment", ledger.ErrFenced, key)
	}
	if err := m.device.SnapshotDisconnect(driver.SnapshotDisconnectRequest{
		Key: "snap-detach-" + active.AttachKey, Volume: active.Volume, Name: active.Name,
		Previous: driver.Access{Node: active.Node, Epoch: active.Epoch},
	}); err != nil {
		return err
	}
	return m.store.Update("snapshot.detach", key, func(s *ledger.State) error {
		if s.SnapAttachments[key] != active {
			return fmt.Errorf("%w: snapshot attachment changed", ledger.ErrConflict)
		}
		delete(s.SnapAttachments, key)
		return nil
	})
}

func (m *Manager) Read(volume, name string, credential attach.Credential, offset int64, length int) ([]byte, error) {
	key := ledger.SnapshotKey(volume, name)
	var snap ledger.Snapshot
	var active ledger.SnapshotAttachment
	err := m.store.Inspect(func(s *ledger.State) error {
		snap = s.Snapshots[key]
		active = s.SnapAttachments[key]
		if snap.Name == "" {
			return fmt.Errorf("%w: snapshot %q", ledger.ErrNotFound, key)
		}
		if _, pending := s.SnapAttachIntents[key]; pending {
			return fmt.Errorf("%w: snapshot %q has a pending attachment", ledger.ErrFenced, key)
		}
		if !matches(active, credential) {
			return fmt.Errorf("%w: snapshot %q has no matching active attachment", ledger.ErrFenced, key)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if length < 0 || length > MaxTransfer || offset < 0 || offset > snap.Bytes || int64(length) > snap.Bytes-offset {
		return nil, fmt.Errorf("%w: snapshot read outside the snapshot or transfer limit", ledger.ErrInvalid)
	}
	result := make([]byte, length)
	if err := m.device.SnapshotRead(snap.Volume, snap.Name, driver.Access{Node: active.Node, Epoch: active.Epoch}, offset, result); err != nil {
		return nil, fmt.Errorf("read snapshot %s: %w", key, err)
	}
	return result, nil
}

func matches(a ledger.SnapshotAttachment, c attach.Credential) bool {
	return c.Node != "" && c.Epoch != 0 && a.Volume != "" && c.Node == a.Node && c.Epoch == a.Epoch &&
		c.Token != "" && subtle.ConstantTimeCompare([]byte(c.Token), []byte(a.Token)) == 1
}

func (m *Manager) Get(volume, name string) (ledger.Snapshot, error) {
	snap, _, _, err := m.snapshot(volume, name)
	if err != nil {
		return ledger.Snapshot{}, err
	}
	if snap.Name == "" {
		return ledger.Snapshot{}, fmt.Errorf("%w: snapshot %q", ledger.ErrNotFound, ledger.SnapshotKey(volume, name))
	}
	return snap, nil
}

// List returns snapshots, optionally filtered to one volume, sorted by volume
// then name.
func (m *Manager) List(volume string) ([]ledger.Snapshot, error) {
	result := []ledger.Snapshot{}
	err := m.store.Inspect(func(s *ledger.State) error {
		for _, snap := range s.Snapshots {
			if volume == "" || snap.Volume == volume {
				result = append(result, snap)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(result, func(a, b ledger.Snapshot) int {
		if byVolume := cmp.Compare(a.Volume, b.Volume); byVolume != 0 {
			return byVolume
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return result, nil
}

// Attachment returns the active read-only attachment of a snapshot.
func (m *Manager) Attachment(volume, name string) (ledger.SnapshotAttachment, bool) {
	var active ledger.SnapshotAttachment
	m.store.Inspect(func(s *ledger.State) error {
		active = s.SnapAttachments[ledger.SnapshotKey(volume, name)]
		return nil
	})
	return active, active.Volume != ""
}

// Recover finishes attachment intents and removes any physical snapshot that
// has no ledger record. The latter arises when a crash lands between the
// physical create and its ledger publication, or between a ledger delete and
// the physical unlink.
func (m *Manager) Recover() error {
	var attaches []string
	var committed map[string]bool
	if err := m.store.Inspect(func(s *ledger.State) error {
		committed = make(map[string]bool, len(s.Snapshots))
		for key := range s.Snapshots {
			committed[key] = true
		}
		for key := range s.SnapAttachIntents {
			attaches = append(attaches, key)
		}
		return nil
	}); err != nil {
		return err
	}
	slices.Sort(attaches)
	for _, key := range attaches {
		if _, err := m.completeAttach(key); err != nil {
			return err
		}
	}
	return m.reconcilePhysical(committed)
}

// reconcilePhysical removes unreferenced snapshot directories. A snapshot the
// ledger still records is never removed.
func (m *Manager) reconcilePhysical(committed map[string]bool) error {
	var volumes []string
	if err := m.store.Inspect(func(s *ledger.State) error {
		for id := range s.Volumes {
			volumes = append(volumes, id)
		}
		return nil
	}); err != nil {
		return err
	}
	slices.Sort(volumes)
	for _, volume := range volumes {
		if !validVolume(volume) {
			continue
		}
		listed, err := m.device.SnapshotList(volume)
		if err != nil {
			return err
		}
		for _, info := range listed {
			if !committed[ledger.SnapshotKey(volume, info.Name)] {
				if _, err := m.device.SnapshotDelete(driver.SnapshotRequest{Volume: volume, Name: info.Name}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validVolume(id string) bool {
	return ledger.ValidDeviceID(id)
}
