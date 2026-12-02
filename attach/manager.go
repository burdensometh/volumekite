package attach

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"

	"volumekite/driver"
	"volumekite/ledger"
)

type Manager struct {
	store  *ledger.Store
	device driver.Device
}

func New(store *ledger.Store, device driver.Device) *Manager {
	return &Manager{store: store, device: device}
}

type ConnectSpec struct {
	Node     string      `json:"node"`
	Previous *Credential `json:"previous,omitempty"`
}

type Credential struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
	Token string `json:"token"`
}

func (c Credential) matches(a ledger.Attachment) bool {
	return c.Node != "" && c.Node == a.Node && c.Epoch == a.Epoch &&
		c.Token != "" && subtle.ConstantTimeCompare([]byte(c.Token), []byte(a.Token)) == 1
}

func (m *Manager) Connect(id string, req ConnectSpec) (ledger.Attachment, error) {
	v, active, pending, node, err := m.target(id, req.Node)
	if err != nil {
		return ledger.Attachment{}, err
	}
	if node.Name == "" {
		return ledger.Attachment{}, fmt.Errorf("%w: node %q", ledger.ErrNotFound, req.Node)
	}
	if node.Zone != v.Zone {
		return ledger.Attachment{}, fmt.Errorf("%w: volume %q is in %s, node %q is in %s", ledger.ErrConflict, id, v.Zone, req.Node, node.Zone)
	}
	if pending.Key != "" {
		if pending.Action == ledger.Connect && pending.Target.Node == req.Node && connectRetry(pending.Previous, req.Previous) {
			return m.Complete(id)
		}
		return ledger.Attachment{}, fmt.Errorf("%w: attach transition pending on %q", ledger.ErrConflict, id)
	}
	if active.Node == req.Node && req.Previous == nil {
		return active, nil
	}
	if active.Node == req.Node && req.Previous != nil && req.Previous.matches(active) {
		return active, nil
	}
	if active.Node == req.Node && req.Previous != nil {
		ok, err := m.repliedHandoff(active, *req.Previous)
		if err != nil || ok {
			return active, err
		}
	}
	if !connectRetry(active, req.Previous) {
		return ledger.Attachment{}, fmt.Errorf("%w: switching attachment needs the current credential", ledger.ErrFenced)
	}
	if err := m.beginConnect(v, active, req.Node); err != nil {
		return ledger.Attachment{}, err
	}
	return m.Complete(id)
}

func connectRetry(active ledger.Attachment, previous *Credential) bool {
	if active.Empty() {
		return previous == nil
	}
	return previous != nil && previous.matches(active)
}

func (m *Manager) target(id, nodeName string) (ledger.Volume, ledger.Attachment, ledger.AttachIntent, ledger.Node, error) {
	var volume ledger.Volume
	var previous ledger.Attachment
	var pending ledger.AttachIntent
	var node ledger.Node
	err := m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		if volume.ID == "" {
			return fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
		}
		if volume.Phase != ledger.Allocated {
			return fmt.Errorf("%w: volume %q is %s", ledger.ErrConflict, id, volume.Phase)
		}
		previous = s.Attachments[id]
		pending = s.AttachIntents[id]
		node = s.Nodes[nodeName]
		return nil
	})
	return volume, previous, pending, node, err
}

func (m *Manager) beginConnect(v ledger.Volume, previous ledger.Attachment, node string) error {
	if err := m.verifyLayout(v); err != nil {
		return err
	}
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return err
	}
	token := hex.EncodeToString(entropy[:])
	return m.store.Update("attach.begin", v.ID, func(s *ledger.State) error {
		if s.Attachments[v.ID] != previous || s.AttachIntents[v.ID].Key != "" || !ledger.SameVolume(s.Volumes[v.ID], v) {
			return fmt.Errorf("%w: attach precondition changed", ledger.ErrConflict)
		}
		if s.Epochs[v.ID] == math.MaxUint64 {
			return fmt.Errorf("%w: attach epoch exhausted", ledger.ErrExhausted)
		}
		epoch := s.Epochs[v.ID] + 1
		key := "attach-" + v.ID + "-" + strconv.FormatUint(epoch, 10)
		if geometry, striped := v.Geometry(); striped {
			key = ledger.ChildAttachKey(geometry.Stripes[0].Device, epoch)
		}
		target := ledger.Attachment{Volume: v.ID, Node: node, Epoch: epoch, Token: token, AttachKey: key}
		s.Epochs[v.ID] = epoch
		s.AttachIntents[v.ID] = ledger.AttachIntent{
			Action:   ledger.Connect,
			Key:      key,
			Volume:   v.ID,
			Target:   target,
			Previous: previous,
		}
		return nil
	})
}

// verifyLayout checks every backing device against the volume's frozen layout.
func (m *Manager) verifyLayout(v ledger.Volume) error {
	if geometry, striped := v.Geometry(); striped {
		if err := geometry.ValidateGeometry(); err != nil {
			return err
		}
		for _, stripe := range geometry.Stripes {
			layout, err := m.device.Describe(stripe.Device)
			if err != nil {
				return fmt.Errorf("describe stripe %s: %w", stripe.Device, err)
			}
			if layout != (driver.Layout{ID: stripe.Device, Bytes: stripe.Bytes}) {
				return fmt.Errorf("%w: stripe device no longer matches volume %q", ledger.ErrConflict, v.ID)
			}
		}
		return nil
	}
	layout, err := m.device.Describe(v.Device)
	if err != nil {
		return fmt.Errorf("describe attach device: %w", err)
	}
	if layout != (driver.Layout{ID: v.Device, Bytes: v.Bytes}) {
		return fmt.Errorf("%w: device layout no longer matches volume %q", ledger.ErrConflict, v.ID)
	}
	return nil
}

func (m *Manager) Disconnect(id string, credential Credential) (ledger.DeviceReceipt, error) {
	v, active, pending, _, err := m.target(id, credential.Node)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	key := "detach-attach-" + id + "-" + strconv.FormatUint(credential.Epoch, 10)
	if len(v.Stripes) != 0 {
		key = ledger.ChildDetachKey(v.Stripes[0].Device, credential.Epoch)
	}
	if !credential.matches(active) {
		return m.repliedDetach(key, credential)
	}
	if pending.Key != "" {
		if pending.Key != key || pending.Action != ledger.Disconnect {
			return ledger.DeviceReceipt{}, fmt.Errorf("%w: attachment transition pending", ledger.ErrConflict)
		}
	} else {
		err := m.store.Update("detach.begin", id, func(s *ledger.State) error {
			if s.Attachments[id] != active || s.AttachIntents[id].Key != "" {
				return fmt.Errorf("%w: detach precondition changed", ledger.ErrConflict)
			}
			s.AttachIntents[id] = ledger.AttachIntent{
				Action:   ledger.Disconnect,
				Key:      key,
				Volume:   id,
				Target:   active,
				Previous: active,
			}
			return nil
		})
		if err != nil {
			return ledger.DeviceReceipt{}, err
		}
	}
	if _, err := m.Complete(id); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	var receipt ledger.DeviceReceipt
	err = m.store.Inspect(func(s *ledger.State) error {
		receipt = s.DeviceReceipts[key]
		return nil
	})
	return receipt, err
}

func (m *Manager) Complete(id string) (ledger.Attachment, error) {
	var intent ledger.AttachIntent
	var v ledger.Volume
	err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.AttachIntents[id]
		v = s.Volumes[id]
		return nil
	})
	if err != nil {
		return ledger.Attachment{}, err
	}
	if intent.Key == "" {
		return ledger.Attachment{}, fmt.Errorf("%w: no pending attach for %q", ledger.ErrNotFound, id)
	}
	receipts, err := m.physical(v, intent)
	if err != nil {
		return ledger.Attachment{}, err
	}
	var result ledger.Attachment
	err = m.store.Update("attach.publish", id, func(s *ledger.State) error {
		if s.AttachIntents[id] != intent {
			return fmt.Errorf("%w: attach intent changed", ledger.ErrConflict)
		}
		for _, receipt := range receipts {
			if err := s.PutDeviceReceipt(receipt); err != nil {
				return err
			}
		}
		if err := s.PublishAttachmentChange(intent, physicalReceipts(receipts)); err != nil {
			return err
		}
		if intent.Action == ledger.Connect {
			result = intent.Target
			s.Attachments[id] = result
		} else {
			delete(s.Attachments, id)
		}
		delete(s.AttachIntents, id)
		return nil
	})
	if err != nil {
		return ledger.Attachment{}, err
	}
	return result, nil
}

// physical applies an attach transition to every backing device. A striped
// volume is fenced as one unit: the first child carries the ledger receipt and
// every other child is moved with the same epoch and marker.
func (m *Manager) physical(v ledger.Volume, intent ledger.AttachIntent) ([]ledger.DeviceReceipt, error) {
	previous := deviceAccess(intent.Previous)
	geometry, striped := v.Geometry()
	if !striped {
		switch intent.Action {
		case ledger.Connect:
			receipt, err := m.device.Connect(driver.ConnectRequest{
				Key: intent.Key, Device: v.Device, Target: deviceAccess(intent.Target), Previous: previous,
			})
			return []ledger.DeviceReceipt{receipt}, err
		case ledger.Disconnect:
			receipt, err := m.device.Disconnect(driver.DisconnectRequest{
				Key: intent.Key, Device: v.Device, Previous: previous,
			})
			return []ledger.DeviceReceipt{receipt}, err
		default:
			return nil, fmt.Errorf("%w: unrecognized attach action", ledger.ErrInvalid)
		}
	}
	compound, ok := m.device.(driver.Compound)
	if !ok {
		return nil, fmt.Errorf("%w: device driver cannot fence a striped volume", ledger.ErrConflict)
	}
	devices := make([]string, len(geometry.Stripes))
	for i, stripe := range geometry.Stripes {
		devices[i] = stripe.Device
	}
	switch intent.Action {
	case ledger.Connect:
		keys := make([]string, len(devices))
		for i, device := range devices {
			keys[i] = ledger.ChildAttachKey(device, intent.Target.Epoch)
		}
		return compound.ConnectAll(keys, devices, deviceAccess(intent.Target), previous)
	case ledger.Disconnect:
		keys := make([]string, len(devices))
		for i, device := range devices {
			keys[i] = ledger.ChildDetachKey(device, intent.Previous.Epoch)
		}
		return compound.DisconnectAll(keys, devices, previous)
	default:
		return nil, fmt.Errorf("%w: unrecognized attach action", ledger.ErrInvalid)
	}
}

// physicalReceipts is the first backing device receipt of an attach transition.
func physicalReceipts(receipts []ledger.DeviceReceipt) ledger.DeviceReceipt {
	if len(receipts) == 0 {
		return ledger.DeviceReceipt{}
	}
	return receipts[0]
}

func deviceAccess(a ledger.Attachment) driver.Access {
	return driver.Access{Node: a.Node, Epoch: a.Epoch}
}
