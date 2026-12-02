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
	// ReadOnly requests an independent shared-read session. It is only
	// valid on a volume whose storage class selected shared reads.
	ReadOnly bool `json:"readOnly,omitempty"`
}

type Credential struct {
	Node     string `json:"node"`
	Epoch    uint64 `json:"epoch"`
	Token    string `json:"token"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

func (c Credential) matches(a ledger.Attachment) bool {
	return c.Node != "" && c.Node == a.Node && c.Epoch == a.Epoch &&
		c.Token != "" && subtle.ConstantTimeCompare([]byte(c.Token), []byte(a.Token)) == 1 &&
		c.ReadOnly == a.ReadOnly
}

func (m *Manager) Connect(id string, req ConnectSpec) (ledger.Attachment, error) {
	v, active, readers, pending, node, err := m.target(id, req.Node)
	if err != nil {
		return ledger.Attachment{}, err
	}
	if node.Name == "" {
		return ledger.Attachment{}, fmt.Errorf("%w: node %q", ledger.ErrNotFound, req.Node)
	}
	if node.Zone != v.Zone {
		return ledger.Attachment{}, fmt.Errorf("%w: volume %q is in %s, node %q is in %s", ledger.ErrConflict, id, v.Zone, req.Node, node.Zone)
	}
	if req.ReadOnly && !v.SharedRead {
		return ledger.Attachment{}, fmt.Errorf("%w: volume %q does not allow read-only attachments", ledger.ErrConflict, id)
	}
	if pending.Key != "" {
		if pending.Action == ledger.Connect && pending.Target.Node == req.Node && connectRetry(pending.Previous, req.Previous) && !req.ReadOnly {
			return m.Complete(id)
		}
		return ledger.Attachment{}, fmt.Errorf("%w: attach transition pending on %q", ledger.ErrConflict, id)
	}
	if req.ReadOnly {
		return m.connectReader(id, v, readers, req)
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
	if len(readers) != 0 {
		return ledger.Attachment{}, fmt.Errorf("%w: volume %q has read-only attachments", ledger.ErrConflict, id)
	}
	if err := m.beginConnect(v, active, readers, req.Node); err != nil {
		return ledger.Attachment{}, err
	}
	return m.Complete(id)
}

func (m *Manager) connectReader(id string, v ledger.Volume, readers map[string]ledger.Attachment, req ConnectSpec) (ledger.Attachment, error) {
	var previous ledger.Attachment
	if req.Previous != nil {
		// Re-attaching an existing reader returns the same session.
		for _, a := range readers {
			if req.Previous.matches(a) {
				return a, nil
			}
		}
		if req.Previous.Node != req.Node {
			return ledger.Attachment{}, fmt.Errorf("%w: read-only attachment belongs to another node", ledger.ErrFenced)
		}
	}
	token, err := newToken()
	if err != nil {
		return ledger.Attachment{}, err
	}
	err = m.store.Update("attach.shared.begin", id, func(s *ledger.State) error {
		if s.Volumes[id] != v || s.AttachIntents[id].Key != "" {
			return fmt.Errorf("%w: shared attach precondition changed", ledger.ErrConflict)
		}
		if !s.Attachments[id].Empty() {
			return fmt.Errorf("%w: volume %q has an exclusive attachment", ledger.ErrConflict, id)
		}
		if s.Epochs[id] == math.MaxUint64 {
			return fmt.Errorf("%w: attach epoch exhausted", ledger.ErrExhausted)
		}
		epoch := s.Epochs[id] + 1
		key := attachmentKey(id, epoch)
		s.Epochs[id] = epoch
		s.AttachIntents[id] = ledger.AttachIntent{
			Action:   ledger.AttachShared,
			Key:      key,
			Volume:   id,
			Target:   ledger.Attachment{Volume: id, Node: req.Node, Epoch: epoch, Token: token, AttachKey: key, ReadOnly: true},
			Previous: previous,
		}
		return nil
	})
	if err != nil {
		return ledger.Attachment{}, err
	}
	return m.Complete(id)
}

func newToken() (string, error) {
	var entropy [24]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(entropy[:]), nil
}

func attachmentKey(id string, epoch uint64) string {
	return "attach-" + id + "-" + strconv.FormatUint(epoch, 10)
}

func connectRetry(active ledger.Attachment, previous *Credential) bool {
	if active.Empty() {
		return previous == nil
	}
	return previous != nil && previous.matches(active)
}

func (m *Manager) target(id, nodeName string) (ledger.Volume, ledger.Attachment, map[string]ledger.Attachment, ledger.AttachIntent, ledger.Node, error) {
	var volume ledger.Volume
	var previous ledger.Attachment
	var readers map[string]ledger.Attachment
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
		readers = make(map[string]ledger.Attachment)
		for key, a := range s.SharedAttachments {
			if a.Volume == id {
				readers[key] = a
			}
		}
		pending = s.AttachIntents[id]
		node = s.Nodes[nodeName]
		return nil
	})
	return volume, previous, readers, pending, node, err
}

func (m *Manager) beginConnect(v ledger.Volume, previous ledger.Attachment, readers map[string]ledger.Attachment, node string) error {
	layout, err := m.device.Describe(v.Device)
	if err != nil {
		return fmt.Errorf("describe attach device: %w", err)
	}
	if layout != (driver.Layout{ID: v.Device, Bytes: v.Bytes}) {
		return fmt.Errorf("%w: device layout no longer matches volume %q", ledger.ErrConflict, v.ID)
	}
	token, err := newToken()
	if err != nil {
		return err
	}
	return m.store.Update("attach.begin", v.ID, func(s *ledger.State) error {
		if s.Attachments[v.ID] != previous || s.AttachIntents[v.ID].Key != "" || s.Volumes[v.ID] != v {
			return fmt.Errorf("%w: attach precondition changed", ledger.ErrConflict)
		}
		for key := range readers {
			if s.SharedAttachments[key] != readers[key] {
				return fmt.Errorf("%w: shared readers changed", ledger.ErrConflict)
			}
		}
		if s.Epochs[v.ID] == math.MaxUint64 {
			return fmt.Errorf("%w: attach epoch exhausted", ledger.ErrExhausted)
		}
		epoch := s.Epochs[v.ID] + 1
		key := attachmentKey(v.ID, epoch)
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

func (m *Manager) Disconnect(id string, credential Credential) (ledger.DeviceReceipt, error) {
	_, active, readers, pending, _, err := m.target(id, credential.Node)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if credential.ReadOnly {
		return m.disconnectReader(id, readers, pending, credential)
	}
	key := "detach-" + attachmentKey(id, credential.Epoch)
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

func (m *Manager) disconnectReader(id string, readers map[string]ledger.Attachment, pending ledger.AttachIntent, credential Credential) (ledger.DeviceReceipt, error) {
	key := "detach-" + attachmentKey(id, credential.Epoch)
	var current ledger.Attachment
	for _, a := range readers {
		if credential.matches(a) {
			current = a
			break
		}
	}
	if current.Empty() {
		return m.repliedDetach(key, credential)
	}
	if pending.Key != "" {
		if pending.Key != key || pending.Action != ledger.DetachShared {
			return ledger.DeviceReceipt{}, fmt.Errorf("%w: attachment transition pending", ledger.ErrConflict)
		}
	} else {
		err := m.store.Update("detach.shared.begin", id, func(s *ledger.State) error {
			if s.SharedAttachments[current.AttachKey] != current || s.AttachIntents[id].Key != "" {
				return fmt.Errorf("%w: shared detach precondition changed", ledger.ErrConflict)
			}
			s.AttachIntents[id] = ledger.AttachIntent{
				Action:   ledger.DetachShared,
				Key:      key,
				Volume:   id,
				Target:   current,
				Previous: current,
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
	err := m.store.Inspect(func(s *ledger.State) error {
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
	receipt, err := m.physical(v.Device, intent)
	if err != nil {
		return ledger.Attachment{}, err
	}
	var result ledger.Attachment
	err = m.store.Update("attach.publish", id, func(s *ledger.State) error {
		if s.AttachIntents[id] != intent {
			return fmt.Errorf("%w: attach intent changed", ledger.ErrConflict)
		}
		if err := s.PutDeviceReceipt(receipt); err != nil {
			return err
		}
		if err := s.PublishAttachmentChange(intent, receipt); err != nil {
			return err
		}
		if err := s.PublishAttachmentResult(intent); err != nil {
			return err
		}
		delete(s.AttachIntents, id)
		switch intent.Action {
		case ledger.Connect, ledger.AttachShared:
			result = intent.Target
		}
		return nil
	})
	if err != nil {
		return ledger.Attachment{}, err
	}
	return result, nil
}

func (m *Manager) physical(device string, intent ledger.AttachIntent) (ledger.DeviceReceipt, error) {
	previous := deviceAccess(intent.Previous)
	switch intent.Action {
	case ledger.Connect:
		return m.device.Connect(driver.ConnectRequest{
			Key: intent.Key, Device: device, Target: deviceAccess(intent.Target), Previous: previous,
		})
	case ledger.AttachShared:
		return m.device.Connect(driver.ConnectRequest{
			Key: intent.Key, Device: device, Target: deviceAccess(intent.Target), ReadOnly: true,
		})
	case ledger.Disconnect:
		return m.device.Disconnect(driver.DisconnectRequest{
			Key: intent.Key, Device: device, Previous: previous,
		})
	case ledger.DetachShared:
		return m.device.Disconnect(driver.DisconnectRequest{
			Key: intent.Key, Device: device, Previous: previous, ReadOnly: true,
		})
	default:
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: unrecognized attach action", ledger.ErrInvalid)
	}
}

func deviceAccess(a ledger.Attachment) driver.Access {
	return driver.Access{Node: a.Node, Epoch: a.Epoch, ReadOnly: a.ReadOnly}
}
