package expand

import (
	"fmt"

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

type Spec struct {
	Bytes int64 `json:"bytes"`
}

// Expand starts an offline expansion for a detached volume and drives it to
// publication. A repeat call while the same expansion is pending resumes it.
func (m *Manager) Expand(id string, req Spec) (ledger.Volume, error) {
	if req.Bytes <= 0 || req.Bytes > ledger.MaxDeviceBytes {
		return ledger.Volume{}, fmt.Errorf("%w: expanded bytes outside supported range", ledger.ErrInvalid)
	}
	var volume ledger.Volume
	var pending ledger.ExpandIntent
	err := m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		if volume.ID == "" {
			return fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
		}
		if volume.Phase != ledger.Allocated {
			return fmt.Errorf("%w: volume %q is %s and cannot expand", ledger.ErrConflict, id, volume.Phase)
		}
		pending = s.Expansions[id]
		if pending.Key != "" {
			if pending.ToBytes != req.Bytes {
				return fmt.Errorf("%w: expansion of %q to %d bytes is already pending", ledger.ErrConflict, id, pending.ToBytes)
			}
			return nil
		}
		if s.Attachments[id] != (ledger.Attachment{}) || s.AttachIntents[id].Key != "" {
			return fmt.Errorf("%w: volume %q is attached or transitioning attachment", ledger.ErrConflict, id)
		}
		if _, reclaiming := s.Reclaims[volume.Claim]; reclaiming {
			return fmt.Errorf("%w: volume %q is being reclaimed", ledger.ErrConflict, id)
		}
		if req.Bytes <= volume.Bytes {
			return fmt.Errorf("%w: expansion must exceed the current %d bytes", ledger.ErrInvalid, volume.Bytes)
		}
		usage, err := s.PoolUsage()
		if err != nil {
			return err
		}
		if pool := usage[volume.Pool]; req.Bytes-volume.Bytes > pool.Free {
			return fmt.Errorf("%w: pool %q has %d free bytes, expansion needs %d",
				ledger.ErrExhausted, volume.Pool, pool.Free, req.Bytes-volume.Bytes)
		}
		return nil
	})
	if err != nil {
		return ledger.Volume{}, err
	}
	if pending.Key == "" {
		if err := m.begin(volume, req.Bytes); err != nil {
			return ledger.Volume{}, err
		}
	}
	return m.Complete(id)
}

func (m *Manager) begin(v ledger.Volume, target int64) error {
	return m.store.Update("expand.begin", v.ID, func(s *ledger.State) error {
		current := s.Volumes[v.ID]
		if current != v || s.Expansions[v.ID].Key != "" ||
			s.Attachments[v.ID] != (ledger.Attachment{}) || s.AttachIntents[v.ID].Key != "" {
			return fmt.Errorf("%w: expansion precondition changed", ledger.ErrConflict)
		}
		var sequence uint64
		for key, receipt := range s.DeviceReceipts {
			device, n, ok := ledger.ParseExpandKey(key)
			if ok && device == v.ID && receipt.Action == string(ledger.Expand) {
				if n > sequence {
					sequence = n
				}
			}
		}
		sequence++
		s.Expansions[v.ID] = ledger.ExpandIntent{
			Key:       ledger.ExpandKey(v.ID, sequence),
			Volume:    v.ID,
			Pool:      v.Pool,
			FromBytes: v.Bytes,
			ToBytes:   target,
		}
		return nil
	})
}

// Complete resumes the durable expansion for id against the same device and
// publishes the new capacity once the physical growth is durable.
func (m *Manager) Complete(id string) (ledger.Volume, error) {
	var intent ledger.ExpandIntent
	var v ledger.Volume
	if err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.Expansions[id]
		v = s.Volumes[id]
		return nil
	}); err != nil {
		return ledger.Volume{}, err
	}
	if intent.Key == "" {
		return ledger.Volume{}, fmt.Errorf("%w: no pending expansion for %q", ledger.ErrNotFound, id)
	}
	receipt, err := m.device.Expand(driver.ExpandRequest{
		Key:       intent.Key,
		Device:    v.Device,
		FromBytes: intent.FromBytes,
		ToBytes:   intent.ToBytes,
	})
	if err != nil {
		return ledger.Volume{}, fmt.Errorf("expand device %s: %w", id, err)
	}
	var result ledger.Volume
	err = m.store.Update("expand.publish", id, func(s *ledger.State) error {
		if s.Expansions[id] != intent {
			return fmt.Errorf("%w: expansion intent changed", ledger.ErrConflict)
		}
		if err := s.PutDeviceReceipt(receipt); err != nil {
			return err
		}
		volume := s.Volumes[id]
		if volume.Bytes != intent.FromBytes || volume.Pool != intent.Pool {
			return fmt.Errorf("%w: volume %q changed while expansion was pending", ledger.ErrConflict, id)
		}
		layout := driver.Layout{ID: volume.Device, Bytes: intent.ToBytes}
		physical, describeErr := m.device.Describe(volume.Device)
		if describeErr != nil {
			return describeErr
		}
		if physical != layout {
			return fmt.Errorf("%w: device %q did not reach the expanded layout", ledger.ErrConflict, id)
		}
		volume.Bytes = intent.ToBytes
		s.Volumes[id] = volume
		if claim, bound := s.Claims[volume.Claim]; bound {
			claim.Revision = s.Revision
			s.Claims[volume.Claim] = claim
			binding := s.Bindings[claim.Name]
			if binding.Claim != "" {
				binding.Bytes = intent.ToBytes
				binding.Revision = s.Revision
				s.Bindings[claim.Name] = binding
			}
		}
		delete(s.Expansions, id)
		result = volume
		return nil
	})
	if err != nil {
		return ledger.Volume{}, err
	}
	return result, nil
}
