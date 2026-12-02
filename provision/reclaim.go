package provision

import (
	"fmt"

	"volumekite/driver"
	"volumekite/ledger"
)

func (m *Manager) BeginRelease(name string) error {
	return m.store.Update("reclaim.begin", name, func(s *ledger.State) error {
		c := s.Claims[name]
		switch c.Phase {
		case ledger.Pending:
			c.Phase = ledger.Released
			c.Revision = s.Revision
			c.Reason = ""
			s.Claims[name] = c
			s.ReleaseReceipts[name] = ledger.ReclaimReceipt{Claim: name, Revision: s.Revision}
			return nil
		case ledger.Bound:
			v := s.Volumes[c.Volume]
			if _, pending := s.AttachIntents[v.ID]; pending {
				return fmt.Errorf("%w: attachment transition on %q", ledger.ErrConflict, v.ID)
			}
			// Retained snapshots keep referencing the volume's blocks, so a
			// Delete reclaim must wait until they are removed.
			if v.Reclaim == ledger.Delete {
				for key, snap := range s.Snapshots {
					if snap.Volume == v.ID {
						return fmt.Errorf("%w: snapshot %q still references volume %q", ledger.ErrConflict, key, v.ID)
					}
				}
			}
			c.Phase = ledger.Releasing
			c.Revision = s.Revision
			v.Phase = ledger.Reclaiming
			s.Claims[name] = c
			s.Volumes[v.ID] = v
			r := ledger.ReclaimIntent{
				Claim:      name,
				Volume:     v.ID,
				Policy:     v.Reclaim,
				Attachment: s.Attachments[v.ID],
			}
			if !r.Attachment.Empty() {
				r.DetachKey = "reclaim-" + r.Attachment.AttachKey
			}
			if r.Policy == ledger.Delete {
				r.DeleteKey = "delete-" + v.ID
			}
			s.Reclaims[name] = r
			return nil
		default:
			return fmt.Errorf("%w: claim %q is not ready for release", ledger.ErrConflict, name)
		}
	})
}

func (m *Manager) CompleteRelease(name string) (ledger.ReclaimReceipt, error) {
	var intent ledger.ReclaimIntent
	var existing ledger.ReclaimReceipt
	if err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.Reclaims[name]
		existing = s.ReleaseReceipts[name]
		return nil
	}); err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	if existing.Claim != "" {
		return existing, nil
	}
	if intent.Volume == "" {
		return ledger.ReclaimReceipt{}, fmt.Errorf("%w: no reclaim for %q", ledger.ErrNotFound, name)
	}
	detach, remove, err := m.reclaimDevice(intent)
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	var released ledger.ReclaimReceipt
	err = m.store.Update("reclaim.publish", name, func(s *ledger.State) error {
		if s.Reclaims[name] != intent {
			return fmt.Errorf("%w: reclaim intent changed", ledger.ErrConflict)
		}
		for _, receipt := range []ledger.DeviceReceipt{detach, remove} {
			if receipt.Key != "" {
				if err := s.PutDeviceReceipt(receipt); err != nil {
					return err
				}
			}
		}
		c := s.Claims[name]
		c.Phase = ledger.Released
		c.Revision = s.Revision
		v := s.Volumes[intent.Volume]
		v.Phase = ledger.Retained
		if intent.Policy == ledger.Delete {
			v.Phase = ledger.Deleted
		}
		released = ledger.ReclaimReceipt{
			Claim:    c.Name,
			Volume:   v.ID,
			Policy:   intent.Policy,
			Detached: detach.Key != "",
			Deleted:  remove.Key != "",
			Revision: s.Revision,
		}
		s.Claims[name] = c
		s.Volumes[v.ID] = v
		s.ReleaseReceipts[name] = released
		delete(s.Attachments, v.ID)
		delete(s.Reclaims, name)
		return nil
	})
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	return released, nil
}

func (m *Manager) reclaimDevice(intent ledger.ReclaimIntent) (ledger.DeviceReceipt, ledger.DeviceReceipt, error) {
	var detach, remove ledger.DeviceReceipt
	var err error
	if intent.DetachKey != "" {
		detach, err = m.device.Disconnect(driver.DisconnectRequest{
			Key:      intent.DetachKey,
			Device:   intent.Volume,
			Previous: driver.Access{Node: intent.Attachment.Node, Epoch: intent.Attachment.Epoch},
		})
		if err != nil {
			return detach, remove, fmt.Errorf("reclaim detach %s: %w", intent.Volume, err)
		}
	}
	if intent.DeleteKey != "" {
		remove, err = m.device.Delete(driver.DeleteRequest{Key: intent.DeleteKey, Device: intent.Volume})
		if err != nil {
			return detach, remove, fmt.Errorf("reclaim delete %s: %w", intent.Volume, err)
		}
	}
	return detach, remove, nil
}
