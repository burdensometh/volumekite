package provision

import (
	"fmt"
	"slices"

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
			if v.SharedRead {
				r.Shared = true
				r.SharedEpoch = s.Epochs[v.ID]
				for _, key := range sortedReaderKeys(s.SharedAttachments, v.ID) {
					r.SharedReaders = append(r.SharedReaders, s.SharedAttachments[key])
				}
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

func sameReclaimIntent(a, b ledger.ReclaimIntent) bool {
	return a.Claim == b.Claim && a.Volume == b.Volume && a.Policy == b.Policy &&
		a.DetachKey == b.DetachKey && a.Attachment == b.Attachment && a.Shared == b.Shared &&
		a.SharedEpoch == b.SharedEpoch && slices.Equal(a.SharedReaders, b.SharedReaders) &&
		a.DeleteKey == b.DeleteKey
}

func sortedReaderKeys(shared map[string]ledger.Attachment, id string) []string {
	keys := make([]string, 0)
	for key, a := range shared {
		if a.Volume == id {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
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
	detaches, remove, err := m.reclaimDevice(intent)
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	var released ledger.ReclaimReceipt
	err = m.store.Update("reclaim.publish", name, func(s *ledger.State) error {
		if !sameReclaimIntent(s.Reclaims[name], intent) {
			return fmt.Errorf("%w: reclaim intent changed", ledger.ErrConflict)
		}
		for _, receipt := range append(slices.Clone(detaches), remove) {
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
			Detached: len(detaches) != 0,
			Deleted:  remove.Key != "",
			Revision: s.Revision,
		}
		s.Claims[name] = c
		s.Volumes[v.ID] = v
		s.ReleaseReceipts[name] = released
		if intent.Shared {
			for _, a := range intent.SharedReaders {
				delete(s.SharedAttachments, a.AttachKey)
			}
			if !intent.Attachment.Empty() {
				delete(s.Attachments, v.ID)
			}
		} else {
			delete(s.Attachments, v.ID)
		}
		delete(s.Reclaims, name)
		return nil
	})
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	return released, nil
}

func (m *Manager) reclaimDevice(intent ledger.ReclaimIntent) ([]ledger.DeviceReceipt, ledger.DeviceReceipt, error) {
	var detaches []ledger.DeviceReceipt
	var remove ledger.DeviceReceipt
	var err error
	if intent.Shared {
		if intent.DetachKey != "" {
			var detach ledger.DeviceReceipt
			detach, err = m.device.Disconnect(driver.DisconnectRequest{
				Key:      intent.DetachKey,
				Device:   intent.Volume,
				Previous: driver.Access{Node: intent.Attachment.Node, Epoch: intent.Attachment.Epoch},
			})
			if err != nil {
				return detaches, remove, fmt.Errorf("reclaim detach %s: %w", intent.Volume, err)
			}
			detaches = append(detaches, detach)
		}
		for _, a := range intent.SharedReaders {
			var detach ledger.DeviceReceipt
			detach, err = m.device.Disconnect(driver.DisconnectRequest{
				Key:      "reclaim-" + a.AttachKey,
				Device:   intent.Volume,
				Previous: driver.Access{Node: a.Node, Epoch: a.Epoch, ReadOnly: true},
				ReadOnly: true,
			})
			if err != nil {
				return detaches, remove, fmt.Errorf("reclaim shared detach %s: %w", intent.Volume, err)
			}
			detaches = append(detaches, detach)
		}
	} else if intent.DetachKey != "" {
		var detach ledger.DeviceReceipt
		detach, err = m.device.Disconnect(driver.DisconnectRequest{
			Key:      intent.DetachKey,
			Device:   intent.Volume,
			Previous: driver.Access{Node: intent.Attachment.Node, Epoch: intent.Attachment.Epoch},
		})
		if err != nil {
			return detaches, remove, fmt.Errorf("reclaim detach %s: %w", intent.Volume, err)
		}
		detaches = append(detaches, detach)
	}
	if intent.DeleteKey != "" {
		remove, err = m.device.Delete(driver.DeleteRequest{Key: intent.DeleteKey, Device: intent.Volume})
		if err != nil {
			return detaches, remove, fmt.Errorf("reclaim delete %s: %w", intent.Volume, err)
		}
	}
	return detaches, remove, nil
}
