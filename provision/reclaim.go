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
			if len(v.Stripes) != 0 {
				r.Striped = true
				s.Reclaims[name] = r
				return nil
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
	var striped []ledger.Stripe
	if err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.Reclaims[name]
		existing = s.ReleaseReceipts[name]
		striped = s.Volumes[intent.Volume].Stripes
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
	var detaches, removes []ledger.DeviceReceipt
	var err error
	if intent.Striped {
		detaches, removes, err = m.reclaimStriped(intent, striped)
	} else {
		var detach, remove ledger.DeviceReceipt
		detach, remove, err = m.reclaimDevice(intent)
		detaches = []ledger.DeviceReceipt{detach}
		removes = []ledger.DeviceReceipt{remove}
	}
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	var released ledger.ReclaimReceipt
	err = m.store.Update("reclaim.publish", name, func(s *ledger.State) error {
		if s.Reclaims[name] != intent {
			return fmt.Errorf("%w: reclaim intent changed", ledger.ErrConflict)
		}
		for _, receipt := range append(detaches, removes...) {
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
			Detached: hasReceipt(detaches),
			Deleted:  hasReceipt(removes),
			Revision: s.Revision,
		}
		s.Claims[name] = c
		s.Volumes[v.ID] = v
		if len(v.Stripes) != 0 {
			// Delete removes the children; Retain keeps them held (they are not
			// independently placeable) so their bytes stay charged to the parent.
			// Dynamic children have no standalone inventory record, so the
			// parent's own phase is the only thing that changes.
			if intent.Policy == ledger.Delete {
				for _, stripe := range v.Stripes {
					child, ok := s.Volumes[stripe.Device]
					if !ok || child.ID == "" {
						continue
					}
					child.Phase = ledger.Deleted
					s.Volumes[stripe.Device] = child
				}
			}
		}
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

func hasReceipt(receipts []ledger.DeviceReceipt) bool {
	for _, receipt := range receipts {
		if receipt.Key != "" {
			return true
		}
	}
	return false
}

// reclaimStriped detaches and deletes the whole child set as one group.
func (m *Manager) reclaimStriped(intent ledger.ReclaimIntent, stripes []ledger.Stripe) ([]ledger.DeviceReceipt, []ledger.DeviceReceipt, error) {
	compound, ok := m.device.(driver.Compound)
	if !ok {
		return nil, nil, fmt.Errorf("%w: device driver cannot reclaim a striped volume", ledger.ErrConflict)
	}
	if len(stripes) == 0 {
		return nil, nil, fmt.Errorf("%w: reclaim volume has no stripes", ledger.ErrConflict)
	}
	devices := make([]string, len(stripes))
	for i, stripe := range stripes {
		devices[i] = stripe.Device
	}
	var detaches []ledger.DeviceReceipt
	if !intent.Attachment.Empty() {
		keys := make([]string, len(devices))
		for i, device := range devices {
			keys[i] = ledger.ChildDetachKey(device, intent.Attachment.Epoch)
		}
		var err error
		detaches, err = compound.DisconnectAll(keys, devices, driver.Access{Node: intent.Attachment.Node, Epoch: intent.Attachment.Epoch})
		if err != nil {
			return detaches, nil, fmt.Errorf("reclaim detach stripes of %s: %w", intent.Volume, err)
		}
	}
	var removes []ledger.DeviceReceipt
	if intent.Policy == ledger.Delete {
		keys := make([]string, len(devices))
		for i, device := range devices {
			keys[i] = ledger.ChildDeleteKey(device)
		}
		var err error
		removes, err = compound.DeleteAll(keys, devices)
		if err != nil {
			return detaches, removes, fmt.Errorf("reclaim delete stripes of %s: %w", intent.Volume, err)
		}
	}
	return detaches, removes, nil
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
