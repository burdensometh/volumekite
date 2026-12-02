package provision

import (
	"fmt"
	"strconv"

	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/placement"
)

// ReserveGroup admits the whole batch in one transaction. Every member claim
// moves to Reserved with its own device identity, and the group's combined
// demand is charged to a single pool in a single zone. Nothing is created on
// disk yet, so an interruption leaves only durable reservations to resume.
func (m *Manager) ReserveGroup(group string, specs []ledger.ClaimSpec, total int64, decision placement.GroupDecision, baseRevisions map[string]uint64) error {
	return m.store.Update("group.reserve", group, func(s *ledger.State) error {
		if _, exists := s.Groups[group]; exists {
			return fmt.Errorf("%w: group %q already exists", ledger.ErrConflict, group)
		}
		pool, ok := s.Pools[decision.Pool]
		if !ok || pool.Zone != decision.Zone {
			return fmt.Errorf("%w: selected group pool changed", ledger.ErrConflict)
		}
		intent := ledger.GroupIntent{
			Name: group, Pool: pool.Name, Zone: pool.Zone, Phase: ledger.GroupReserving,
			Members: make([]ledger.GroupMember, 0, len(specs)),
		}
		demand := int64(0)
		for _, spec := range specs {
			c := s.Claims[spec.Name]
			if c.Name == "" {
				return fmt.Errorf("%w: claim %q", ledger.ErrNotFound, spec.Name)
			}
			if c.Phase != ledger.Pending || c.Revision != baseRevisions[spec.Name] || c.Group != "" {
				return fmt.Errorf("%w: group claim %q changed or already grouped", ledger.ErrConflict, spec.Name)
			}
			if intent.Class == "" {
				intent.Class = c.Class
			} else if c.Class != intent.Class {
				return fmt.Errorf("%w: group members must share one storage class", ledger.ErrInvalid)
			}
			if !s.Classes[c.Class].Provision {
				return fmt.Errorf("%w: class %q does not allow dynamic provisioning", ledger.ErrInvalid, c.Class)
			}
			if c.Consumer != "" && s.Nodes[c.Consumer].Zone != pool.Zone {
				return fmt.Errorf("%w: claim %q consumer is outside group zone", ledger.ErrConflict, spec.Name)
			}
			id := "d-" + strconv.FormatUint(c.Serial, 10)
			if s.Volumes[id].ID != "" {
				return fmt.Errorf("%w: device identity %q already in use", ledger.ErrConflict, id)
			}
			c.Phase = ledger.Reserved
			c.Group = group
			c.Reason = ""
			c.Revision = s.Revision
			s.Claims[c.Name] = c
			reservation := ledger.Reservation{
				Key:           "create-" + id,
				Claim:         c.Name,
				ClaimRevision: c.Revision,
				Volume:        id,
				Class:         c.Class,
				Pool:          pool.Name,
				Zone:          pool.Zone,
				Bytes:         c.Bytes,
				Reclaim:       s.Classes[c.Class].Reclaim,
			}
			intent.Members = append(intent.Members, ledger.GroupMember{
				Claim: c.Name, Volume: id, Bytes: c.Bytes,
				State: ledger.GroupPending, Reservation: reservation,
			})
			demand += c.Bytes
		}
		if demand != total {
			return fmt.Errorf("%w: group total changed during reservation", ledger.ErrConflict)
		}
		intent.Total = demand
		s.Groups[group] = intent
		return nil
	})
}

// CompleteGroup resumes a group by creating only the devices that do not yet
// have a published binding. A device that already completed is skipped, so a
// retry after an interruption repeats no finished device action. Each member
// binding and its attachable volume become visible in the same transaction as
// the device receipt.
func (m *Manager) CompleteGroup(group string) (ledger.GroupReceipt, error) {
	var intent ledger.GroupIntent
	if err := m.store.Inspect(func(s *ledger.State) error {
		var ok bool
		intent, ok = s.Groups[group]
		if !ok {
			return fmt.Errorf("%w: group %q", ledger.ErrNotFound, group)
		}
		return nil
	}); err != nil {
		return ledger.GroupReceipt{}, err
	}
	if intent.Phase == ledger.GroupFulfilled && intent.Receipt != nil {
		return *intent.Receipt, nil
	}
	for _, member := range intent.Members {
		if member.State == ledger.GroupBound {
			continue
		}
		if err := m.completeGroupMember(group, member); err != nil {
			return ledger.GroupReceipt{}, err
		}
	}
	var receipt ledger.GroupReceipt
	err := m.store.Update("group.publish", group, func(s *ledger.State) error {
		current := s.Groups[group]
		if current.Name == "" || current.Phase != ledger.GroupReserving {
			return fmt.Errorf("%w: group %q is not awaiting fulfillment", ledger.ErrConflict, group)
		}
		for _, member := range current.Members {
			if member.State != ledger.GroupBound {
				return fmt.Errorf("%w: group member %q is not bound", ledger.ErrConflict, member.Claim)
			}
		}
		binds := make([]ledger.GroupBind, 0, len(current.Members))
		for _, member := range current.Members {
			binding := s.Bindings[member.Claim]
			binds = append(binds, ledger.GroupBind{
				Claim: member.Claim, Volume: member.Volume,
				Device: binding.Device, Bytes: member.Bytes,
			})
		}
		receipt = ledger.GroupReceipt{
			Group: group, Class: current.Class, Pool: current.Pool, Zone: current.Zone,
			Total: current.Total, Bindings: binds, Revision: s.Revision,
		}
		current.Phase = ledger.GroupFulfilled
		current.Receipt = &receipt
		s.Groups[group] = current
		return nil
	})
	return receipt, err
}

func (m *Manager) completeGroupMember(group string, member ledger.GroupMember) error {
	r := member.Reservation
	receipt, err := m.device.Create(driver.CreateRequest{
		Key:    r.Key,
		Layout: driver.Layout{ID: r.Volume, Bytes: r.Bytes},
	})
	if err != nil {
		return fmt.Errorf("create device for group claim %s: %w", member.Claim, err)
	}
	return m.store.Update("group.binding", member.Claim, func(s *ledger.State) error {
		current, ok := s.Groups[group]
		if !ok {
			return fmt.Errorf("%w: group %q vanished", ledger.ErrConflict, group)
		}
		idx := -1
		for i := range current.Members {
			if current.Members[i].Claim == member.Claim {
				idx = i
				break
			}
		}
		if idx < 0 {
			return fmt.Errorf("%w: group member %q vanished", ledger.ErrConflict, member.Claim)
		}
		if current.Members[idx].State == ledger.GroupBound {
			return nil
		}
		if current.Members[idx].Reservation != r {
			return fmt.Errorf("%w: group reservation for %q changed", ledger.ErrConflict, member.Claim)
		}
		if err := s.PutDeviceReceipt(receipt); err != nil {
			return err
		}
		c := s.Claims[member.Claim]
		v := ledger.Volume{
			ID:        r.Volume,
			Device:    receipt.Device,
			Class:     r.Class,
			Pool:      r.Pool,
			Zone:      r.Zone,
			Bytes:     r.Bytes,
			Source:    ledger.Dynamic,
			Reclaim:   r.Reclaim,
			CreateKey: r.Key,
		}
		s.PublishBinding(c, v)
		current.Members[idx].State = ledger.GroupBound
		s.Groups[group] = current
		return nil
	})
}
