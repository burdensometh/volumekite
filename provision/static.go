package provision

import (
	"fmt"

	"volumekite/driver"
	"volumekite/ledger"
)

func (m *Manager) Register(spec ledger.StaticSpec) (ledger.Volume, error) {
	if err := ledger.ValidateName("static volume", spec.Name); err != nil {
		return ledger.Volume{}, err
	}
	if !ledger.ValidBytes(spec.Bytes) {
		return ledger.Volume{}, fmt.Errorf("%w: static volume capacity", ledger.ErrInvalid)
	}
	id := "s-" + spec.Name
	var existing ledger.Volume
	var pending ledger.StaticIntent
	if err := m.store.Inspect(func(s *ledger.State) error {
		existing = s.Volumes[id]
		pending = s.StaticIntents[id]
		return nil
	}); err != nil {
		return ledger.Volume{}, err
	}
	if existing.ID != "" {
		if existing.Pool != spec.Pool || existing.Class != spec.Class || existing.Bytes != spec.Bytes {
			return ledger.Volume{}, fmt.Errorf("%w: static volume %q is registered with another spec", ledger.ErrConflict, id)
		}
		return existing, nil
	}
	if pending.Key != "" {
		if pending.Spec != spec {
			return ledger.Volume{}, fmt.Errorf("%w: static volume %q has a different pending registration", ledger.ErrConflict, id)
		}
		return m.CompleteStatic(id)
	}
	err := m.store.Update("static.reserve", id, func(s *ledger.State) error {
		class, ok := s.Classes[spec.Class]
		if !ok {
			return fmt.Errorf("%w: storage class %q", ledger.ErrNotFound, spec.Class)
		}
		pool, ok := s.Pools[spec.Pool]
		if !ok {
			return fmt.Errorf("%w: pool %q", ledger.ErrNotFound, spec.Pool)
		}
		if !ledger.ClassAllows(class, pool.Zone) {
			return fmt.Errorf("%w: static volume is outside class topology", ledger.ErrConflict)
		}
		s.StaticIntents[id] = ledger.StaticIntent{
			Key:     "create-" + id,
			Spec:    spec,
			Zone:    pool.Zone,
			Reclaim: class.Reclaim,
			Thin:    class.Thin,
		}
		return nil
	})
	if err != nil {
		return ledger.Volume{}, err
	}
	return m.CompleteStatic(id)
}

func (m *Manager) CompleteStatic(id string) (ledger.Volume, error) {
	var intent ledger.StaticIntent
	if err := m.store.Inspect(func(s *ledger.State) error {
		intent = s.StaticIntents[id]
		return nil
	}); err != nil {
		return ledger.Volume{}, err
	}
	if intent.Key == "" {
		return ledger.Volume{}, fmt.Errorf("%w: pending registration %q", ledger.ErrNotFound, id)
	}
	receipt, err := m.device.Create(driver.CreateRequest{
		Key:    intent.Key,
		Layout: driver.Layout{ID: id, Bytes: intent.Spec.Bytes, Thin: intent.Thin},
	})
	if err != nil {
		return ledger.Volume{}, fmt.Errorf("create static device %s: %w", id, err)
	}
	v := ledger.Volume{
		ID:        id,
		Device:    receipt.Device,
		Class:     intent.Spec.Class,
		Pool:      intent.Spec.Pool,
		Zone:      intent.Zone,
		Bytes:     intent.Spec.Bytes,
		Source:    ledger.Static,
		Reclaim:   intent.Reclaim,
		Phase:     ledger.Available,
		CreateKey: receipt.Key,
		Thin:      intent.Thin,
	}
	err = m.store.Update("static.publish", id, func(s *ledger.State) error {
		if s.StaticIntents[id] != intent {
			return fmt.Errorf("%w: static registration changed", ledger.ErrConflict)
		}
		if err := s.PutDeviceReceipt(receipt); err != nil {
			return err
		}
		s.Volumes[id] = v
		delete(s.StaticIntents, id)
		return nil
	})
	if err != nil {
		return ledger.Volume{}, err
	}
	return v, nil
}
