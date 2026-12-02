package provision

import (
	"fmt"
	"strconv"

	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/placement"
)

type Manager struct {
	store  *ledger.Store
	device driver.Device
}

func New(store *ledger.Store, device driver.Device) *Manager {
	return &Manager{store: store, device: device}
}

func (m *Manager) BindStatic(name string, req placement.Request, decision placement.Decision, revision uint64) error {
	volume, err := m.volumeForBinding(decision.Volume)
	if err != nil {
		return err
	}
	if !placement.BindingMatches(volume, req) || volume.Pool != decision.Pool || volume.Zone != decision.Zone {
		return fmt.Errorf("%w: selected static volume %q changed", ledger.ErrConflict, decision.Volume)
	}
	return m.store.Update("binding.static", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision || s.Volumes[volume.ID] != volume {
			return fmt.Errorf("%w: static binding preconditions changed", ledger.ErrConflict)
		}
		if err := s.ClaimVolume(c, volume); err != nil {
			return err
		}
		return nil
	})
}

func (m *Manager) volumeForBinding(id string) (ledger.Volume, error) {
	var volume ledger.Volume
	if err := m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		return nil
	}); err != nil {
		return ledger.Volume{}, err
	}
	if volume.ID == "" {
		return ledger.Volume{}, fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
	}
	layout, err := m.device.Describe(volume.Device)
	if err != nil {
		return ledger.Volume{}, fmt.Errorf("inspect static volume %s: %w", id, err)
	}
	if layout != (driver.Layout{ID: volume.Device, Bytes: volume.Bytes}) {
		return ledger.Volume{}, fmt.Errorf("%w: static volume %q has a different device", ledger.ErrConflict, id)
	}
	return volume, nil
}

func (m *Manager) Reserve(name string, req placement.Request, decision placement.Decision, revision uint64) error {
	return m.store.Update("reservation.create", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision || c.Bytes != req.Bytes || c.Class != req.Class.Name {
			return fmt.Errorf("%w: reservation claim changed", ledger.ErrConflict)
		}
		pool, ok := s.Pools[decision.Pool]
		if !ok || pool.Zone != decision.Zone {
			return fmt.Errorf("%w: selected pool changed", ledger.ErrConflict)
		}
		id := "d-" + strconv.FormatUint(c.Serial, 10)
		c.Phase = ledger.Reserved
		c.Reason = ""
		c.Revision = s.Revision
		s.Claims[name] = c
		s.Reservations[name] = ledger.Reservation{
			Key:           "create-" + id,
			Claim:         name,
			ClaimRevision: c.Revision,
			Volume:        id,
			Class:         c.Class,
			Pool:          pool.Name,
			Zone:          pool.Zone,
			Bytes:         req.Bytes,
			Reclaim:       req.Class.Reclaim,
		}
		return nil
	})
}

func (m *Manager) Complete(name string) error {
	var r ledger.Reservation
	if err := m.store.Inspect(func(s *ledger.State) error {
		r = s.Reservations[name]
		return nil
	}); err != nil {
		return err
	}
	if r.Key == "" {
		return fmt.Errorf("%w: reservation for %q", ledger.ErrNotFound, name)
	}
	receipt, err := m.device.Create(driver.CreateRequest{
		Key:    r.Key,
		Layout: driver.Layout{ID: r.Volume, Bytes: r.Bytes},
	})
	if err != nil {
		return fmt.Errorf("create device for claim %s: %w", name, err)
	}
	return m.store.Update("binding.dynamic", name, func(s *ledger.State) error {
		if s.Reservations[name] != r {
			return fmt.Errorf("%w: provision reservation changed", ledger.ErrConflict)
		}
		if err := s.PutDeviceReceipt(receipt); err != nil {
			return err
		}
		delete(s.Reservations, name)
		v := ledger.Volume{
			ID:         r.Volume,
			Device:     receipt.Device,
			Class:      r.Class,
			Pool:       r.Pool,
			Zone:       r.Zone,
			Bytes:      r.Bytes,
			Source:     ledger.Dynamic,
			Reclaim:    r.Reclaim,
			CreateKey:  r.Key,
			FirstClaim: name,
		}
		if err := s.ClaimVolume(s.Claims[name], v); err != nil {
			return err
		}
		return nil
	})
}
