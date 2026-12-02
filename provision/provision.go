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
	if !placement.StaticMatches(volume, req) || volume.Pool != decision.Pool || volume.Zone != decision.Zone {
		return fmt.Errorf("%w: selected static volume %q changed", ledger.ErrConflict, decision.Volume)
	}
	return m.store.Update("binding.static", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision || s.Volumes[volume.ID] != volume {
			return fmt.Errorf("%w: static binding preconditions changed", ledger.ErrConflict)
		}
		s.PublishBinding(c, volume)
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
		c.Phase = ledger.Reserved
		c.Reason = ""
		c.Revision = s.Revision
		s.Claims[name] = c
		id := "d-" + strconv.FormatUint(c.Serial, 10)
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

// ReserveClone charges one whole source volume against the source's own pool
// and records the offline copy. Placement is not consulted because the clone
// stays beside its source.
func (m *Manager) ReserveClone(name string, req placement.Request, revision uint64, sourceID string) error {
	return m.store.Update("reservation.clone", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision ||
			c.Bytes != req.Bytes || c.Class != req.Class.Name || c.SourceVolume != sourceID {
			return fmt.Errorf("%w: clone claim changed", ledger.ErrConflict)
		}
		source, ok := s.Volumes[sourceID]
		if !ok || source.ID == "" {
			return fmt.Errorf("%w: clone source volume %q", ledger.ErrNotFound, sourceID)
		}
		if err := cloneSourceReady(s, source); err != nil {
			return err
		}
		pool, ok := s.Pools[source.Pool]
		if !ok || pool.Zone != source.Zone {
			return fmt.Errorf("%w: clone source pool changed", ledger.ErrConflict)
		}
		id := "d-" + strconv.FormatUint(c.Serial, 10)
		if s.Volumes[id].ID != "" || s.Reservations[name].Key != "" {
			return fmt.Errorf("%w: clone target %q already exists", ledger.ErrConflict, id)
		}
		usage, err := s.PoolUsage()
		if err != nil {
			return err
		}
		if usage[pool.Name].Free < source.Bytes {
			return fmt.Errorf("%w: pool %q has %d free bytes, clone of %q needs %d",
				ledger.ErrExhausted, pool.Name, usage[pool.Name].Free, sourceID, source.Bytes)
		}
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
			Bytes:         source.Bytes,
			Reclaim:       req.Class.Reclaim,
			SourceVolume:  sourceID,
		}
		return nil
	})
}

// cloneSourceReady enforces the offline-clone preconditions: the source must
// be bound to its claim and carry no live or pending attachment.
func cloneSourceReady(s *ledger.State, source ledger.Volume) error {
	if source.Phase != ledger.Allocated {
		return fmt.Errorf("%w: clone source %q is %s", ledger.ErrConflict, source.ID, source.Phase)
	}
	if !s.Attachments[source.ID].Empty() || s.AttachIntents[source.ID].Key != "" {
		return fmt.Errorf("%w: clone source %q is or has been attached", ledger.ErrConflict, source.ID)
	}
	if _, cloning := s.CloneReservation(source.ID); cloning {
		return fmt.Errorf("%w: clone source %q is already being cloned", ledger.ErrConflict, source.ID)
	}
	if _, reclaiming := s.Reclaims[source.Claim]; reclaiming {
		return fmt.Errorf("%w: clone source %q is being released", ledger.ErrConflict, source.ID)
	}
	return nil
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
	var receipt ledger.DeviceReceipt
	var err error
	if r.SourceVolume != "" {
		receipt, err = m.device.Clone(driver.CloneRequest{
			Key:    r.Key,
			Source: r.SourceVolume,
			Layout: driver.Layout{ID: r.Volume, Bytes: r.Bytes},
		})
		if err != nil {
			return fmt.Errorf("clone device for claim %s: %w", name, err)
		}
	} else {
		receipt, err = m.device.Create(driver.CreateRequest{
			Key:    r.Key,
			Layout: driver.Layout{ID: r.Volume, Bytes: r.Bytes},
		})
		if err != nil {
			return fmt.Errorf("create device for claim %s: %w", name, err)
		}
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
			ID:        r.Volume,
			Device:    receipt.Device,
			Class:     r.Class,
			Pool:      r.Pool,
			Zone:      r.Zone,
			Bytes:     r.Bytes,
			Source:    ledger.Dynamic,
			Reclaim:   r.Reclaim,
			CreateKey: r.Key,
			CloneOf:   r.SourceVolume,
		}
		s.PublishBinding(s.Claims[name], v)
		return nil
	})
}
