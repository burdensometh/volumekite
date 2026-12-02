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
	if decision.Striped() {
		return m.BindStriped(name, req, decision, revision)
	}
	volume, err := m.volumeForBinding(decision.Volume)
	if err != nil {
		return err
	}
	if !placement.StaticMatches(volume, req) || volume.Pool != decision.Pool || volume.Zone != decision.Zone {
		return fmt.Errorf("%w: selected static volume %q changed", ledger.ErrConflict, decision.Volume)
	}
	return m.store.Update("binding.static", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision || !ledger.SameVolume(s.Volumes[volume.ID], volume) {
			return fmt.Errorf("%w: static binding preconditions changed", ledger.ErrConflict)
		}
		s.PublishBinding(c, volume)
		return nil
	})
}

// BindStriped joins several static child devices into one striped volume. Each
// child is verified against its recorded layout before the binding publishes,
// so a changed or damaged child leaves no half volume.
func (m *Manager) BindStriped(name string, req placement.Request, decision placement.Decision, revision uint64) error {
	if req.Class.Name == "" {
		return fmt.Errorf("%w: striped binding needs a storage class", ledger.ErrInvalid)
	}
	stripeSet := ledger.StripeGeometry{Stripes: decision.Stripes, Width: decision.StripeWidth}
	if err := stripeSet.ValidateGeometry(); err != nil {
		return err
	}
	if stripeSet.Bytes() < req.Bytes {
		return fmt.Errorf("%w: selected stripes no longer meet the claim", ledger.ErrConflict)
	}
	var children []ledger.Volume
	if err := m.store.Inspect(func(s *ledger.State) error {
		for _, stripe := range decision.Stripes {
			volume := s.Volumes[stripe.Device]
			if volume.ID == "" || volume.Device != stripe.Device {
				return fmt.Errorf("%w: static child %q", ledger.ErrNotFound, stripe.Device)
			}
			if volume.Source != ledger.Static || volume.Phase != ledger.Available ||
				volume.Class != req.Class.Name || volume.Zone != decision.Zone ||
				volume.Bytes != stripe.Bytes || volume.Pool != stripe.Pool {
				return fmt.Errorf("%w: static child %q changed", ledger.ErrConflict, stripe.Device)
			}
			children = append(children, volume)
		}
		return nil
	}); err != nil {
		return err
	}
	var receipts []ledger.DeviceReceipt
	for _, child := range children {
		layout, err := m.device.Describe(child.Device)
		if err != nil {
			return fmt.Errorf("inspect stripe %s: %w", child.ID, err)
		}
		if layout != (driver.Layout{ID: child.Device, Bytes: child.Bytes}) {
			return fmt.Errorf("%w: stripe %q has a different device", ledger.ErrConflict, child.ID)
		}
		receipts = append(receipts, ledger.DeviceReceipt{
			Key: "create-" + child.ID, Action: "Create", Device: child.Device, Bytes: child.Bytes,
		})
	}
	logicalBytes := stripeSet.Bytes()
	return m.store.Update("binding.striped", name, func(s *ledger.State) error {
		c := s.Claims[name]
		if c.Phase != ledger.Pending || c.Revision != revision || c.Class != req.Class.Name || c.Bytes != req.Bytes {
			return fmt.Errorf("%w: striped binding preconditions changed", ledger.ErrConflict)
		}
		if err := checkChildSet(s.Volumes, decision.Stripes); err != nil {
			return err
		}
		for _, receipt := range receipts {
			if err := s.PutDeviceReceipt(receipt); err != nil {
				return err
			}
		}
		// The children become the backing store of the striped volume, so they
		// stop being independently placeable and stop charging pool space twice.
		for _, stripe := range decision.Stripes {
			child := s.Volumes[stripe.Device]
			child.Phase = ledger.Consumed
			s.Volumes[stripe.Device] = child
		}
		v := ledger.Volume{
			ID:          "ss-" + name,
			Device:      "ss-" + name,
			Class:       c.Class,
			Pool:        decision.Pool,
			Zone:        decision.Zone,
			Bytes:       logicalBytes,
			Source:      ledger.Static,
			Reclaim:     req.Class.Reclaim,
			Stripes:     append([]ledger.Stripe(nil), decision.Stripes...),
			StripeWidth: decision.StripeWidth,
			CreateKey:   "create-" + "ss-" + name,
		}
		s.PublishBinding(c, v)
		return nil
	})
}

// checkChildSet re-verifies, inside the publishing transaction, that every
// named child is still an available static device with the recorded identity.
func checkChildSet(volumes map[string]ledger.Volume, stripes []ledger.Stripe) error {
	for _, stripe := range stripes {
		volume, ok := volumes[stripe.Device]
		if !ok || volume.ID != stripe.Device || volume.Device != stripe.Device ||
			volume.Bytes != stripe.Bytes || volume.Pool != stripe.Pool || volume.Phase != ledger.Available {
			return fmt.Errorf("%w: striped children changed", ledger.ErrConflict)
		}
	}
	return nil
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
		reservation := ledger.Reservation{
			Key:           "create-" + id,
			Claim:         name,
			ClaimRevision: s.Revision,
			Volume:        id,
			Class:         c.Class,
			Pool:          pool.Name,
			Zone:          pool.Zone,
			Bytes:         req.Bytes,
			Reclaim:       req.Class.Reclaim,
		}
		if decision.DynamicStripes {
			usage, err := s.PoolUsage()
			if err != nil {
				return err
			}
			for _, stripe := range decision.Stripes {
				childPool, ok := s.Pools[stripe.Pool]
				if !ok || childPool.Zone != decision.Zone {
					return fmt.Errorf("%w: striped child pool changed", ledger.ErrConflict)
				}
				// A reservation charge counts against free space, so the
				// child's aligned capacity must fit in that pool's free bytes.
				if usage[stripe.Pool].Free < stripe.Bytes {
					return fmt.Errorf("%w: striped child pool %q lost capacity", ledger.ErrConflict, stripe.Pool)
				}
			}
			reservation.Stripes = append([]ledger.Stripe(nil), decision.Stripes...)
			reservation.StripeWidth = decision.StripeWidth
		}
		c.Phase = ledger.Reserved
		c.Reason = ""
		c.Revision = s.Revision
		s.Claims[name] = c
		s.Reservations[name] = reservation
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
	if len(r.Stripes) != 0 {
		return m.CompleteStripedReservation(name, r)
	}
	receipt, err := m.device.Create(driver.CreateRequest{
		Key:    r.Key,
		Layout: driver.Layout{ID: r.Volume, Bytes: r.Bytes},
	})
	if err != nil {
		return fmt.Errorf("create device for claim %s: %w", name, err)
	}
	return m.store.Update("binding.dynamic", name, func(s *ledger.State) error {
		if !ledger.SameReservation(s.Reservations[name], r) {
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
		}
		s.PublishBinding(s.Claims[name], v)
		return nil
	})
}

// CompleteStripedReservation creates every dynamic child device and only then
// publishes the striped binding. If creating any child fails, the reservation
// stays committed and a retry reuses the children already created; no partial
// volume is ever exposed.
func (m *Manager) CompleteStripedReservation(name string, r ledger.Reservation) error {
	geometry := ledger.StripeGeometry{Stripes: r.Stripes, Width: r.StripeWidth}
	if err := geometry.ValidateGeometry(); err != nil {
		return err
	}
	var receipts []ledger.DeviceReceipt
	for _, stripe := range r.Stripes {
		receipt, err := m.device.Create(driver.CreateRequest{
			Key:    "create-" + stripe.Device,
			Layout: driver.Layout{ID: stripe.Device, Bytes: stripe.Bytes},
		})
		if err != nil {
			return fmt.Errorf("create striped child %s for claim %s: %w", stripe.Device, name, err)
		}
		receipts = append(receipts, receipt)
	}
	return m.store.Update("binding.dynamic.striped", name, func(s *ledger.State) error {
		if !ledger.SameReservation(s.Reservations[name], r) {
			return fmt.Errorf("%w: provision reservation changed", ledger.ErrConflict)
		}
		for _, receipt := range receipts {
			if err := s.PutDeviceReceipt(receipt); err != nil {
				return err
			}
		}
		delete(s.Reservations, name)
		v := ledger.Volume{
			ID:          r.Volume,
			Device:      r.Volume,
			Class:       r.Class,
			Pool:        r.Pool,
			Zone:        r.Zone,
			Bytes:       geometry.Bytes(),
			Source:      ledger.Dynamic,
			Reclaim:     r.Reclaim,
			Stripes:     append([]ledger.Stripe(nil), r.Stripes...),
			StripeWidth: r.StripeWidth,
			CreateKey:   "create-" + r.Volume,
		}
		s.PublishBinding(s.Claims[name], v)
		return nil
	})
}
