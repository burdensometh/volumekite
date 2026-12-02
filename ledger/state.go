package ledger

import (
	"fmt"
	"maps"
	"slices"
)

const EventLimit = 256

func NewState() *State {
	return &State{
		Version:           Version,
		Nodes:             make(map[string]Node),
		Pools:             make(map[string]Pool),
		Classes:           make(map[string]StorageClass),
		Claims:            make(map[string]Claim),
		Volumes:           make(map[string]Volume),
		Reservations:      make(map[string]Reservation),
		StaticIntents:     make(map[string]StaticIntent),
		Attachments:       make(map[string]Attachment),
		AttachIntents:     make(map[string]AttachIntent),
		Epochs:            make(map[string]uint64),
		Reclaims:          make(map[string]ReclaimIntent),
		DeviceReceipts:    make(map[string]DeviceReceipt),
		Bindings:          make(map[string]BindingReceipt),
		ReleaseReceipts:   make(map[string]ReclaimReceipt),
		AttachmentChanges: make(map[string]AttachmentChange),
		Events:            make([]Event, 0),
	}
}

func (s *State) Clone() *State {
	out := *s
	out.Nodes = maps.Clone(s.Nodes)
	out.Pools = maps.Clone(s.Pools)
	out.Classes = maps.Clone(s.Classes)
	for name, class := range out.Classes {
		class.Zones = slices.Clone(class.Zones)
		out.Classes[name] = class
	}
	out.Claims = maps.Clone(s.Claims)
	for name, claim := range out.Claims {
		claim.Stripes = slices.Clone(claim.Stripes)
		out.Claims[name] = claim
	}
	out.Volumes = maps.Clone(s.Volumes)
	for id, volume := range out.Volumes {
		volume.Stripes = slices.Clone(volume.Stripes)
		out.Volumes[id] = volume
	}
	out.Reservations = maps.Clone(s.Reservations)
	for name, reservation := range out.Reservations {
		reservation.Stripes = slices.Clone(reservation.Stripes)
		out.Reservations[name] = reservation
	}
	out.StaticIntents = maps.Clone(s.StaticIntents)
	out.Attachments = maps.Clone(s.Attachments)
	out.AttachIntents = maps.Clone(s.AttachIntents)
	out.Epochs = maps.Clone(s.Epochs)
	out.Reclaims = maps.Clone(s.Reclaims)
	out.DeviceReceipts = maps.Clone(s.DeviceReceipts)
	out.Bindings = maps.Clone(s.Bindings)
	for name, binding := range out.Bindings {
		binding.Stripes = slices.Clone(binding.Stripes)
		out.Bindings[name] = binding
	}
	out.ReleaseReceipts = maps.Clone(s.ReleaseReceipts)
	out.AttachmentChanges = maps.Clone(s.AttachmentChanges)
	out.Events = slices.Clone(s.Events)
	return &out
}

func (s *State) PutDeviceReceipt(r DeviceReceipt) error {
	if r.Key == "" || !ValidDeviceID(r.Device) || r.Action == "" {
		return fmt.Errorf("%w: incomplete device receipt", ErrInvalid)
	}
	if previous, exists := s.DeviceReceipts[r.Key]; exists && previous != r {
		return fmt.Errorf("%w: device receipt %q changed", ErrConflict, r.Key)
	}
	s.DeviceReceipts[r.Key] = r
	return nil
}

func (s *State) PublishBinding(claim Claim, volume Volume) {
	claim.Phase = Bound
	claim.Volume = volume.ID
	claim.Reason = ""
	claim.Revision = s.Revision
	volume.Phase = Allocated
	volume.Claim = claim.Name
	volume.Stripes = slices.Clone(volume.Stripes)
	s.Claims[claim.Name] = claim
	s.Volumes[volume.ID] = volume
	s.Bindings[claim.Name] = BindingReceipt{
		Claim:       claim.Name,
		Volume:      volume.ID,
		Device:      volume.Device,
		Pool:        volume.Pool,
		Zone:        volume.Zone,
		Bytes:       volume.Bytes,
		Source:      volume.Source,
		Stripes:     slices.Clone(volume.Stripes),
		StripeWidth: volume.StripeWidth,
		CreateKey:   volume.CreateKey,
		Revision:    s.Revision,
	}
}

func (s *State) EventsAfter(revision uint64) ([]Event, bool) {
	if len(s.Events) == 0 {
		return []Event{}, false
	}
	oldest := s.Events[0].Revision
	truncated := oldest > 1 && revision < oldest-1
	i, _ := slices.BinarySearchFunc(s.Events, revision, func(event Event, value uint64) int {
		if event.Revision <= value {
			return -1
		}
		return 1
	})
	results := make([]Event, len(s.Events)-i)
	copy(results, s.Events[i:])
	return results, truncated
}

type PoolUsage struct {
	Pool
	Used     int64 `json:"used"`
	Reserved int64 `json:"reserved"`
	Free     int64 `json:"free"`
}

func (s *State) PoolUsage() (map[string]PoolUsage, error) {
	usage := make(map[string]PoolUsage, len(s.Pools))
	for key, pool := range s.Pools {
		usage[key] = PoolUsage{Pool: pool, Free: pool.Bytes}
	}
	for _, volume := range s.Volumes {
		if !volume.OccupiesPool() {
			continue
		}
		if geometry, striped := volume.Geometry(); striped {
			for _, stripe := range geometry.Stripes {
				if err := charge(usage, stripe.Pool, stripe.Bytes, false); err != nil {
					return nil, err
				}
			}
			continue
		}
		if err := charge(usage, volume.Pool, volume.Bytes, false); err != nil {
			return nil, err
		}
	}
	for _, reservation := range s.Reservations {
		if len(reservation.Stripes) != 0 {
			geometry := StripeGeometry{Stripes: reservation.Stripes, Width: reservation.StripeWidth}
			for _, stripe := range geometry.Stripes {
				if err := charge(usage, stripe.Pool, stripe.Bytes, true); err != nil {
					return nil, err
				}
			}
			continue
		}
		if err := charge(usage, reservation.Pool, reservation.Bytes, true); err != nil {
			return nil, err
		}
	}
	for _, intent := range s.StaticIntents {
		if err := charge(usage, intent.Spec.Pool, intent.Spec.Bytes, true); err != nil {
			return nil, err
		}
	}
	return usage, nil
}

func charge(usage map[string]PoolUsage, name string, amount int64, reserved bool) error {
	pool, ok := usage[name]
	if !ok || !ValidBytes(amount) {
		return fmt.Errorf("%w: invalid charge to pool %q", ErrInvalid, name)
	}
	if amount > pool.Free {
		return fmt.Errorf("%w: pool %q has %d free bytes, charge needs %d", ErrExhausted, name, pool.Free, amount)
	}
	pool.Free -= amount
	if reserved {
		pool.Reserved += amount
	} else {
		pool.Used += amount
	}
	usage[name] = pool
	return nil
}
