package claims

import (
	"cmp"
	"maps"
	"slices"

	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/placement"
)

type AttachmentStatus struct {
	Volume    string `json:"volume"`
	Node      string `json:"node"`
	Epoch     uint64 `json:"epoch"`
	AttachKey string `json:"attachKey"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

type VolumeStatus struct {
	Volume    ledger.Volume      `json:"volume"`
	Active    *AttachmentStatus  `json:"active,omitempty"`
	Readers   []AttachmentStatus `json:"readers,omitempty"`
	Pending   string             `json:"pending,omitempty"`
	NextEpoch uint64             `json:"nextEpoch,omitempty"`
}

type Status struct {
	Version       int          `json:"version"`
	Revision      uint64       `json:"revision"`
	Claims        int          `json:"claims"`
	Volumes       int          `json:"volumes"`
	Pending       int          `json:"pending"`
	Reservations  int          `json:"reservations"`
	Registrations int          `json:"registrations"`
	Attaching     int          `json:"attaching"`
	Reclaiming    int          `json:"reclaiming"`
	Active        int          `json:"active"`
	Driver        driver.Stats `json:"driver"`
}

type EventPage struct {
	Revision  uint64         `json:"revision"`
	Truncated bool           `json:"truncated"`
	Events    []ledger.Event `json:"events"`
}

type Topology struct {
	Nodes    []ledger.Node         `json:"nodes"`
	Classes  []ledger.StorageClass `json:"classes"`
	Capacity []ledger.PoolUsage    `json:"capacity"`
}

func (c *Controller) Claim(name string) (ledger.Claim, error) {
	var result ledger.Claim
	err := c.store.Inspect(func(s *ledger.State) error {
		result = s.Claims[name]
		if result.Name == "" {
			return missing("claim", name)
		}
		return nil
	})
	return result, err
}

func (c *Controller) Claims() ([]ledger.Claim, error) {
	list := []ledger.Claim{}
	err := c.store.Inspect(func(s *ledger.State) error {
		list = append(list, slices.SortedFunc(maps.Values(s.Claims), func(a, b ledger.Claim) int {
			return cmp.Compare(a.Serial, b.Serial)
		})...)
		return nil
	})
	return list, err
}

func (c *Controller) Volume(id string) (VolumeStatus, error) {
	var result VolumeStatus
	err := c.store.Inspect(func(s *ledger.State) error {
		if s.Volumes[id].ID == "" {
			return missing("volume", id)
		}
		result = volumeStatus(s, id)
		return nil
	})
	return result, err
}

func volumeStatus(s *ledger.State, id string) VolumeStatus {
	result := VolumeStatus{Volume: s.Volumes[id]}
	if active := s.Attachments[id]; !active.Empty() && result.Volume.Phase == ledger.Allocated && s.AttachIntents[id].Key == "" {
		result.Active = &AttachmentStatus{
			Volume:    active.Volume,
			Node:      active.Node,
			Epoch:     active.Epoch,
			AttachKey: active.AttachKey,
		}
	}
	if result.Volume.SharedRead {
		result.Readers = []AttachmentStatus{}
		for _, a := range s.SharedAttachments {
			if a.Volume == id {
				result.Readers = append(result.Readers, AttachmentStatus{
					Volume:    a.Volume,
					Node:      a.Node,
					Epoch:     a.Epoch,
					AttachKey: a.AttachKey,
					ReadOnly:  true,
				})
			}
		}
		slices.SortFunc(result.Readers, func(a, b AttachmentStatus) int {
			if a.Node != b.Node {
				return cmp.Compare(a.Node, b.Node)
			}
			return cmp.Compare(a.Epoch, b.Epoch)
		})
	}
	if intent := s.AttachIntents[id]; intent.Key != "" {
		result.Pending = string(intent.Action)
		result.NextEpoch = intent.Target.Epoch
	}
	return result
}

func (c *Controller) Volumes() ([]VolumeStatus, error) {
	result := []VolumeStatus{}
	err := c.store.Inspect(func(s *ledger.State) error {
		for _, id := range slices.Sorted(maps.Keys(s.Volumes)) {
			result = append(result, volumeStatus(s, id))
		}
		return nil
	})
	return result, err
}

func (c *Controller) Binding(name string) (ledger.BindingReceipt, error) {
	var receipt ledger.BindingReceipt
	err := c.store.Inspect(func(s *ledger.State) error {
		receipt = s.Bindings[name]
		if receipt.Claim == "" {
			return missing("binding receipt", name)
		}
		return nil
	})
	return receipt, err
}

func (c *Controller) Reclaim(name string) (ledger.ReclaimReceipt, error) {
	var receipt ledger.ReclaimReceipt
	err := c.store.Inspect(func(s *ledger.State) error {
		receipt = s.ReleaseReceipts[name]
		if receipt.Claim == "" {
			return missing("reclaim receipt", name)
		}
		return nil
	})
	return receipt, err
}

func (c *Controller) DeviceReceipt(key string) (ledger.DeviceReceipt, error) {
	var receipt ledger.DeviceReceipt
	err := c.store.Inspect(func(s *ledger.State) error {
		receipt = s.DeviceReceipts[key]
		if receipt.Key == "" {
			return missing("device receipt", key)
		}
		return nil
	})
	return receipt, err
}

func (c *Controller) Events(after uint64) (EventPage, error) {
	var result EventPage
	err := c.store.Inspect(func(s *ledger.State) error {
		result.Revision = s.Revision
		result.Events, result.Truncated = s.EventsAfter(after)
		return nil
	})
	return result, err
}

func (c *Controller) Topology(zone string) (Topology, error) {
	result := Topology{Nodes: []ledger.Node{}, Classes: []ledger.StorageClass{}}
	err := c.store.Inspect(func(s *ledger.State) error {
		var err error
		result.Capacity, err = placement.Capacity(s, zone)
		if err != nil {
			return err
		}
		for _, name := range slices.Sorted(maps.Keys(s.Nodes)) {
			node := s.Nodes[name]
			if zone == "" || node.Zone == zone {
				result.Nodes = append(result.Nodes, node)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(s.Classes)) {
			class := s.Classes[name]
			if zone == "" || ledger.ClassAllows(class, zone) {
				class.Zones = slices.Clone(class.Zones)
				result.Classes = append(result.Classes, class)
			}
		}
		return nil
	})
	return result, err
}

func (c *Controller) Status() (Status, error) {
	var result Status
	err := c.store.Inspect(func(s *ledger.State) error {
		result = Status{
			Version:       s.Version,
			Revision:      s.Revision,
			Claims:        len(s.Claims),
			Volumes:       len(s.Volumes),
			Reservations:  len(s.Reservations),
			Registrations: len(s.StaticIntents),
			Attaching:     len(s.AttachIntents),
			Reclaiming:    len(s.Reclaims),
			Driver:        c.local.Stats(),
		}
		for _, claim := range s.Claims {
			if claim.Phase == ledger.Pending {
				result.Pending++
			}
		}
		for id := range s.Attachments {
			if s.Volumes[id].Phase == ledger.Allocated && s.AttachIntents[id].Key == "" {
				result.Active++
			}
		}
		for range s.SharedAttachments {
			result.Active++
		}
		return nil
	})
	return result, err
}
