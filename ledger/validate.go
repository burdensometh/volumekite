package ledger

import (
	"fmt"
	"reflect"
	"strconv"
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func (s *State) Validate() error {
	if s.Version != Version {
		return invalid("unsupported ledger version %d", s.Version)
	}
	if s.Nodes == nil || s.Pools == nil || s.Classes == nil || s.Claims == nil ||
		s.Volumes == nil || s.Reservations == nil || s.StaticIntents == nil ||
		s.Attachments == nil || s.SharedAttachments == nil || s.AttachIntents == nil || s.Epochs == nil ||
		s.Reclaims == nil || s.DeviceReceipts == nil || s.Bindings == nil ||
		s.ReleaseReceipts == nil || s.AttachmentChanges == nil || s.Events == nil {
		return invalid("v1 collections are required")
	}
	for _, check := range []func() error{
		s.validateTopology, s.validateClaims, s.validateVolumes,
		s.validateOperations, s.validateAttachments, s.validateReceipts, s.validateAttachmentChanges, s.validateEvents,
	} {
		if err := check(); err != nil {
			return err
		}
	}
	_, err := s.PoolUsage()
	return err
}

func (s *State) validateTopology() error {
	for key, node := range s.Nodes {
		if key != node.Name || !ValidName(key) || !ValidName(node.Zone) {
			return invalid("invalid node %q", key)
		}
	}
	for key, p := range s.Pools {
		if key != p.Name || !ValidName(key) || !ValidName(p.Zone) || p.Bytes <= 0 {
			return invalid("invalid pool %q", key)
		}
	}
	for key, class := range s.Classes {
		clean, err := ValidateClass(class)
		if err != nil || key != class.Name || !reflect.DeepEqual(clean, class) {
			return invalid("invalid or noncanonical storage class %q", key)
		}
	}
	return nil
}

func (s *State) validateClaims() error {
	usedSerials := make(map[uint64]bool, len(s.Claims))
	for key, c := range s.Claims {
		if key != c.Name || !ValidName(key) || !ValidBytes(c.Bytes) ||
			c.Serial == 0 || c.Serial > s.Sequence || usedSerials[c.Serial] ||
			c.Revision == 0 || c.Revision > s.Revision {
			return invalid("invalid claim %q", key)
		}
		usedSerials[c.Serial] = true
		class, ok := s.Classes[c.Class]
		if !ok {
			return invalid("claim %q refers to unknown class %q", key, c.Class)
		}
		if c.Consumer != "" {
			node, ok := s.Nodes[c.Consumer]
			if !ok || !ClassAllows(class, node.Zone) {
				return invalid("claim %q has an invalid consumer", key)
			}
		}
		if err := s.validateClaimLinks(c); err != nil {
			return err
		}
	}
	return nil
}

func (s *State) validateClaimLinks(c Claim) error {
	_, reserved := s.Reservations[c.Name]
	_, reclaiming := s.Reclaims[c.Name]
	_, bound := s.Bindings[c.Name]
	_, released := s.ReleaseReceipts[c.Name]
	v := s.Volumes[c.Volume]
	switch c.Phase {
	case Pending:
		if c.Volume != "" || reserved || bound || reclaiming || released {
			return invalid("pending claim %q has unexpected links", c.Name)
		}
	case Reserved:
		if c.Volume != "" || !reserved || bound || reclaiming || released {
			return invalid("reserved claim %q has unexpected links", c.Name)
		}
	case Bound:
		if v.Phase != Allocated || v.Claim != c.Name || reserved || !bound || reclaiming || released {
			return invalid("bound claim %q is not paired with a bound volume", c.Name)
		}
	case Releasing:
		if v.Phase != Reclaiming || v.Claim != c.Name || reserved || !bound || !reclaiming || released {
			return invalid("releasing claim %q is not paired with a reclaiming volume", c.Name)
		}
	case Released:
		if reserved || reclaiming || !released || (c.Volume != "") != bound {
			return invalid("released claim %q has unexpected links", c.Name)
		}
		if bound && (v.Claim != c.Name || (v.Phase != Retained && v.Phase != Deleted)) {
			return invalid("released claim %q has invalid prior volume", c.Name)
		}
	default:
		return invalid("unknown phase on claim %q", c.Name)
	}
	return nil
}

func (s *State) validateVolumes() error {
	for id, v := range s.Volumes {
		pool, ok := s.Pools[v.Pool]
		class := s.Classes[v.Class]
		if !ok || class.Name == "" || !ClassAllows(class, v.Zone) ||
			id != v.ID || id != v.Device || !ValidDeviceID(id) ||
			v.Zone != pool.Zone || !ValidBytes(v.Bytes) || !ValidPolicy(v.Reclaim) ||
			v.SharedRead != class.SharedRead {
			return invalid("invalid volume %q", id)
		}
		switch v.Source {
		case Static:
			if id[:2] != "s-" {
				return invalid("static volume %q has dynamic identity", id)
			}
		case Dynamic:
			if id[:2] != "d-" || v.Claim == "" || id != "d-"+strconv.FormatUint(s.Claims[v.Claim].Serial, 10) {
				return invalid("dynamic volume %q has invalid claim identity", id)
			}
		default:
			return invalid("volume %q has an unknown source", id)
		}
		expected := DeviceReceipt{Key: v.CreateKey, Action: "Create", Device: v.Device, Bytes: v.Bytes}
		if v.CreateKey != "create-"+v.ID || s.DeviceReceipts[v.CreateKey] != expected {
			return invalid("volume %q has no matching create receipt", id)
		}
		switch v.Phase {
		case Available:
			if v.Source != Static || v.Claim != "" {
				return invalid("invalid available volume %q", id)
			}
		case Allocated, Reclaiming, Retained, Deleted:
			claim, ok := s.Claims[v.Claim]
			if !ok || claim.Volume != id || claim.Class != v.Class || claim.Bytes > v.Bytes {
				return invalid("volume %q is not paired with a compatible claim", id)
			}
			if claim.Consumer != "" && s.Nodes[claim.Consumer].Zone != v.Zone {
				return invalid("volume %q is outside claim consumer zone", id)
			}
			binding := s.Bindings[claim.Name]
			if binding != (BindingReceipt{
				Claim: claim.Name, Volume: id, Device: v.Device, Pool: v.Pool,
				Zone: v.Zone, Bytes: v.Bytes, Source: v.Source, CreateKey: v.CreateKey, Revision: binding.Revision,
			}) || binding.Revision == 0 || binding.Revision > claim.Revision {
				return invalid("bad binding receipt for volume %q", id)
			}
			if v.Phase == Retained && v.Reclaim != Retain || v.Phase == Deleted && v.Reclaim != Delete {
				return invalid("volume %q has phase inconsistent with its reclaim policy", id)
			}
		default:
			return invalid("unknown phase on volume %q", id)
		}
	}
	return nil
}

func (s *State) validateOperations() error {
	for name, r := range s.Reservations {
		c, ok := s.Claims[name]
		pool, poolOK := s.Pools[r.Pool]
		class := s.Classes[r.Class]
		id := "d-" + strconv.FormatUint(c.Serial, 10)
		if !ok || !poolOK || !class.Provision || !ClassAllows(class, r.Zone) ||
			c.Phase != Reserved || r.Claim != name || r.ClaimRevision != c.Revision ||
			r.Bytes != c.Bytes || c.Class != r.Class || class.Reclaim != r.Reclaim ||
			pool.Zone != r.Zone || r.Volume != id || r.Key != "create-"+id ||
			s.Volumes[id].ID != "" || (c.Consumer != "" && s.Nodes[c.Consumer].Zone != r.Zone) {
			return invalid("bad reservation for %q", name)
		}
	}
	for id, intent := range s.StaticIntents {
		spec := intent.Spec
		pool, ok := s.Pools[spec.Pool]
		class := s.Classes[spec.Class]
		if !ok || class.Name == "" || !ClassAllows(class, intent.Zone) || intent.Zone != pool.Zone ||
			!ValidName(spec.Name) || id != "s-"+spec.Name || intent.Key != "create-"+id ||
			!ValidBytes(spec.Bytes) || intent.Reclaim != class.Reclaim || s.Volumes[id].ID != "" {
			return invalid("bad registration intent for %q", id)
		}
	}
	for name, r := range s.Reclaims {
		c := s.Claims[name]
		v := s.Volumes[r.Volume]
		if c.Phase != Releasing || v.Phase != Reclaiming || c.Volume != r.Volume || r.Claim != name ||
			v.Reclaim != r.Policy || (r.DeleteKey != "") != (r.Policy == Delete) ||
			(r.Policy == Delete && r.DeleteKey != "delete-"+v.ID) ||
			s.Attachments[v.ID] != r.Attachment {
			return invalid("bad reclaim intent for %q", name)
		}
		if v.SharedRead {
			if !r.Shared || r.SharedEpoch != s.Epochs[v.ID] ||
				len(r.SharedReaders) != s.countReaders(v.ID) {
				return invalid("bad shared reclaim intent for %q", name)
			}
			if r.Attachment.Empty() != (r.DetachKey == "") ||
				(r.DetachKey != "" && r.DetachKey != "reclaim-"+r.Attachment.AttachKey) {
				return invalid("bad shared reclaim detach for %q", name)
			}
			seen := make(map[string]bool, len(r.SharedReaders))
			for _, a := range r.SharedReaders {
				if err := s.checkAttachment(v, a); err != nil || !a.ReadOnly ||
					s.SharedAttachments[a.AttachKey] != a || seen[a.AttachKey] {
					return invalid("bad shared reader for reclaim %q", name)
				}
				seen[a.AttachKey] = true
			}
			continue
		}
		if r.Shared || r.SharedEpoch != 0 || len(r.SharedReaders) != 0 {
			return invalid("bad shared fields on exclusive reclaim %q", name)
		}
		if r.Attachment.Empty() != (r.DetachKey == "") ||
			(r.DetachKey != "" && r.DetachKey != "reclaim-"+r.Attachment.AttachKey) {
			return invalid("bad reclaim detach for %q", name)
		}
	}
	return nil
}

func (s *State) checkAttachment(v Volume, a Attachment) error {
	node, ok := s.Nodes[a.Node]
	if v.ID == "" || !ok || node.Zone != v.Zone || a.Volume != v.ID ||
		a.Epoch == 0 || a.Token == "" || a.AttachKey != "attach-"+v.ID+"-"+strconv.FormatUint(a.Epoch, 10) {
		return invalid("bad attachment identity for volume %q", v.ID)
	}
	if a.ReadOnly && !v.SharedRead {
		return invalid("attachment %q is read-only on a volume without shared reads", v.ID)
	}
	return nil
}

func (s *State) validateAttachments() error {
	for id, a := range s.Attachments {
		v := s.Volumes[id]
		if err := s.checkAttachment(v, a); err != nil {
			return err
		}
		if (v.Phase != Allocated && v.Phase != Reclaiming) ||
			a.Epoch > s.Epochs[id] {
			return invalid("active attachment %q has invalid phase or epoch", id)
		}
		if a.ReadOnly {
			return invalid("exclusive attachment %q is read-only", id)
		}
		expected := DeviceReceipt{Key: a.AttachKey, Action: string(Connect), Device: v.Device, Node: a.Node, Epoch: a.Epoch}
		if s.DeviceReceipts[a.AttachKey] != expected {
			return invalid("active attachment %q lacks matching receipt", id)
		}
	}
	for key, a := range s.SharedAttachments {
		v := s.Volumes[a.Volume]
		if err := s.checkAttachment(v, a); err != nil {
			return err
		}
		if v.ID == "" || !v.SharedRead || (v.Phase != Allocated && v.Phase != Reclaiming) || !a.ReadOnly ||
			a.Epoch == 0 || a.Epoch > s.Epochs[v.ID] {
			return invalid("shared attachment %q has invalid volume, phase or epoch", key)
		}
		if _, exclusive := s.Attachments[v.ID]; exclusive {
			return invalid("shared-read volume %q has both readers and an exclusive attachment", v.ID)
		}
		expected := DeviceReceipt{Key: a.AttachKey, Action: string(AttachShared), Device: v.Device, Node: a.Node, Epoch: a.Epoch}
		if s.DeviceReceipts[a.AttachKey] != expected {
			return invalid("shared attachment %q lacks matching receipt", key)
		}
	}
	for id, a := range s.Attachments {
		if _, shared := s.SharedAttachments[a.AttachKey]; shared {
			return invalid("attachment %q is both exclusive and shared", id)
		}
	}
	for id, a := range s.AttachIntents {
		v := s.Volumes[id]
		if v.Phase != Allocated || a.Volume != id {
			return invalid("invalid attach intent for %q", id)
		}
		switch a.Action {
		case Connect:
			if s.Attachments[id] != a.Previous {
				return invalid("invalid pending connect for %q", id)
			}
			if err := s.checkAttachment(v, a.Target); err != nil {
				return err
			}
			if a.Target.ReadOnly || a.Key != a.Target.AttachKey || a.Target.Epoch != s.Epochs[id] || a.Target.Epoch <= a.Previous.Epoch {
				return invalid("invalid pending connect for %q", id)
			}
		case Disconnect:
			if a.Previous.Empty() || a.Target != a.Previous || a.Key != "detach-"+a.Previous.AttachKey ||
				s.Attachments[id] != a.Previous {
				return invalid("invalid pending disconnect for %q", id)
			}
		case AttachShared:
			if _, exclusive := s.Attachments[id]; exclusive {
				return invalid("invalid pending shared attach for %q", id)
			}
			if !s.hasShared(a.Previous) {
				return invalid("invalid pending shared attach for %q", id)
			}
			if err := s.checkAttachment(v, a.Target); err != nil {
				return err
			}
			if !a.Target.ReadOnly || a.Key != a.Target.AttachKey || a.Target.Epoch != s.Epochs[id] ||
				a.Target.Epoch <= a.Previous.Epoch || a.Target.Epoch <= s.maxSharedEpoch(id) {
				return invalid("invalid pending shared attach for %q", id)
			}
			if _, duplicate := s.SharedAttachments[a.Target.AttachKey]; duplicate {
				return invalid("duplicate shared attachment for %q", id)
			}
		case DetachShared:
			if s.SharedAttachments[a.Previous.AttachKey] != a.Previous ||
				a.Target != a.Previous || !a.Previous.ReadOnly || a.Key != "detach-"+a.Previous.AttachKey {
				return invalid("invalid pending shared detach for %q", id)
			}
		default:
			return invalid("unknown attach operation for %q", id)
		}
	}
	for id, epoch := range s.Epochs {
		if s.Volumes[id].ID == "" || epoch == 0 {
			return invalid("bad attach epoch for %q", id)
		}
	}
	return nil
}

func (s *State) hasShared(a Attachment) bool {
	return a.AttachKey == "" || s.SharedAttachments[a.AttachKey] == a
}

func (s *State) countReaders(id string) int {
	count := 0
	for _, a := range s.SharedAttachments {
		if a.Volume == id {
			count++
		}
	}
	return count
}

func (s *State) maxSharedEpoch(id string) uint64 {
	var max uint64
	for _, a := range s.SharedAttachments {
		if a.Volume == id && a.Epoch > max {
			max = a.Epoch
		}
	}
	return max
}

func (s *State) validateReceipts() error {
	for key, r := range s.DeviceReceipts {
		if key == "" || key != r.Key || !ValidDeviceID(r.Device) {
			return invalid("invalid device receipt %q", key)
		}
		switch r.Action {
		case "Create":
			if !ValidBytes(r.Bytes) || r.Node != "" || r.Epoch != 0 {
				return invalid("bad create receipt %q", key)
			}
		case "Delete":
			if r.Bytes != 0 || r.Node != "" || r.Epoch != 0 {
				return invalid("bad delete receipt %q", key)
			}
		case string(Connect), string(Disconnect), string(AttachShared), string(DetachShared):
			if r.Bytes != 0 || s.Nodes[r.Node].Name == "" || r.Epoch == 0 {
				return invalid("bad attachment receipt %q", key)
			}
		default:
			return invalid("unrecognized device action %q", r.Action)
		}
	}
	for name, r := range s.Bindings {
		if name != r.Claim || s.Claims[name].Volume != r.Volume || s.Volumes[r.Volume].Claim != name {
			return invalid("orphan binding receipt %q", name)
		}
	}
	for name, r := range s.ReleaseReceipts {
		c := s.Claims[name]
		if r.Revision == 0 || r.Revision != c.Revision || c.Phase != Released ||
			r.Claim != name || r.Volume != c.Volume {
			return invalid("bad release receipt %q", name)
		}
		if r.Volume == "" {
			if r.Policy != "" || r.Detached || r.Deleted {
				return invalid("bad release receipt without volume %q", name)
			}
		} else if v := s.Volumes[r.Volume]; v.Reclaim != r.Policy || r.Deleted != (v.Phase == Deleted) {
			return invalid("bad release result on volume %q", r.Volume)
		}
	}
	return nil
}

func (s *State) validateEvents() error {
	expected := uint64(EventLimit)
	if s.Revision < expected {
		expected = s.Revision
	}
	if uint64(len(s.Events)) != expected {
		return invalid("v1 event window does not match revision")
	}
	for i, marker := range s.Events {
		number := s.Revision - expected + uint64(i) + 1
		if marker.Revision != number || marker.At.IsZero() || marker.Kind == "" || marker.Resource == "" {
			return invalid("bad event at revision %d", number)
		}
	}
	return nil
}
