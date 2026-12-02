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
		s.Attachments == nil || s.AttachIntents == nil || s.Epochs == nil ||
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
			c.Revision == 0 || c.Revision > s.Revision ||
			!validStripeRequest(c) {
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

func validStripeRequest(c Claim) bool {
	if len(c.Stripes) == 0 {
		// A width alone is only a hint for dynamic cross-pool striping; it
		// must be a valid unit multiple.
		return c.StripeWidth == 0 || (c.StripeWidth%StripeUnit == 0 && ValidBytes(c.StripeWidth))
	}
	if len(c.Stripes) < 2 || c.StripeWidth <= 0 || c.StripeWidth%StripeUnit != 0 || !ValidBytes(c.StripeWidth) {
		return false
	}
	seen := make(map[string]bool, len(c.Stripes))
	for _, device := range c.Stripes {
		if !ValidDeviceID(device) || device[:2] != "s-" || seen[device] {
			return false
		}
		seen[device] = true
	}
	return true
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
	parentOf := make(map[string]Volume)
	for _, volume := range s.Volumes {
		for _, stripe := range volume.Stripes {
			if other, ok := parentOf[stripe.Device]; ok {
				return invalid("child %q belongs to more than one striped volume (%s, %s)", stripe.Device, other.ID, volume.ID)
			}
			parentOf[stripe.Device] = volume
		}
	}
	for id, v := range s.Volumes {
		class := s.Classes[v.Class]
		pool, ok := s.Pools[v.Pool]
		if class.Name == "" || !ClassAllows(class, v.Zone) ||
			id != v.ID || !ValidDeviceID(id) ||
			!ValidBytes(v.Bytes) || !ValidPolicy(v.Reclaim) {
			return invalid("invalid volume %q", id)
		}
		if striped, err := validateStripedVolume(v); striped {
			if err != nil {
				return err
			}
			if v.Zone == "" {
				return invalid("invalid striped volume %q", id)
			}
			for _, stripe := range v.Stripes {
				if stripe.Device == id {
					return invalid("striped volume %q collides with a child device", id)
				}
			}
		} else if !ok || v.Zone != pool.Zone || id != v.Device {
			return invalid("invalid volume %q", id)
		}
		switch v.Source {
		case Static:
			prefix := "s-"
			if len(v.Stripes) != 0 {
				prefix = "ss-"
			}
			if len(id) < len(prefix) || id[:len(prefix)] != prefix {
				return invalid("static volume %q has dynamic identity", id)
			}
			if err := ValidateName("striped volume", id[len(prefix):]); err != nil {
				return err
			}
		case Dynamic:
			if id[:2] != "d-" || v.Claim == "" {
				return invalid("dynamic volume %q has invalid claim identity", id)
			}
			if len(v.Stripes) == 0 && id != "d-"+strconv.FormatUint(s.Claims[v.Claim].Serial, 10) {
				return invalid("dynamic volume %q has invalid claim identity", id)
			}
		default:
			return invalid("volume %q has an unknown source", id)
		}
		if err := s.validateVolumeReceipts(v); err != nil {
			return err
		}
		if parent, used := parentOf[id]; used {
			want := Consumed
			if parent.Phase == Deleted {
				want = Deleted
			}
			if v.Phase != want {
				return invalid("child %q is used by striped volume %q but is %s", id, parent.ID, v.Phase)
			}
		}
		if v.Phase == Consumed {
			if _, used := parentOf[id]; !used {
				return invalid("consumed child %q has no striped parent", id)
			}
		}
		switch v.Phase {
		case Available:
			if v.Source != Static || v.Claim != "" {
				return invalid("invalid available volume %q", id)
			}
		case Consumed:
			if v.Source != Static || v.Claim != "" || len(v.Stripes) != 0 {
				return invalid("invalid consumed child %q", id)
			}
		case Allocated, Reclaiming, Retained:
			claim, ok := s.Claims[v.Claim]
			if !ok || claim.Volume != id || claim.Class != v.Class || claim.Bytes > v.Bytes {
				return invalid("volume %q is not paired with a compatible claim", id)
			}
			if claim.Consumer != "" && s.Nodes[claim.Consumer].Zone != v.Zone {
				return invalid("volume %q is outside claim consumer zone", id)
			}
			binding := s.Bindings[claim.Name]
			want := BindingReceipt{
				Claim: claim.Name, Volume: id, Device: v.Device, Pool: v.Pool,
				Zone: v.Zone, Bytes: v.Bytes, Source: v.Source, Stripes: v.Stripes,
				StripeWidth: v.StripeWidth, CreateKey: v.CreateKey, Revision: binding.Revision,
			}
			if !bindingMatches(binding, want) || binding.Revision == 0 || binding.Revision > claim.Revision {
				return invalid("bad binding receipt for volume %q", id)
			}
			if v.Phase == Retained && v.Reclaim != Retain {
				return invalid("volume %q has phase inconsistent with its reclaim policy", id)
			}
		case Deleted:
			if len(v.Stripes) == 0 && v.Reclaim != Delete {
				return invalid("volume %q has phase inconsistent with its reclaim policy", id)
			}
			if v.Claim != "" {
				claim, ok := s.Claims[v.Claim]
				if !ok || claim.Volume != id || claim.Class != v.Class || claim.Bytes > v.Bytes {
					return invalid("volume %q is not paired with a compatible claim", id)
				}
				binding := s.Bindings[claim.Name]
				want := BindingReceipt{
					Claim: claim.Name, Volume: id, Device: v.Device, Pool: v.Pool,
					Zone: v.Zone, Bytes: v.Bytes, Source: v.Source, Stripes: v.Stripes,
					StripeWidth: v.StripeWidth, CreateKey: v.CreateKey, Revision: binding.Revision,
				}
				if !bindingMatches(binding, want) || binding.Revision == 0 || binding.Revision > claim.Revision {
					return invalid("bad binding receipt for volume %q", id)
				}
			} else if len(v.Stripes) != 0 {
				return invalid("deleted striped volume %q has no claim", id)
			}
		default:
			return invalid("unknown phase on volume %q", id)
		}
	}
	return nil
}

// validateStripedVolume checks a striped volume's child set, geometry, and
// receipt coverage. It reports false when the volume is single-device.
func validateStripedVolume(v Volume) (bool, error) {
	if len(v.Stripes) == 0 {
		if v.StripeWidth != 0 {
			return true, invalid("volume %q has a width but no stripes", v.ID)
		}
		return false, nil
	}
	geometry, _ := v.Geometry()
	if err := geometry.validate(); err != nil {
		return true, err
	}
	if v.Bytes != geometry.Bytes() {
		return true, invalid("striped volume %q has a mismatched logical size", v.ID)
	}
	return true, nil
}

// validateVolumeReceipts checks that a volume's creation receipts cover every
// backing device. A single-device volume records one receipt; a striped volume
// records one receipt per child.
func (s *State) validateVolumeReceipts(v Volume) error {
	if len(v.Stripes) == 0 {
		expected := DeviceReceipt{Key: v.CreateKey, Action: "Create", Device: v.Device, Bytes: v.Bytes}
		if v.CreateKey != "create-"+v.ID || s.DeviceReceipts[v.CreateKey] != expected {
			return invalid("volume %q has no matching create receipt", v.ID)
		}
		return nil
	}
	// A static striped volume uses an "ss-" identity; a dynamic one keeps the
	// "d-" identity of its provisioning reservation.
	switch v.Source {
	case Static:
		if !validStripedName(v.ID) {
			return invalid("striped volume %q has an invalid identity", v.ID)
		}
	case Dynamic:
		claim := s.Claims[v.Claim]
		if claim.Serial == 0 || v.ID != "d-"+strconv.FormatUint(claim.Serial, 10) {
			return invalid("striped volume %q has an invalid identity", v.ID)
		}
		for _, stripe := range v.Stripes {
			if stripe.Device == v.ID {
				return invalid("striped volume %q collides with a child device", v.ID)
			}
		}
	}
	for _, stripe := range v.Stripes {
		key := "create-" + stripe.Device
		expected := DeviceReceipt{Key: key, Action: "Create", Device: stripe.Device, Bytes: stripe.Bytes}
		if s.DeviceReceipts[key] != expected {
			return invalid("striped volume %q lacks a create receipt for %q", v.ID, stripe.Device)
		}
	}
	if v.CreateKey != "create-"+v.ID {
		return invalid("striped volume %q has an inconsistent create key", v.ID)
	}
	return nil
}

// bindingMatches compares a binding receipt while treating absent stripes as
// equivalent to a nil slice.
func bindingMatches(binding, want BindingReceipt) bool {
	return binding.Claim == want.Claim && binding.Volume == want.Volume && binding.Device == want.Device &&
		binding.Pool == want.Pool && binding.Zone == want.Zone && binding.Bytes == want.Bytes &&
		binding.Source == want.Source && binding.StripeWidth == want.StripeWidth &&
		binding.CreateKey == want.CreateKey && binding.Revision == want.Revision &&
		sameStripes(binding.Stripes, want.Stripes)
}

func sameStripes(left, right []Stripe) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

// validStripedName reports whether a striped volume ID has the "ss-" prefix
// followed by a valid name.
func validStripedName(id string) bool {
	if len(id) < 4 || id[:3] != "ss-" {
		return false
	}
	return ValidName(id[3:])
}

// SameVolume reports whether two volume records are identical, treating a nil
// stripe list as equal to an empty one.
func SameVolume(left, right Volume) bool {
	return left.ID == right.ID && left.Class == right.Class && left.Pool == right.Pool &&
		left.Zone == right.Zone && left.Bytes == right.Bytes && left.Source == right.Source &&
		left.Reclaim == right.Reclaim && left.Phase == right.Phase && left.Claim == right.Claim &&
		left.Device == right.Device && left.StripeWidth == right.StripeWidth &&
		left.CreateKey == right.CreateKey && sameStripes(left.Stripes, right.Stripes)
}

// SameReservation reports whether two reservations are identical, treating a
// nil stripe list as equal to an empty one.
func SameReservation(left, right Reservation) bool {
	return left.Key == right.Key && left.Claim == right.Claim && left.ClaimRevision == right.ClaimRevision &&
		left.Volume == right.Volume && left.Class == right.Class && left.Pool == right.Pool &&
		left.Zone == right.Zone && left.Bytes == right.Bytes && left.StripeWidth == right.StripeWidth &&
		left.Reclaim == right.Reclaim && sameStripes(left.Stripes, right.Stripes)
}

// SameClaimSpec reports whether two claim requests are identical, treating a
// nil stripe list as equal to an empty one.
func SameClaimSpec(left, right ClaimSpec) bool {
	return left.Name == right.Name && left.Class == right.Class && left.Bytes == right.Bytes &&
		left.StripeWidth == right.StripeWidth && sameDeviceList(left.Stripes, right.Stripes)
}

func sameDeviceList(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

// ValidateClaimSpec checks a claim request before it is submitted.
func ValidateClaimSpec(spec ClaimSpec) error {
	if err := ValidateName("claim", spec.Name); err != nil {
		return err
	}
	if err := ValidateName("class", spec.Class); err != nil {
		return err
	}
	if !ValidBytes(spec.Bytes) {
		return fmt.Errorf("%w: claim bytes outside supported range", ErrInvalid)
	}
	if len(spec.Stripes) == 0 {
		if spec.StripeWidth != 0 && (spec.StripeWidth%StripeUnit != 0 || !ValidBytes(spec.StripeWidth)) {
			return fmt.Errorf("%w: stripe width must be a positive multiple of %d", ErrInvalid, StripeUnit)
		}
		return nil
	}
	return spec.ValidateClaimShape()
}

// ValidateClaimShape checks only the stripe request portion of a claim.
func (spec ClaimSpec) ValidateClaimShape() error {
	if !validStripeRequest(Claim{ClaimSpec: spec}) {
		return fmt.Errorf("%w: invalid stripe request", ErrInvalid)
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
			s.Volumes[id].ID != "" || (c.Consumer != "" && s.Nodes[c.Consumer].Zone != r.Zone) ||
			len(c.Stripes) != 0 {
			return invalid("bad reservation for %q", name)
		}
		if len(r.Stripes) == 0 {
			if r.StripeWidth != 0 {
				return invalid("bad reservation for %q", name)
			}
			continue
		}
		geometry := StripeGeometry{Stripes: r.Stripes, Width: r.StripeWidth}
		if err := geometry.validate(); err != nil {
			return err
		}
		if geometry.Bytes() < c.Bytes {
			return invalid("bad reservation for %q", name)
		}
		for _, stripe := range r.Stripes {
			childPool, ok := s.Pools[stripe.Pool]
			if !ok || childPool.Zone != r.Zone || stripe.Device == id {
				return invalid("bad reservation for %q", name)
			}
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
			v.Reclaim != r.Policy ||
			s.Attachments[v.ID] != r.Attachment {
			return invalid("bad reclaim intent for %q", name)
		}
		if r.Striped {
			if len(v.Stripes) == 0 || r.DetachKey != "" || r.DeleteKey != "" {
				return invalid("bad striped reclaim for %q", name)
			}
			continue
		}
		if len(v.Stripes) != 0 {
			return invalid("bad reclaim intent for %q", name)
		}
		if (r.DeleteKey != "") != (r.Policy == Delete) ||
			(r.Policy == Delete && r.DeleteKey != "delete-"+v.ID) {
			return invalid("bad reclaim intent for %q", name)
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
	wantKey := "attach-" + v.ID + "-" + strconv.FormatUint(a.Epoch, 10)
	if len(v.Stripes) != 0 {
		wantKey = ChildAttachKey(v.Stripes[0].Device, a.Epoch)
	}
	if v.ID == "" || !ok || node.Zone != v.Zone || a.Volume != v.ID ||
		a.Epoch == 0 || a.Token == "" || a.AttachKey != wantKey {
		return invalid("bad attachment identity for volume %q", v.ID)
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
		receiptDevice := v.Device
		if len(v.Stripes) != 0 {
			receiptDevice = v.Stripes[0].Device
		}
		expected := DeviceReceipt{Key: a.AttachKey, Action: string(Connect), Device: receiptDevice, Node: a.Node, Epoch: a.Epoch}
		if s.DeviceReceipts[a.AttachKey] != expected {
			return invalid("active attachment %q lacks matching receipt", id)
		}
	}
	for id, a := range s.AttachIntents {
		v := s.Volumes[id]
		if v.Phase != Allocated || a.Volume != id || s.Attachments[id] != a.Previous {
			return invalid("invalid attach intent for %q", id)
		}
		switch a.Action {
		case Connect:
			if err := s.checkAttachment(v, a.Target); err != nil {
				return err
			}
			if a.Key != a.Target.AttachKey || a.Target.Epoch != s.Epochs[id] || a.Target.Epoch <= a.Previous.Epoch {
				return invalid("invalid pending connect for %q", id)
			}
		case Disconnect:
			key := "detach-" + a.Previous.AttachKey
			if len(v.Stripes) != 0 {
				key = ChildDetachKey(v.Stripes[0].Device, a.Previous.Epoch)
			}
			if a.Previous.Empty() || a.Target != a.Previous || a.Key != key {
				return invalid("invalid pending disconnect for %q", id)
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
		case string(Connect), string(Disconnect):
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
