package placement

import (
	"fmt"
	"slices"
	"strings"

	"volumekite/ledger"
)

type Reason string

const (
	WaitingForConsumer Reason = "WaitingForConsumer"
	NoMatchingStatic   Reason = "NoMatchingStaticVolume"
	NoCapacity         Reason = "InsufficientTopologyCapacity"
	NoStripedMatch     Reason = "NoMatchingStaticStripes"
)

type Request struct {
	Claim       string
	Serial      uint64
	Class       ledger.StorageClass
	Bytes       int64
	Consumer    ledger.Node
	Stripes     []string
	StripeWidth int64
}

type Decision struct {
	Volume         string
	Pool           string
	Zone           string
	Reason         Reason
	Stripes        []ledger.Stripe
	StripeWidth    int64
	DynamicStripes bool
	StaticExamined int
	PoolsExamined  int
}

func (d Decision) Striped() bool {
	return len(d.Stripes) != 0
}

type Planner struct{}

func (Planner) Choose(state *ledger.State, req Request) (Decision, error) {
	if req.Class.Name == "" || !ledger.ValidBytes(req.Bytes) {
		return Decision{}, fmt.Errorf("%w: invalid placement request", ledger.ErrInvalid)
	}
	if req.Class.Mode == ledger.WaitForConsumer && req.Consumer.Name == "" {
		return Decision{Reason: WaitingForConsumer}, nil
	}
	if req.Consumer.Name != "" && !ledger.ClassAllows(req.Class, req.Consumer.Zone) {
		return Decision{}, fmt.Errorf("%w: consumer %q is outside allowed zones", ledger.ErrConflict, req.Consumer.Name)
	}
	if len(req.Stripes) != 0 {
		return chooseStripes(state.Volumes, req)
	}
	reserved := reservedChildren(state)
	result := chooseStatic(state.Volumes, req, reserved)
	if result.Volume != "" {
		return result, nil
	}
	if !req.Class.Provision {
		result.Reason = NoMatchingStatic
		return result, nil
	}
	usage, err := state.PoolUsage()
	if err != nil {
		return Decision{}, err
	}
	var best ledger.PoolUsage
	for _, pool := range usage {
		result.PoolsExamined++
		if !zoneMatches(req, pool.Zone) || pool.Free < req.Bytes {
			continue
		}
		if best.Name == "" || preferPool(pool, best) {
			best = pool
		}
	}
	if best.Name == "" {
		if striped, ok, err := chooseDynamicStripes(usage, req); err != nil {
			return Decision{}, err
		} else if ok {
			return striped, nil
		}
		result.Reason = NoCapacity
		return result, nil
	}
	result.Pool = best.Name
	result.Zone = best.Zone
	return result, nil
}

// chooseDynamicStripes picks a set of pools in the reachable zone, one child
// device per pool, when no single pool can hold the whole volume. Every child
// gets the same capacity, aligned up to stripe units, and the chosen set must
// cover the request. Selection is deterministic so a retry plans the same set.
func chooseDynamicStripes(usage map[string]ledger.PoolUsage, req Request) (Decision, bool, error) {
	width := req.StripeWidth
	if width <= 0 {
		width = ledger.StripeUnit
	}
	if width%ledger.StripeUnit != 0 || !ledger.ValidBytes(width) {
		return Decision{}, false, fmt.Errorf("%w: stripe width must be a positive multiple of %d", ledger.ErrInvalid, ledger.StripeUnit)
	}
	if req.Serial == 0 {
		return Decision{}, false, nil
	}
	candidates := make([]ledger.PoolUsage, 0, len(usage))
	for _, pool := range usage {
		if !zoneMatches(req, pool.Zone) || pool.Free < width {
			continue
		}
		candidates = append(candidates, pool)
	}
	// Prefer the fullest pools; break ties by zone then name for determinism.
	slices.SortFunc(candidates, func(a, b ledger.PoolUsage) int {
		if a.Free != b.Free {
			if a.Free > b.Free {
				return -1
			}
			return 1
		}
		if a.Zone != b.Zone {
			return strings.Compare(a.Zone, b.Zone)
		}
		return strings.Compare(a.Name, b.Name)
	})
	if len(candidates) < 2 {
		return Decision{}, false, nil
	}
	// Use the fewest pools that can cover the request, keeping the fullest
	// pools first so the choice is deterministic and compact.
	for n := 2; n <= len(candidates); n++ {
		chosen := candidates[:n]
		childBytes := (req.Bytes + int64(n) - 1) / int64(n)
		childBytes = (childBytes + width - 1) / width * width
		if !ledger.ValidBytes(childBytes) {
			continue
		}
		fits := true
		for _, pool := range chosen {
			if pool.Free < childBytes {
				fits = false
				break
			}
		}
		if !fits {
			continue
		}
		stripes := make([]ledger.Stripe, n)
		for i, pool := range chosen {
			stripes[i] = ledger.Stripe{
				Device: fmt.Sprintf("d-%d-%d", req.Serial, i+1),
				Pool:   pool.Name,
				Bytes:  childBytes,
			}
		}
		return Decision{
			Pool:           stripes[0].Pool,
			Zone:           chosen[0].Zone,
			Stripes:        stripes,
			StripeWidth:    width,
			DynamicStripes: true,
			PoolsExamined:  len(candidates),
		}, true, nil
	}
	return Decision{}, false, nil
}

// chooseStripes matches a claim that names its own child devices. The children
// may live in more than one pool as long as they share one reachable zone and
// storage class. Placement is fixed at selection time: the stripe set is
// already frozen in the claim specification.
func chooseStripes(volumes map[string]ledger.Volume, req Request) (Decision, error) {
	width := req.StripeWidth
	if width <= 0 {
		width = ledger.StripeUnit
	}
	if width > 0 && width%ledger.StripeUnit != 0 {
		return Decision{}, fmt.Errorf("%w: stripe width must be a multiple of %d", ledger.ErrInvalid, ledger.StripeUnit)
	}
	stripes := make([]ledger.Stripe, 0, len(req.Stripes))
	seen := make(map[string]bool, len(req.Stripes))
	zone := ""
	for _, name := range req.Stripes {
		if seen[name] {
			return Decision{}, fmt.Errorf("%w: duplicate stripe device %q", ledger.ErrInvalid, name)
		}
		seen[name] = true
		volume, ok := volumes[name]
		if !ok {
			return Decision{Reason: NoStripedMatch}, nil
		}
		if !subjectMatches(volume, req) {
			return Decision{Reason: NoStripedMatch}, nil
		}
		if zone != "" && volume.Zone != zone {
			return Decision{Reason: NoStripedMatch}, nil
		}
		zone = volume.Zone
		stripes = append(stripes, ledger.Stripe{Device: volume.ID, Pool: volume.Pool, Bytes: volume.Bytes})
	}
	if len(stripes) < 2 {
		return Decision{Reason: NoStripedMatch}, nil
	}
	geometry := ledger.StripeGeometry{Stripes: stripes, Width: width}
	if err := geometry.ValidateGeometry(); err != nil {
		return Decision{Reason: NoStripedMatch}, nil
	}
	if geometry.Bytes() < req.Bytes {
		return Decision{Reason: NoStripedMatch}, nil
	}
	return Decision{
		Pool:           stripes[0].Pool,
		Zone:           zone,
		Stripes:        stripes,
		StripeWidth:    width,
		StaticExamined: len(req.Stripes),
	}, nil
}

// subjectMatches is the static-volume test for a named stripe child. Each child
// holds only part of the logical volume, so it must not also satisfy the
// whole-claim capacity test that chooseStatic applies.
func subjectMatches(v ledger.Volume, req Request) bool {
	return v.Source == ledger.Static && v.Phase == ledger.Available && len(v.Stripes) == 0 &&
		v.Class == req.Class.Name && zoneMatches(req, v.Zone)
}

func chooseStatic(volumes map[string]ledger.Volume, req Request, reserved map[string]bool) Decision {
	var best ledger.Volume
	var examined int
	for _, volume := range volumes {
		examined++
		if !StaticMatches(volume, req) || reserved[volume.ID] {
			continue
		}
		if best.ID == "" || volume.Bytes < best.Bytes || (volume.Bytes == best.Bytes && volume.ID < best.ID) {
			best = volume
		}
	}
	return Decision{Volume: best.ID, Pool: best.Pool, Zone: best.Zone, StaticExamined: examined}
}

// reservedChildren names static devices that an accepted striped claim has
// already requested and that still exist. They belong to that claim even before
// the binding publishes and must not be offered to ordinary static placement.
func reservedChildren(state *ledger.State) map[string]bool {
	reserved := make(map[string]bool)
	for _, claim := range state.Claims {
		if len(claim.Stripes) == 0 || claim.Phase == ledger.Released {
			continue
		}
		for _, device := range claim.Stripes {
			if state.Volumes[device].ID != "" {
				reserved[device] = true
			}
		}
	}
	return reserved
}

func StaticMatches(v ledger.Volume, req Request) bool {
	return v.Source == ledger.Static && v.Phase == ledger.Available && len(v.Stripes) == 0 &&
		v.Class == req.Class.Name && v.Bytes >= req.Bytes && zoneMatches(req, v.Zone)
}

func zoneMatches(req Request, zone string) bool {
	return ledger.ClassAllows(req.Class, zone) && (req.Consumer.Name == "" || req.Consumer.Zone == zone)
}

func preferPool(candidate, current ledger.PoolUsage) bool {
	if candidate.Free != current.Free {
		return candidate.Free > current.Free
	}
	if candidate.Zone != current.Zone {
		return candidate.Zone < current.Zone
	}
	return candidate.Name < current.Name
}

func Capacity(state *ledger.State, zone string) ([]ledger.PoolUsage, error) {
	usage, err := state.PoolUsage()
	if err != nil {
		return nil, err
	}
	result := make([]ledger.PoolUsage, 0)
	for _, pool := range usage {
		if zone == "" || pool.Zone == zone {
			result = append(result, pool)
		}
	}
	slices.SortFunc(result, func(left, right ledger.PoolUsage) int {
		if byZone := strings.Compare(left.Zone, right.Zone); byZone != 0 {
			return byZone
		}
		return strings.Compare(left.Name, right.Name)
	})
	return result, nil
}
