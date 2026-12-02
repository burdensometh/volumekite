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
	NoMatchingVolume   Reason = "NoReclaimableVolume"
	NoCapacity         Reason = "InsufficientTopologyCapacity"
)

type Request struct {
	Claim    string
	Class    ledger.StorageClass
	Bytes    int64
	Consumer ledger.Node
	// Volume is set when the claim names a retained volume it wants to
	// re-claim. Ordinary placement leaves it empty and never considers
	// retained volumes.
	Volume string
}

type Decision struct {
	Volume         string
	Pool           string
	Zone           string
	Reason         Reason
	Explicit       bool
	StaticExamined int
	PoolsExamined  int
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
	if req.Volume != "" {
		return chooseExplicit(state.Volumes, req), nil
	}
	result := chooseStatic(state.Volumes, req)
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
		result.Reason = NoCapacity
		return result, nil
	}
	result.Pool = best.Name
	result.Zone = best.Zone
	return result, nil
}

func chooseExplicit(volumes map[string]ledger.Volume, req Request) Decision {
	if volume, ok := volumes[req.Volume]; ok {
		if ExplicitMatches(volume, req) {
			return Decision{
				Volume: volume.ID, Pool: volume.Pool, Zone: volume.Zone,
				Explicit: true, StaticExamined: 1,
			}
		}
	}
	return Decision{Reason: NoMatchingVolume, Explicit: true, StaticExamined: 1}
}

// ExplicitMatches reports whether a retained volume named by a claim satisfies
// the claim's class, capacity and topology. Only volumes whose Retain reclaim
// has completed qualify, so a volume already handed to another claim no longer
// matches and cannot be bound twice.
func ExplicitMatches(v ledger.Volume, req Request) bool {
	return v.ID == req.Volume && v.Reclaimable() &&
		v.Class == req.Class.Name && v.Bytes >= req.Bytes && zoneMatches(req, v.Zone)
}

func chooseStatic(volumes map[string]ledger.Volume, req Request) Decision {
	var best ledger.Volume
	var examined int
	for _, volume := range volumes {
		examined++
		if !StaticMatches(volume, req) {
			continue
		}
		if best.ID == "" || volume.Bytes < best.Bytes || (volume.Bytes == best.Bytes && volume.ID < best.ID) {
			best = volume
		}
	}
	return Decision{Volume: best.ID, Pool: best.Pool, Zone: best.Zone, StaticExamined: examined}
}

func StaticMatches(v ledger.Volume, req Request) bool {
	return v.Source == ledger.Static && v.Phase == ledger.Available &&
		v.Class == req.Class.Name && v.Bytes >= req.Bytes && zoneMatches(req, v.Zone)
}

// BindingMatches is the final precondition check when publishing a binding.
// An explicit claim binds the retained volume it named; any other claim uses
// ordinary static matching.
func BindingMatches(v ledger.Volume, req Request) bool {
	if req.Volume != "" {
		return ExplicitMatches(v, req)
	}
	return StaticMatches(v, req)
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
