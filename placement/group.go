package placement

import (
	"fmt"
	"slices"

	"volumekite/ledger"
)

// GroupRequest describes a batch of dynamic claims that must be reserved
// together against one pool in a single zone.
type GroupRequest struct {
	Group string
	Class ledger.StorageClass
	Total int64
	Zone  string
}

// GroupDecision names the pool that can satisfy the whole group's demand.
type GroupDecision struct {
	Pool          string
	Zone          string
	Reason        Reason
	PoolsExamined int
}

// ChooseGroup picks a single pool whose free bytes cover the combined group
// demand. All members share the decision's zone, so the group is never split
// across zones or partially admitted.
func (Planner) ChooseGroup(state *ledger.State, req GroupRequest) (GroupDecision, error) {
	if req.Group == "" || req.Class.Name == "" || !req.Class.Provision || !ledger.ValidBytes(req.Total) {
		return GroupDecision{}, fmt.Errorf("%w: invalid group placement request", ledger.ErrInvalid)
	}
	if req.Zone != "" && !ledger.ClassAllows(req.Class, req.Zone) {
		return GroupDecision{}, fmt.Errorf("%w: group zone %q is outside class topology", ledger.ErrConflict, req.Zone)
	}
	usage, err := state.PoolUsage()
	if err != nil {
		return GroupDecision{}, err
	}
	var best ledger.PoolUsage
	examined := 0
	for _, pool := range usage {
		examined++
		if req.Zone != "" && pool.Zone != req.Zone {
			continue
		}
		if !zoneMatches(Request{Class: req.Class}, pool.Zone) || pool.Free < req.Total {
			continue
		}
		if best.Name == "" || preferPool(pool, best) {
			best = pool
		}
	}
	if best.Name == "" {
		return GroupDecision{Reason: NoCapacity, PoolsExamined: examined}, nil
	}
	return GroupDecision{Pool: best.Name, Zone: best.Zone, PoolsExamined: examined}, nil
}

// GroupZone resolves the single zone a group must use. A consumer pins the
// zone; otherwise the class must name exactly one allowed zone.
func GroupZone(class ledger.StorageClass, consumerZone string) (string, error) {
	if consumerZone != "" {
		if !ledger.ClassAllows(class, consumerZone) {
			return "", fmt.Errorf("%w: consumer zone %q is outside class topology", ledger.ErrConflict, consumerZone)
		}
		return consumerZone, nil
	}
	zones := slices.Clone(class.Zones)
	if len(zones) == 1 {
		return zones[0], nil
	}
	return "", fmt.Errorf("%w: group needs one shared zone; set a consumer or a single class zone", ledger.ErrConflict)
}
