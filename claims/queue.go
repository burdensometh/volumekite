package claims

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"volumekite/ledger"
	"volumekite/placement"
)

func (c *Controller) Submit(spec ledger.ClaimSpec) (ledger.Claim, error) {
	if err := ledger.ValidateName("claim", spec.Name); err != nil {
		return ledger.Claim{}, err
	}
	if err := ledger.ValidateName("class", spec.Class); err != nil {
		return ledger.Claim{}, err
	}
	if !ledger.ValidBytes(spec.Bytes) {
		return ledger.Claim{}, fmt.Errorf("%w: claim bytes outside supported range", ledger.ErrInvalid)
	}
	if spec.VolumeName != "" {
		normalized, err := ledger.NormalizeVolumeName(spec.VolumeName)
		if err != nil {
			return ledger.Claim{}, err
		}
		spec.VolumeName = normalized
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	var existing ledger.Claim
	if err := c.store.Inspect(func(s *ledger.State) error {
		existing = s.Claims[spec.Name]
		if _, ok := s.Classes[spec.Class]; !ok {
			return missing("class", spec.Class)
		}
		if spec.VolumeName != "" {
			volume, ok := s.Volumes[spec.VolumeName]
			if !ok {
				return missing("volume", spec.VolumeName)
			}
			if volume.Class != spec.Class || volume.Bytes < spec.Bytes ||
				!ledger.ClassAllows(s.Classes[spec.Class], volume.Zone) {
				return conflict("named volume %q does not satisfy class %q and requested bytes", spec.VolumeName, spec.Class)
			}
		}
		return nil
	}); err != nil {
		return ledger.Claim{}, err
	}
	if existing.Name != "" {
		if existing.ClaimSpec != spec {
			return ledger.Claim{}, conflict("claim %q already exists with another specification", spec.Name)
		}
		return existing, nil
	}
	var result ledger.Claim
	err := c.store.Update("claim.submit", spec.Name, func(s *ledger.State) error {
		if s.Sequence == math.MaxUint64 {
			return fmt.Errorf("%w: claim sequence exhausted", ledger.ErrExhausted)
		}
		s.Sequence++
		result = ledger.Claim{
			ClaimSpec: spec, Serial: s.Sequence, Revision: s.Revision, Phase: ledger.Pending,
		}
		s.Claims[spec.Name] = result
		return nil
	})
	return result, err
}

func (c *Controller) SelectConsumer(name, node string) (ledger.Claim, error) {
	if err := ledger.ValidateName("node", node); err != nil {
		return ledger.Claim{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	existing, err := c.Claim(name)
	if err != nil {
		return ledger.Claim{}, err
	}
	if existing.Phase == ledger.Released || existing.Phase == ledger.Releasing {
		return ledger.Claim{}, conflict("claim %q is being released or already released", name)
	}
	if existing.Consumer == node {
		return existing, nil
	}
	if existing.Consumer != "" {
		return ledger.Claim{}, conflict("claim %q already selected consumer %q", name, existing.Consumer)
	}
	var result ledger.Claim
	err = c.store.Update("claim.consumer", name, func(s *ledger.State) error {
		selected, ok := s.Nodes[node]
		if !ok {
			return missing("node", node)
		}
		if !ledger.ClassAllows(s.Classes[existing.Class], selected.Zone) {
			return conflict("consumer %q outside class topology", node)
		}
		if existing.Phase == ledger.Reserved && s.Reservations[name].Zone != selected.Zone {
			return conflict("claim already reserved in another zone")
		}
		if existing.Phase == ledger.Bound && s.Volumes[existing.Volume].Zone != selected.Zone {
			return conflict("claim already bound in another zone")
		}
		if existing.Phase == ledger.Pending && existing.VolumeName != "" {
			v := s.Volumes[existing.VolumeName]
			if v.ID == "" || !ledger.ClassAllows(s.Classes[existing.Class], v.Zone) ||
				v.Bytes < existing.Bytes || !v.Reclaimable() && v.Claim != existing.Name {
				return conflict("named volume %q cannot be reclaimed by this claim", existing.VolumeName)
			}
			if v.Zone != selected.Zone {
				return conflict("named volume %q is in another zone", existing.VolumeName)
			}
		}
		result = existing
		result.Consumer = node
		result.Revision = s.Revision
		result.Reason = ""
		s.Claims[name] = result
		if existing.Phase == ledger.Reserved {
			r := s.Reservations[name]
			r.ClaimRevision = s.Revision
			s.Reservations[name] = r
		}
		return nil
	})
	return result, err
}

func (c *Controller) Reconcile(name string) (ReconcileResult, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.reconcile(name)
}

type ReconcileResult struct {
	Claim          ledger.Claim `json:"claim"`
	StaticExamined int          `json:"staticExamined"`
	PoolsExamined  int          `json:"poolsExamined"`
}

func (c *Controller) reconcile(name string) (ReconcileResult, error) {
	var current ledger.Claim
	var request placement.Request
	var decision placement.Decision
	err := c.store.Inspect(func(s *ledger.State) error {
		current = s.Claims[name]
		if current.Name == "" {
			return missing("claim", name)
		}
		if current.Phase != ledger.Pending {
			return nil
		}
		request = placement.Request{
			Claim:    current.Name,
			Class:    s.Classes[current.Class],
			Bytes:    current.Bytes,
			Consumer: s.Nodes[current.Consumer],
			Volume:   current.VolumeName,
		}
		var err error
		decision, err = c.planner.Choose(s, request)
		return err
	})
	if err != nil {
		return ReconcileResult{}, err
	}
	switch current.Phase {
	case ledger.Pending:
		err = c.fulfill(current, request, decision)
	case ledger.Reserved:
		err = c.provision.Complete(name)
	}
	if err != nil {
		return ReconcileResult{}, err
	}
	claim, err := c.Claim(name)
	return ReconcileResult{Claim: claim, StaticExamined: decision.StaticExamined, PoolsExamined: decision.PoolsExamined}, err
}

func (c *Controller) fulfill(current ledger.Claim, request placement.Request, decision placement.Decision) error {
	switch {
	case decision.Volume != "":
		return c.provision.BindStatic(current.Name, request, decision, current.Revision)
	case decision.Pool != "":
		if err := c.provision.Reserve(current.Name, request, decision, current.Revision); err != nil {
			return err
		}
		return c.provision.Complete(current.Name)
	case current.Reason != string(decision.Reason):
		return c.recordWait(current, decision.Reason)
	default:
		return nil
	}
}

func (c *Controller) recordWait(current ledger.Claim, reason placement.Reason) error {
	if current.Reason == string(reason) {
		return nil
	}
	return c.store.Update("claim.wait", current.Name, func(s *ledger.State) error {
		if fresh := s.Claims[current.Name]; fresh.Revision != current.Revision || fresh.Phase != ledger.Pending {
			return conflict("claim %q changed while recording placement outcome", current.Name)
		}
		current.Reason = string(reason)
		current.Revision = s.Revision
		s.Claims[current.Name] = current
		return nil
	})
}

func pendingInOrder(s *ledger.State) []ledger.Claim {
	queued := make([]ledger.Claim, 0)
	for _, claim := range s.Claims {
		if claim.Phase == ledger.Pending {
			queued = append(queued, claim)
		}
	}
	slices.SortFunc(queued, func(left, right ledger.Claim) int {
		return cmp.Compare(left.Serial, right.Serial)
	})
	return queued
}
