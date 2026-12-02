package claims

import (
	"volumekite/ledger"
	"volumekite/placement"
)

type PlanResult struct {
	LedgerRevision uint64            `json:"ledgerRevision"`
	ClaimRevision  uint64            `json:"claimRevision"`
	Claim          string            `json:"claim"`
	ClaimPhase     ledger.ClaimPhase `json:"claimPhase"`
	Class          string            `json:"class"`
	Consumer       string            `json:"consumer,omitempty"`
	Zone           string            `json:"zone,omitempty"`
	Pool           string            `json:"pool,omitempty"`
	Volume         string            `json:"volume,omitempty"`
	Action         string            `json:"action"`
	Reason         placement.Reason  `json:"reason,omitempty"`
	RequestedBytes int64             `json:"requestedBytes"`
	VolumeBytes    int64             `json:"volumeBytes,omitempty"`
	StaticExamined int               `json:"staticExamined"`
	PoolsExamined  int               `json:"poolsExamined"`
}

func (c *Controller) Plan(name string) (PlanResult, error) {
	var result PlanResult
	err := c.store.Inspect(func(s *ledger.State) error {
		pending := s.Claims[name]
		if pending.Name == "" {
			return missing("claim", name)
		}
		result = PlanResult{
			LedgerRevision: s.Revision,
			ClaimRevision:  pending.Revision,
			Claim:          pending.Name,
			ClaimPhase:     pending.Phase,
			Class:          pending.Class,
			Consumer:       pending.Consumer,
			RequestedBytes: pending.Bytes,
		}
		switch pending.Phase {
		case ledger.Pending:
			return c.planPending(s, pending, &result)
		case ledger.Reserved:
			if pending.Group != "" {
				_, member, ok := s.GroupMember(pending.Name)
				if !ok {
					return missing("group membership", pending.Name)
				}
				r := member.Reservation
				result.Action, result.Volume = "ResumeGroupProvision", r.Volume
				result.Pool, result.Zone, result.VolumeBytes = r.Pool, r.Zone, r.Bytes
				return nil
			}
			r := s.Reservations[name]
			result.Action, result.Volume = "ResumeProvision", r.Volume
			result.Pool, result.Zone, result.VolumeBytes = r.Pool, r.Zone, r.Bytes
		default:
			v := s.Volumes[pending.Volume]
			result.Action, result.Volume = "Observe", v.ID
			result.Pool, result.Zone, result.VolumeBytes = v.Pool, v.Zone, v.Bytes
		}
		return nil
	})
	return result, err
}

func (c *Controller) planPending(s *ledger.State, pending ledger.Claim, result *PlanResult) error {
	request := placement.Request{
		Claim:    pending.Name,
		Class:    s.Classes[pending.Class],
		Bytes:    pending.Bytes,
		Consumer: s.Nodes[pending.Consumer],
	}
	decision, err := c.planner.Choose(s, request)
	if err != nil {
		return err
	}
	result.Zone, result.Pool, result.Volume = decision.Zone, decision.Pool, decision.Volume
	result.StaticExamined, result.PoolsExamined = decision.StaticExamined, decision.PoolsExamined
	switch {
	case decision.Volume != "":
		result.Action = "BindStatic"
		result.VolumeBytes = s.Volumes[decision.Volume].Bytes
	case decision.Pool != "":
		result.Action = "Provision"
		result.VolumeBytes = pending.Bytes
	default:
		result.Action = "Wait"
		result.Reason = decision.Reason
	}
	return nil
}
