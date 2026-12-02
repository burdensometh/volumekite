package claims

import (
	"fmt"
	"slices"

	"volumekite/ledger"
	"volumekite/placement"
)

// GroupSpec is the batch submission payload. Every member names an existing
// pending claim that uses the same dynamic storage class.
type GroupSpec struct {
	Name   string       `json:"name"`
	Claims []GroupClaim `json:"claims"`
}

type GroupClaim struct {
	Name string `json:"name"`
}

// GroupMemberStatus is one member's point-in-time state.
type GroupMemberStatus struct {
	Claim  string            `json:"claim"`
	Volume string            `json:"volume"`
	Bytes  int64             `json:"bytes"`
	State  ledger.GroupState `json:"state"`
}

// GroupStatus is the durable view of a provisioning group.
type GroupStatus struct {
	Name    string               `json:"name"`
	Class   string               `json:"class"`
	Pool    string               `json:"pool,omitempty"`
	Zone    string               `json:"zone,omitempty"`
	Total   int64                `json:"total"`
	Phase   ledger.GroupPhase    `json:"phase"`
	Members []GroupMemberStatus  `json:"members"`
	Receipt *ledger.GroupReceipt `json:"receipt,omitempty"`
}

type GroupResult struct {
	Group         GroupStatus `json:"group"`
	PoolsExamined int         `json:"poolsExamined,omitempty"`
}

// SubmitGroup reserves a batch of same-class dynamic claims against one zone.
// It is idempotent: resubmitting an identical group returns its current state.
func (c *Controller) SubmitGroup(spec GroupSpec) (GroupResult, error) {
	if err := ledger.ValidateName("group", spec.Name); err != nil {
		return GroupResult{}, err
	}
	if len(spec.Claims) == 0 {
		return GroupResult{}, fmt.Errorf("%w: group needs at least one claim", ledger.ErrInvalid)
	}
	c.gate.Lock()
	defer c.gate.Unlock()

	var existing ledger.GroupIntent
	if err := c.store.Inspect(func(s *ledger.State) error {
		existing = s.Groups[spec.Name]
		return nil
	}); err != nil {
		return GroupResult{}, err
	}
	if existing.Name != "" {
		if err := sameGroup(existing, spec); err != nil {
			return GroupResult{}, err
		}
		status, err := c.groupStatus(spec.Name)
		return GroupResult{Group: status}, err
	}

	names := make([]string, 0, len(spec.Claims))
	seen := map[string]bool{}
	var class string
	var total int64
	revisions := map[string]uint64{}
	specs := make([]ledger.ClaimSpec, 0, len(spec.Claims))
	err := c.store.Inspect(func(s *ledger.State) error {
		for _, entry := range spec.Claims {
			if !ledger.ValidName(entry.Name) || seen[entry.Name] {
				return fmt.Errorf("%w: group claim %q is missing or duplicated", ledger.ErrInvalid, entry.Name)
			}
			seen[entry.Name] = true
			claim := s.Claims[entry.Name]
			if claim.Name == "" {
				return missing("claim", entry.Name)
			}
			if claim.Phase != ledger.Pending || claim.Group != "" {
				return conflict("claim %q is not an ungrouped pending claim", entry.Name)
			}
			storageClass, ok := s.Classes[claim.Class]
			if !ok {
				return missing("class", claim.Class)
			}
			if !storageClass.Provision {
				return fmt.Errorf("%w: class %q does not allow dynamic provisioning", ledger.ErrInvalid, claim.Class)
			}
			if class == "" {
				class = claim.Class
			} else if claim.Class != class {
				return fmt.Errorf("%w: all group claims must use the same class", ledger.ErrInvalid)
			}
			names = append(names, claim.Name)
			specs = append(specs, claim.ClaimSpec)
			revisions[claim.Name] = claim.Revision
			total += claim.Bytes
		}
		return nil
	})
	if err != nil {
		return GroupResult{}, err
	}

	storageClass := ledger.StorageClass{}
	var zone string
	if err := c.store.Inspect(func(s *ledger.State) error {
		storageClass = s.Classes[class]
		consumerZone := ""
		for _, name := range names {
			claim := s.Claims[name]
			if claim.Consumer != "" {
				z := s.Nodes[claim.Consumer].Zone
				if consumerZone == "" {
					consumerZone = z
				} else if consumerZone != z {
					return conflict("group consumers must share one zone")
				}
			}
		}
		var err error
		zone, err = placement.GroupZone(storageClass, consumerZone)
		return err
	}); err != nil {
		return GroupResult{}, err
	}

	var decision placement.GroupDecision
	if err := c.store.Inspect(func(s *ledger.State) error {
		var err error
		decision, err = c.planner.ChooseGroup(s, placement.GroupRequest{
			Group: spec.Name, Class: storageClass, Total: total, Zone: zone,
		})
		return err
	}); err != nil {
		return GroupResult{}, err
	}
	if decision.Pool == "" {
		return GroupResult{}, fmt.Errorf("%w: no single zone pool can satisfy the group's %d bytes: %s", ledger.ErrExhausted, total, decision.Reason)
	}
	if err := c.provision.ReserveGroup(spec.Name, specs, total, decision, revisions); err != nil {
		return GroupResult{}, err
	}
	status, err := c.groupStatus(spec.Name)
	if err != nil {
		return GroupResult{}, err
	}
	return GroupResult{Group: status, PoolsExamined: decision.PoolsExamined}, nil
}

// FulfillGroup drives a reserved group to completion. Only devices without a
// published binding are created, so retries repeat no finished device action.
// Bindings outside the group are untouched.
func (c *Controller) FulfillGroup(name string) (GroupResult, error) {
	if err := ledger.ValidateName("group", name); err != nil {
		return GroupResult{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	if _, err := c.groupStatus(name); err != nil {
		return GroupResult{}, err
	}
	if _, err := c.provision.CompleteGroup(name); err != nil {
		return GroupResult{}, err
	}
	status, err := c.groupStatus(name)
	return GroupResult{Group: status}, err
}

// Group returns the durable status of one provisioning group.
func (c *Controller) Group(name string) (GroupStatus, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.groupStatus(name)
}

// Groups lists every provisioning group in name order.
func (c *Controller) Groups() ([]GroupStatus, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	var names []string
	if err := c.store.Inspect(func(s *ledger.State) error {
		names = append(names, mapKeys(s.Groups)...)
		slices.Sort(names)
		return nil
	}); err != nil {
		return nil, err
	}
	result := make([]GroupStatus, 0, len(names))
	for _, name := range names {
		status, err := c.groupStatus(name)
		if err != nil {
			return nil, err
		}
		result = append(result, status)
	}
	return result, nil
}

func mapKeys[V any](in map[string]V) []string {
	out := make([]string, 0, len(in))
	for key := range in {
		out = append(out, key)
	}
	return out
}

func (c *Controller) groupStatus(name string) (GroupStatus, error) {
	var status GroupStatus
	err := c.store.Inspect(func(s *ledger.State) error {
		group, ok := s.Groups[name]
		if !ok {
			return missing("group", name)
		}
		status = GroupStatus{
			Name: group.Name, Class: group.Class, Pool: group.Pool, Zone: group.Zone,
			Total: group.Total, Phase: group.Phase,
			Members: make([]GroupMemberStatus, 0, len(group.Members)),
		}
		if group.Receipt != nil {
			receipt := *group.Receipt
			status.Receipt = &receipt
		}
		for _, member := range group.Members {
			status.Members = append(status.Members, GroupMemberStatus{
				Claim: member.Claim, Volume: member.Volume, Bytes: member.Bytes, State: member.State,
			})
		}
		return nil
	})
	return status, err
}

func sameGroup(existing ledger.GroupIntent, spec GroupSpec) error {
	if len(existing.Members) != len(spec.Claims) {
		return conflict("group %q already exists with another membership", spec.Name)
	}
	for i, member := range existing.Members {
		if member.Claim != spec.Claims[i].Name {
			return conflict("group %q already exists with another membership", spec.Name)
		}
	}
	return nil
}
