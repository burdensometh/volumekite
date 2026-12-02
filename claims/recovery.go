package claims

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"volumekite/ledger"
	"volumekite/placement"
)

type OperationResult struct {
	Kind     string            `json:"kind"`
	Resource string            `json:"resource"`
	Phase    ledger.ClaimPhase `json:"phase,omitempty"`
	Error    string            `json:"error,omitempty"`
}

type Cycle struct {
	Operations []OperationResult `json:"operations"`
	Failures   int               `json:"failures"`
}

func (r *Cycle) record(kind, key string, phase ledger.ClaimPhase, err error) {
	result := OperationResult{Kind: kind, Resource: key, Phase: phase}
	if err != nil {
		result.Error = err.Error()
		r.Failures++
	}
	r.Operations = append(r.Operations, result)
}

func (c *Controller) Recover() (Cycle, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.recover()
}

func (c *Controller) recover() (Cycle, error) {
	result := Cycle{Operations: []OperationResult{}}
	snapshot, err := c.store.Snapshot()
	if err != nil {
		return result, err
	}
	for _, id := range slices.Sorted(maps.Keys(snapshot.StaticIntents)) {
		_, err := c.provision.CompleteStatic(id)
		result.record("static", id, "", err)
	}
	reservations := slices.SortedFunc(maps.Keys(snapshot.Reservations), func(a, b string) int {
		return cmp.Compare(snapshot.Claims[a].Serial, snapshot.Claims[b].Serial)
	})
	for _, name := range reservations {
		err := c.provision.Complete(name)
		result.record("reservation", name, "", err)
	}
	for _, id := range slices.Sorted(maps.Keys(snapshot.AttachIntents)) {
		_, err := c.attach.Complete(id)
		result.record("attachment", id, "", err)
	}
	// Recheck every committed attachment against its physical device. A
	// missing device opens a recoverable outage for that volume only; other
	// volumes keep recovering and serving traffic. The same loop rechecks
	// already-open outages and clears them once the device returns. Read the
	// current ledger so attachments just published by the intent loop and
	// outages recorded on an earlier start are both included.
	var activeIDs []string
	if err := c.store.Inspect(func(s *ledger.State) error {
		activeIDs = slices.Sorted(maps.Keys(s.Attachments))
		return nil
	}); err != nil {
		return result, err
	}
	for _, id := range activeIDs {
		frozen, err := c.attach.ReconcileActive(id)
		if err != nil {
			result.record("device", id, "", err)
			continue
		}
		if frozen {
			result.record("outage", id, "", nil)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(snapshot.Reclaims)) {
		_, err := c.provision.CompleteRelease(name)
		result.record("reclaim", name, "", err)
	}
	return result, nil
}

func (c *Controller) Tick() (Cycle, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	report, err := c.recover()
	if err != nil {
		return report, err
	}
	var queued []queuedClaim
	if err := c.store.Inspect(func(s *ledger.State) error {
		for _, item := range pendingInOrder(s) {
			queued = append(queued, queuedClaim{
				item: item, wait: s.Classes[item.Class].Mode == ledger.WaitForConsumer && item.Consumer == "",
			})
		}
		return nil
	}); err != nil {
		return report, err
	}
	for _, entry := range queued {
		if entry.wait {
			err := c.recordWait(entry.item, placement.WaitingForConsumer)
			report.record("claim", entry.item.Name, ledger.Pending, err)
			continue
		}
		outcome, err := c.reconcile(entry.item.Name)
		report.record("claim", entry.item.Name, outcome.Claim.Phase, err)
	}
	return report, nil
}

type queuedClaim struct {
	item ledger.Claim
	wait bool
}

func (r Cycle) Error() error {
	if r.Failures == 0 {
		return nil
	}
	return fmt.Errorf("%d of %d controller operations failed", r.Failures, len(r.Operations))
}
