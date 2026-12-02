package claims

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"volumekite/attach"
	"volumekite/ledger"
)

func groupSpec(name string, claims ...string) GroupSpec {
	spec := GroupSpec{Name: name}
	for _, claim := range claims {
		spec.Claims = append(spec.Claims, GroupClaim{Name: claim})
	}
	return spec
}

func TestGroupProvisioningReservesTotalAndBindsEachDevice(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "g1", "keep", 4096)
	claim(t, c, "g2", "keep", 8192)
	claim(t, c, "g3", "keep", 2048)

	submitted := must(c.SubmitGroup(groupSpec("batch", "g1", "g2", "g3")))(t)
	if submitted.Group.Phase != ledger.GroupReserving || submitted.Group.Total != 14336 {
		t.Fatal(submitted.Group)
	}
	if submitted.PoolsExamined == 0 {
		t.Fatal("expected pool examination counts")
	}
	for _, member := range submitted.Group.Members {
		if member.State != ledger.GroupPending || member.Volume == "" {
			t.Fatal(member)
		}
		if current := must(c.Claim(member.Claim))(t); current.Phase != ledger.Reserved || current.Group != "batch" {
			t.Fatal(current)
		}
	}
	// The combined demand is reserved before any device is created.
	capacity := must(c.Topology("east"))(t).Capacity[0]
	if capacity.Reserved != 14336 || capacity.Free != capacity.Bytes-14336 {
		t.Fatal(capacity)
	}
	devices := must(c.local.Inventory())(t)
	if len(devices) != 0 {
		t.Fatal("no device should exist before fulfillment")
	}

	fulfilled := must(c.FulfillGroup("batch"))(t)
	if fulfilled.Group.Phase != ledger.GroupFulfilled || fulfilled.Group.Receipt == nil {
		t.Fatal(fulfilled.Group)
	}
	if len(fulfilled.Group.Receipt.Bindings) != 3 {
		t.Fatal(fulfilled.Group.Receipt)
	}
	devices = must(c.local.Inventory())(t)
	if len(devices) != 3 {
		t.Fatal(devices)
	}
	// Each member owns a distinct device and a binding that makes it attachable.
	for _, member := range fulfilled.Group.Members {
		if member.State != ledger.GroupBound {
			t.Fatal(member)
		}
		binding := must(c.Binding(member.Claim))(t)
		if binding.Volume != member.Volume || binding.Device != member.Volume || binding.Source != ledger.Dynamic {
			t.Fatal(binding, member)
		}
		volume := must(c.Volume(member.Volume))(t)
		if volume.Volume.Phase != ledger.Allocated || volume.Volume.Claim != member.Claim {
			t.Fatal(volume)
		}
		// Bound volumes are immediately attachable on a same-zone node.
		active := must(c.Attach(member.Volume, attach.ConnectSpec{Node: "a"}))(t)
		if active.Node != "a" || active.Epoch == 0 {
			t.Fatal(active)
		}
	}
	after := must(c.Topology("east"))(t).Capacity[0]
	if after.Reserved != 0 || after.Used != 14336 {
		t.Fatal(after)
	}
}

func TestGroupRetryRepeatsNoFinishedDevice(t *testing.T) {
	root := t.TempDir()
	trigger := errors.New("interrupt after first binding")
	var fired bool
	c := ready(t, root, func(point string) error {
		// Let the first member's binding become durable, then interrupt before
		// the second member's device creation is published.
		if point == "ledger.after.group.binding" && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	claim(t, c, "two", "keep", 2048)
	claim(t, c, "three", "keep", 4096)
	must(c.SubmitGroup(groupSpec("batch", "one", "two", "three")))(t)

	if _, err := c.FulfillGroup("batch"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	// The first member is fully bound and visible; the rest remain pending.
	onDisk := must(c.local.Inventory())(t)
	if len(onDisk) != 1 {
		t.Fatal(onDisk)
	}
	partial := must(c.Group("batch"))(t)
	bound, pending := 0, 0
	for _, member := range partial.Members {
		if member.State == ledger.GroupBound {
			bound++
		} else {
			pending++
		}
	}
	if bound != 1 || pending != 2 || partial.Phase != ledger.GroupReserving {
		t.Fatal(partial)
	}

	// Retrying with the same group id resumes only the unfinished members. The
	// already-bound member is skipped, so its device create never replays.
	fulfilled := must(c.FulfillGroup("batch"))(t)
	if fulfilled.Group.Phase != ledger.GroupFulfilled {
		t.Fatal(fulfilled.Group)
	}
	onDisk = must(c.local.Inventory())(t)
	if len(onDisk) != 3 {
		t.Fatal(onDisk)
	}
	// Exactly three distinct create receipts exist even though fulfillment ran
	// twice: no finished device action was repeated.
	receipts := map[string]bool{}
	for _, device := range onDisk {
		receipts["create-"+device.Layout.ID] = true
	}
	if len(receipts) != 3 {
		t.Fatal(receipts)
	}
	for _, name := range []string{"one", "two", "three"} {
		if must(c.Binding(name))(t).Claim != name {
			t.Fatal("missing binding for", name)
		}
	}
}

func TestGroupRecoveryAcrossRestart(t *testing.T) {
	root := t.TempDir()
	stop := errors.New("stop during second create")
	var fired bool
	c := ready(t, root, func(point string) error {
		if point == "driver.before.create" && !fired {
			fired = true
			return stop
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	claim(t, c, "two", "keep", 2048)
	must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)
	if _, err := c.FulfillGroup("batch"); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := ready(t, root, nil)
	// The durable group survives and startup recovery completes the rest.
	cycle := must(reopened.Recover())(t)
	if cycle.Failures != 0 {
		t.Fatal(cycle)
	}
	group := must(reopened.Group("batch"))(t)
	if group.Phase != ledger.GroupFulfilled {
		t.Fatal(group)
	}
	for _, name := range []string{"one", "two"} {
		binding := must(reopened.Binding(name))(t)
		if _, err := os.Stat(filepath.Join(root, "devices", binding.Device, "data.bin")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGroupRejectsWhenNoSinglePoolHoldsTotal(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	// The east pool has 32768 bytes; two claims totaling more than that cannot
	// be admitted together even though each fits individually.
	claim(t, c, "big-a", "keep", 20000)
	claim(t, c, "big-b", "keep", 20000)
	if _, err := c.SubmitGroup(groupSpec("batch", "big-a", "big-b")); !errors.Is(err, ledger.ErrExhausted) {
		t.Fatal(err)
	}
	// Nothing was reserved and both claims remain individually pending.
	for _, name := range []string{"big-a", "big-b"} {
		current := must(c.Claim(name))(t)
		if current.Phase != ledger.Pending || current.Group != "" {
			t.Fatal(current)
		}
	}
	if groups := must(c.Groups())(t); len(groups) != 0 {
		t.Fatal(groups)
	}
}

func TestGroupValidationRules(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "same-1", "keep", 1024)
	claim(t, c, "same-2", "keep", 1024)
	claim(t, c, "other", "scratch", 1024)

	// Mixed storage classes are rejected.
	if _, err := c.SubmitGroup(groupSpec("mixed", "same-1", "other")); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}
	// Duplicate member, unknown claim, and empty batch are all rejected.
	if _, err := c.SubmitGroup(groupSpec("dup", "same-1", "same-1")); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := c.SubmitGroup(groupSpec("ghost", "missing")); !errors.Is(err, ledger.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := c.SubmitGroup(groupSpec("empty")); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestGroupIdempotentResubmissionAndMembershipConflicts(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	claim(t, c, "two", "keep", 1024)
	claim(t, c, "three", "keep", 1024)
	first := must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)
	again := must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)
	if again.Group.Name != first.Group.Name || again.Group.Total != first.Group.Total {
		t.Fatal(again, first)
	}
	// A different membership under the same id conflicts.
	if _, err := c.SubmitGroup(groupSpec("batch", "one", "three")); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	// A grouped claim cannot join a second group.
	if _, err := c.SubmitGroup(groupSpec("other", "one", "three")); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	// The single-claim queue never treats grouped members as standalone work:
	// Tick advances them only through their group recovery path.
	cycle := must(c.Tick())(t)
	if cycle.Failures != 0 {
		t.Fatal(cycle)
	}
	for _, op := range cycle.Operations {
		if op.Kind == "claim" && (op.Resource == "one" || op.Resource == "two") {
			t.Fatalf("grouped member handled as a standalone claim: %+v", op)
		}
	}
	for _, name := range []string{"one", "two"} {
		if must(c.Claim(name))(t).Phase != ledger.Bound {
			t.Fatal("grouped member should have completed through its group")
		}
	}
}

func TestGroupFulfillmentDoesNotTouchOutsideBindings(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	// A standalone claim provisions first and gets an active attachment.
	claim(t, c, "solo", "keep", 4096)
	solo := must(c.Reconcile("solo"))(t).Claim
	soloAttachment := must(c.Attach(solo.Volume, attach.ConnectSpec{Node: "a"}))(t)
	soloBytes := []byte("outside the group stays usable")
	if err := c.Write(solo.Volume, session(soloAttachment), 0, soloBytes); err != nil {
		t.Fatal(err)
	}

	claim(t, c, "g1", "keep", 1024)
	claim(t, c, "g2", "keep", 1024)
	must(c.SubmitGroup(groupSpec("batch", "g1", "g2")))(t)
	must(c.FulfillGroup("batch"))(t)

	// The pre-existing binding, attachment and data remain fully usable.
	got := must(c.Read(solo.Volume, session(soloAttachment), 0, len(soloBytes)))(t)
	if string(got) != string(soloBytes) {
		t.Fatal(got)
	}
	still := must(c.Volume(solo.Volume))(t)
	if still.Active == nil || still.Active.Epoch != soloAttachment.Epoch {
		t.Fatal(still)
	}
	// Releasing a group member does not disturb the outside volume either. The
	// "keep" class uses Retain, so the device stays but its attachment fences.
	release := must(c.Release("g1"))(t)
	if release.Deleted || release.Policy != ledger.Retain {
		t.Fatal(release)
	}
	group := must(c.Group("batch"))(t)
	if len(group.Members) != 1 || group.Members[0].Claim != "g2" {
		t.Fatal(group)
	}
	if _, err := c.Read(solo.Volume, session(soloAttachment), 0, len(soloBytes)); err != nil {
		t.Fatal(err)
	}
}

func TestGroupZoneSelectionRequiresOneSharedZone(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	// "fast" pins to east; consumer nodes in different zones cannot group.
	claim(t, c, "east-claim", "fast", 1024)
	claim(t, c, "west-claim", "fast", 1024)
	must(c.SelectConsumer("east-claim", "a"))(t)
	if _, err := c.SelectConsumer("west-claim", "c"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal("fast class does not allow west consumers")
	}
	// Same-zone consumers group successfully against that zone.
	claim(t, c, "east-2", "fast", 1024)
	must(c.SelectConsumer("east-2", "b"))(t)
	result := must(c.SubmitGroup(groupSpec("zoned", "east-claim", "east-2")))(t)
	if result.Group.Zone != "east" {
		t.Fatal(result.Group)
	}
	must(c.FulfillGroup("zoned"))(t)
	for _, name := range []string{"east-claim", "east-2"} {
		binding := must(c.Binding(name))(t)
		if binding.Zone != "east" {
			t.Fatal(binding)
		}
	}
}

func TestConcurrentGroupSubmissionDoesNotOvercommit(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	// The east pool holds 32768 bytes. Each group wants 20000, so only one can
	// be admitted even when both submissions race.
	for _, names := range [][]string{{"a1", "a2"}, {"b1", "b2"}} {
		for _, name := range names {
			claim(t, c, name, "keep", 10000)
		}
	}
	var group sync.WaitGroup
	results := make(chan error, 2)
	for _, batch := range []GroupSpec{
		groupSpec("ga", "a1", "a2"),
		groupSpec("gb", "b1", "b2"),
	} {
		spec := batch
		group.Add(1)
		go func() {
			defer group.Done()
			_, err := c.SubmitGroup(spec)
			results <- err
		}()
	}
	group.Wait()
	close(results)
	admitted, rejected := 0, 0
	for err := range results {
		switch {
		case err == nil:
			admitted++
		case errors.Is(err, ledger.ErrExhausted):
			rejected++
		default:
			t.Fatal(err)
		}
	}
	if admitted != 1 || rejected != 1 {
		t.Fatalf("admitted=%d rejected=%d", admitted, rejected)
	}
	capacity := must(c.Topology("east"))(t).Capacity[0]
	if capacity.Reserved != 20000 || capacity.Free != capacity.Bytes-20000 {
		t.Fatal(capacity)
	}
}

func TestGroupLedgerRoundTrip(t *testing.T) {
	root := t.TempDir()
	c := ready(t, root, nil)
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	claim(t, c, "two", "keep", 2048)
	must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)
	must(c.FulfillGroup("batch"))(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// The on-disk v1 ledger must decode and validate with the group present.
	state := must(ledger.ReadV1(filepath.Join(root, ledger.Filename)))(t)
	group := state.Groups["batch"]
	if group.Phase != ledger.GroupFulfilled || group.Receipt == nil || len(group.Members) != 2 {
		t.Fatal(group)
	}
	reopened := ready(t, root, nil)
	status := must(reopened.Group("batch"))(t)
	if status.Phase != ledger.GroupFulfilled || len(status.Members) != 2 {
		t.Fatal(status)
	}
}

func TestGroupedClaimsRejectSingleClaimMutation(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	claim(t, c, "two", "keep", 1024)
	must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)

	// A reserving member cannot pick a consumer through the single-claim path.
	if _, err := c.SelectConsumer("one", "a"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	// Releasing a member of an in-progress group is refused until fulfillment.
	if _, err := c.Release("one"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	// The single-claim reconcile routes the grouped member through its group.
	outcome := must(c.Reconcile("one"))(t)
	if outcome.Claim.Phase != ledger.Bound || outcome.Claim.Group != "batch" {
		t.Fatal(outcome.Claim)
	}
	two := must(c.Claim("two"))(t)
	if two.Phase != ledger.Bound {
		t.Fatal("reconciling one member should complete the whole group")
	}
	// After fulfillment the plan view reports an observe action, and release
	// of an individual member is allowed.
	plan := must(c.Plan("two"))(t)
	if plan.Action != "Observe" || plan.Volume != two.Volume {
		t.Fatal(plan)
	}
	if _, err := c.Release("two"); err != nil {
		t.Fatal(err)
	}
}

func TestGroupPlanShowsResumeActionWhileReserving(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "one", "keep", 1024)
	must(c.SubmitGroup(groupSpec("batch", "one")))(t)
	plan := must(c.Plan("one"))(t)
	if plan.Action != "ResumeGroupProvision" || plan.Pool != "east" || plan.Zone != "east" {
		t.Fatal(plan)
	}
}

func TestReleasedGroupMemberRetainedInReceipt(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "one", "scratch", 1024)
	claim(t, c, "two", "scratch", 1024)
	must(c.SubmitGroup(groupSpec("batch", "one", "two")))(t)
	must(c.FulfillGroup("batch"))(t)
	// "scratch" uses Delete, so releasing removes the device and the member.
	receipt := must(c.Release("one"))(t)
	if !receipt.Deleted {
		t.Fatal(receipt)
	}
	group := must(c.Group("batch"))(t)
	if len(group.Members) != 1 || group.Members[0].Claim != "two" {
		t.Fatal(group.Members)
	}
	// The group receipt still covers both original bindings.
	if group.Receipt == nil || len(group.Receipt.Bindings) != 2 {
		t.Fatal(group.Receipt)
	}
	// The remaining member and the ledger stay consistent and usable.
	if must(c.Claim("two"))(t).Phase != ledger.Bound {
		t.Fatal("surviving member should stay bound")
	}
	cycle := must(c.Recover())(t)
	if cycle.Failures != 0 {
		t.Fatal(cycle)
	}
}
