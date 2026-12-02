package claims

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
)

func registerStripes(t testing.TB, c *Controller, class, pool string, size int64, names ...string) {
	t.Helper()
	for _, name := range names {
		must(c.RegisterStatic(ledger.StaticSpec{Name: name, Class: class, Pool: pool, Bytes: size}))(t)
	}
}

func TestStripedVolumeReadsAsOneDevice(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "a", "b")

	must(c.Submit(ledger.ClaimSpec{
		Name: "wide", Class: "fast", Bytes: 12000,
		Stripes: []string{"s-a", "s-b"}, StripeWidth: 4096,
	}))(t)
	must(c.SelectConsumer("wide", "a"))(t)
	bound := must(c.Reconcile("wide"))(t).Claim
	if bound.Phase != ledger.Bound {
		t.Fatalf("claim did not bind: %+v", bound)
	}
	binding := must(c.Binding("wide"))(t)
	if len(binding.Stripes) != 2 || binding.StripeWidth != 4096 || binding.Bytes != 16384 {
		t.Fatalf("binding %+v", binding)
	}
	if binding.Stripes[0].Device != "s-a" || binding.Stripes[1].Device != "s-b" {
		t.Fatalf("stripe order changed: %+v", binding.Stripes)
	}

	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))

	// 4096-byte units round-robin: unit 0 and 2 land on s-a, unit 1 on s-b.
	payload := make([]byte, 0x26)
	for i := range payload {
		payload[i] = byte(i)
	}
	if err := c.Write(binding.Volume, active, 4096, payload); err != nil {
		t.Fatal(err)
	}
	got := must(c.Read(binding.Volume, active, 4096, len(payload)))(t)
	if !bytes.Equal(got, payload) {
		t.Fatalf("round trip mismatch: %x", got)
	}
	// Logical 4096..4133 lies wholly in unit 1, which maps to s-b at offset 0.
	rawB := must(os.ReadFile(filepath.Join(path, "devices", "s-b", "data.bin")))(t)
	if !bytes.Equal(rawB[:len(payload)], payload) {
		t.Fatalf("stripe s-b bytes mismatch: %d-byte device", len(rawB))
	}
	// Redirected access: the second unit never touches s-a.
	rawA := must(os.ReadFile(filepath.Join(path, "devices", "s-a", "data.bin")))(t)
	if bytes.Equal(rawA[4096:4096+len(payload)], payload) {
		t.Fatal("payload landed on the wrong stripe")
	}

	// A cross-unit write that spans both stripes must reassemble identically.
	cross := make([]byte, 6000)
	for i := range cross {
		cross[i] = byte(0xA0 + i%32)
	}
	if err := c.Write(binding.Volume, active, 5000, cross); err != nil {
		t.Fatal(err)
	}
	if got := must(c.Read(binding.Volume, active, 5000, len(cross)))(t); !bytes.Equal(got, cross) {
		t.Fatal("cross-stripe reassembly mismatch")
	}

	// Closing and reopening the same state keeps the frozen layout.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if got := must(reopened.Read(binding.Volume, active, 5000, len(cross)))(t); !bytes.Equal(got, cross) {
		t.Fatal("layout not restored after reopen")
	}
	if receipt := must(reopened.Release("wide"))(t); !receipt.Detached || !receipt.Deleted {
		t.Fatalf("release %+v", receipt)
	}
	for _, child := range []string{"s-a", "s-b"} {
		if _, err := os.Stat(filepath.Join(path, "devices", child)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("child survived delete", child, err)
		}
	}
}

func TestStripedVolumeWithMissingChildFailsLoudly(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "keep", "east", 8192, "x", "y")
	must(c.Submit(ledger.ClaimSpec{
		Name: "gap", Class: "keep", Bytes: 8192,
		Stripes: []string{"s-x", "s-y"}, StripeWidth: 4096,
	}))(t)
	bound := must(c.Reconcile("gap"))(t).Claim
	if bound.Phase != ledger.Bound {
		t.Fatal(bound)
	}
	binding := must(c.Binding("gap"))(t)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(path, "devices", "s-y")); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	// A missing child must surface as an error, never as zero bytes.
	if _, err := reopened.Read(binding.Volume, active, 4096, 128); err == nil {
		t.Fatal("missing child read succeeded")
	}
	if err := reopened.Write(binding.Volume, active, 0, []byte("write")); err == nil {
		t.Fatal("missing child write succeeded")
	}
}

func TestStripedBindingRejectsChangedChild(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "p", "q")
	must(c.Submit(ledger.ClaimSpec{
		Name: "parts", Class: "fast", Bytes: 10000,
		Stripes: []string{"s-p", "s-q"}, StripeWidth: 4096,
	}))(t)
	must(c.SelectConsumer("parts", "a"))(t)
	// Remove one child device behind the ledger before binding.
	if err := os.RemoveAll(filepath.Join(path, "devices", "s-q")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Reconcile("parts"); err == nil {
		t.Fatal("binding succeeded over a missing child")
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if claim := raw.Claims["parts"]; claim.Phase != ledger.Pending {
		t.Fatalf("half volume published: %+v", claim)
	}
	if len(raw.Bindings) != 0 || len(raw.Volumes) != 2 {
		t.Fatalf("unexpected state after failed bind: %d bindings %d volumes", len(raw.Bindings), len(raw.Volumes))
	}
}

func TestStripedRequestValidation(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	bad := []ledger.ClaimSpec{
		{Name: "one", Class: "fast", Bytes: 100, Stripes: []string{"s-a"}, StripeWidth: 4096},
		{Name: "dup", Class: "fast", Bytes: 100, Stripes: []string{"s-a", "s-a"}, StripeWidth: 4096},
		{Name: "width", Class: "fast", Bytes: 100, Stripes: []string{"s-a", "s-b"}, StripeWidth: 100},
		{Name: "unaligned", Class: "fast", Bytes: 100, StripeWidth: 100},
	}
	for _, spec := range bad {
		if _, err := c.Submit(spec); !errors.Is(err, ledger.ErrInvalid) {
			t.Fatalf("%s: %v", spec.Name, err)
		}
	}
	// A width alone is a valid dynamic-stripe hint.
	hint := ledger.ClaimSpec{Name: "hint", Class: "fast", Bytes: 100, StripeWidth: 8192}
	if _, err := c.Submit(hint); err != nil {
		t.Fatalf("width hint rejected: %v", err)
	}
}

func TestStripedCapacityChargedPerChildOnce(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "u", "v")
	must(c.Submit(ledger.ClaimSpec{Name: "pair", Class: "fast", Bytes: 8192, Stripes: []string{"s-u", "s-v"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("pair", "a"))(t)
	must(c.Reconcile("pair"))(t)
	capacity := must(c.Topology("east"))(t).Capacity[0]
	// Two 8192-byte children hold 16384 bytes, charged once each.
	if capacity.Used != 16384 {
		t.Fatalf("capacity double-charged: %+v", capacity)
	}
	// A later claim can no longer use the consumed static children.
	must(c.Submit(ledger.ClaimSpec{Name: "late", Class: "fast", Bytes: 4096}))(t)
	must(c.SelectConsumer("late", "a"))(t)
	plan := must(c.Plan("late"))(t)
	if plan.Action == "BindStatic" && plan.Volume == "s-u" {
		t.Fatal("consumed child was offered for reuse")
	}
	must(c.Reconcile("late"))(t)
	binding := must(c.Binding("late"))(t)
	if binding.Source != ledger.Dynamic {
		t.Fatalf("expected dynamic fallback: %+v", binding)
	}
}

func TestStripedReleaseKeepsChildrenHeldWhenRetained(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "keep", "east", 8192, "r", "s")
	must(c.Submit(ledger.ClaimSpec{Name: "held", Class: "keep", Bytes: 8192, Stripes: []string{"s-r", "s-s"}, StripeWidth: 4096}))(t)
	must(c.Reconcile("held"))(t)
	receipt := must(c.Release("held"))(t)
	if receipt.Deleted || receipt.Detached || receipt.Policy != ledger.Retain {
		t.Fatalf("release %+v", receipt)
	}
	for _, child := range []string{"s-r", "s-s"} {
		if _, err := os.Stat(filepath.Join(path, "devices", child, "data.bin")); err != nil {
			t.Fatal("retained child removed", child, err)
		}
	}
	capacity := must(c.Topology("east"))(t).Capacity[0]
	// Retained children are not independently reusable, but the released
	// striped volume still owns their bytes.
	if capacity.Used != 16384 {
		t.Fatalf("retained capacity changed: %+v", capacity)
	}
}

func TestStripedInterruptedBindLeavesNoHalfVolume(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("fixture interrupted")
	var fired bool
	c := ready(t, path, func(at string) error {
		if at == "ledger.before.binding.striped" && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "k", "l")
	must(c.Submit(ledger.ClaimSpec{Name: "atomic", Class: "fast", Bytes: 8192, Stripes: []string{"s-k", "s-l"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("atomic", "a"))(t)
	if _, err := c.Reconcile("atomic"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if claim := raw.Claims["atomic"]; claim.Phase != ledger.Pending {
		t.Fatalf("half volume left behind: %+v", claim)
	}
	if len(raw.Volumes) != 2 || len(raw.Bindings) != 0 {
		t.Fatalf("unexpected state %d volumes %d bindings", len(raw.Volumes), len(raw.Bindings))
	}
	// Both children are still available and their layouts are untouched.
	for _, child := range []string{"s-k", "s-l"} {
		if raw.Volumes[child].Phase != ledger.Available {
			t.Fatalf("child freed or half-consumed: %+v", raw.Volumes[child])
		}
	}
	if audit := must(driver.Audit(path, raw))(t); len(audit.Findings) != 0 {
		t.Fatal(audit.Findings)
	}
}

func TestStripedInterruptedAttachRecoversAsOneUnit(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("stop")
	var fired bool
	hook := func(at string) error {
		if at == "ledger.before.attach.publish" && !fired {
			fired = true
			return trigger
		}
		return nil
	}
	c := ready(t, path, hook)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "g", "h")
	must(c.Submit(ledger.ClaimSpec{Name: "unit", Class: "fast", Bytes: 8192, Stripes: []string{"s-g", "s-h"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("unit", "a"))(t)
	must(c.Reconcile("unit"))(t)
	binding := must(c.Binding("unit"))(t)

	if _, err := c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if len(raw.AttachIntents) != 1 || len(raw.Attachments) != 0 {
		t.Fatalf("unexpected attach frontier %+v %+v", raw.Attachments, raw.AttachIntents)
	}
	// Both children already carry the pending epoch; audit accepts the frontier.
	if audit := must(driver.Audit(path, raw))(t); len(audit.Findings) != 0 {
		t.Fatal(audit.Findings)
	}
	// Recovery after removing the fault completes the same pending attach.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	active := must(reopened.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t)
	if active.Epoch != 1 {
		t.Fatal(active)
	}
}

func TestStripedInterruptedReclaimRecovers(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("stop")
	var fired bool
	hook := func(at string) error {
		if at == "ledger.before.reclaim.publish" && !fired {
			fired = true
			return trigger
		}
		return nil
	}
	c := ready(t, path, hook)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "t", "u")
	must(c.Submit(ledger.ClaimSpec{Name: "gone", Class: "fast", Bytes: 8192, Stripes: []string{"s-t", "s-u"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("gone", "a"))(t)
	must(c.Reconcile("gone"))(t)
	binding := must(c.Binding("gone"))(t)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(binding.Volume, active, 0, []byte("durable")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Release("gone"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if len(raw.Reclaims) != 1 || len(raw.ReleaseReceipts) != 0 {
		t.Fatalf("unexpected reclaim frontier %+v %+v", raw.Reclaims, raw.ReleaseReceipts)
	}
	// The children are already detached and deleted on disk; audit accepts it.
	if audit := must(driver.Audit(path, raw))(t); len(audit.Findings) != 0 {
		t.Fatal(audit.Findings)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	receipt := must(reopened.Reclaim("gone"))(t)
	if !receipt.Deleted || !receipt.Detached {
		t.Fatalf("receipt %+v", receipt)
	}
}

func TestStripedChildrenAreNotOfferedToOrdinaryClaims(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "aa", "bb")
	// The striped claim is accepted but not yet reconciled.
	must(c.Submit(ledger.ClaimSpec{Name: "wide", Class: "fast", Bytes: 16384, Stripes: []string{"s-aa", "s-bb"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("wide", "a"))(t)
	// An ordinary claim submitted concurrently must not be bound to the named
	// children; provisioning is allowed to fall back to pool capacity.
	must(c.Submit(ledger.ClaimSpec{Name: "plain", Class: "fast", Bytes: 4096}))(t)
	must(c.SelectConsumer("plain", "a"))(t)
	plain := must(c.Plan("plain"))(t)
	if plain.Action == "BindStatic" {
		t.Fatalf("ordinary claim was offered a reserved child: %+v", plain)
	}
	report := must(c.Tick())(t)
	if report.Failures != 0 {
		t.Fatal(report)
	}
	wide := must(c.Binding("wide"))(t)
	if wide.Volume != "ss-wide" || len(wide.Stripes) != 2 {
		t.Fatalf("striped binding %+v", wide)
	}
	plainBound := must(c.Binding("plain"))(t)
	if plainBound.Source != ledger.Dynamic {
		t.Fatalf("ordinary claim stole a stripe child: %+v", plainBound)
	}
}

func TestStripedFencingCoversEveryChild(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "m", "n")
	must(c.Submit(ledger.ClaimSpec{Name: "fence", Class: "fast", Bytes: 8192, Stripes: []string{"s-m", "s-n"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("fence", "a"))(t)
	bound := must(c.Reconcile("fence"))(t).Claim
	if bound.Phase != ledger.Bound {
		t.Fatalf("fence did not bind: %+v", bound)
	}
	binding := must(c.Binding("fence"))(t)
	first := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(binding.Volume, first, 0, []byte("one")); err != nil {
		t.Fatal(err)
	}
	second := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "b", Previous: &first}))(t))
	if second.Epoch != first.Epoch+1 {
		t.Fatal(second.Epoch, first.Epoch)
	}
	// The old credential is fenced on every backing device, not just the first.
	if err := c.Write(binding.Volume, first, 0, []byte("old")); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	if err := c.Write(binding.Volume, second, 0, []byte("new")); err != nil {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	// The first child carries the published change record; the rest are fenced
	// through physical marker updates with individual device receipts.
	for _, child := range []string{"s-m", "s-n"} {
		key := fmt.Sprintf("attach-%s-%d", child, second.Epoch)
		if raw.DeviceReceipts[key].Action != string(ledger.Connect) {
			t.Fatalf("missing fenced receipt for %s: %+v", child, raw.DeviceReceipts)
		}
	}
	if change := raw.AttachmentChanges[fmt.Sprintf("attach-%s-%d", "s-m", second.Epoch)]; change.Action != ledger.Connect {
		t.Fatalf("missing published change: %+v", raw.AttachmentChanges)
	}
	if _, err := c.Detach(binding.Volume, second); err != nil {
		t.Fatal(err)
	}
}

func TestTwoStripedClaimsCannotShareAChild(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	registerStripes(t, c, "fast", "east", 8192, "shared", "only")
	must(c.Submit(ledger.ClaimSpec{Name: "one", Class: "fast", Bytes: 8192, Stripes: []string{"s-shared", "s-only"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("one", "a"))(t)
	must(c.Reconcile("one"))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "two", Class: "fast", Bytes: 8192, Stripes: []string{"s-shared", "s-only"}, StripeWidth: 4096}))(t)
	must(c.SelectConsumer("two", "a"))(t)
	plan := must(c.Plan("two"))(t)
	if plan.Action == "BindStriped" {
		t.Fatalf("second claim was offered consumed children: %+v", plan)
	}
	if _, err := c.Reconcile("two"); err != nil {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if raw.Claims["two"].Phase != ledger.Pending {
		t.Fatalf("second claim bound over consumed children: %+v", raw.Claims["two"])
	}
}

func TestDynamicStripingAcrossPoolsWhenNoPoolFits(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	must(c.PutNode(ledger.Node{Name: "a", Zone: "east"}))(t)
	// Two small east pools; neither alone can hold a 20000-byte claim.
	for _, pool := range []ledger.Pool{{Name: "e1", Zone: "east", Bytes: 12288}, {Name: "e2", Zone: "east", Bytes: 12288}} {
		must(c.PutPool(pool))(t)
	}
	must(c.PutClass(ledger.StorageClass{Name: "spread", Mode: ledger.Immediate, Reclaim: ledger.Delete, Provision: true, Zones: []string{"east"}}))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "big", Class: "spread", Bytes: 20000}))(t)
	plan := must(c.Plan("big"))(t)
	// Neither pool holds the claim, so the plan already proposes a cross-pool
	// dynamic stripe with one child in each pool.
	if plan.Action != "BindStriped" || len(plan.Stripes) != 2 || plan.StripeWidth != ledger.StripeUnit {
		t.Fatalf("expected a two-pool dynamic stripe plan, got %+v", plan)
	}
	if plan.Stripes[0].Pool != "e1" || plan.Stripes[1].Pool != "e2" {
		t.Fatalf("unexpected stripe pools %+v", plan.Stripes)
	}
	must(c.Reconcile("big"))(t)
	binding := must(c.Binding("big"))(t)
	if len(binding.Stripes) != 2 || binding.StripeWidth != ledger.StripeUnit {
		t.Fatalf("expected a two-pool stripe, got %+v", binding)
	}
	if binding.Source != ledger.Dynamic || binding.Bytes < 20000 {
		t.Fatalf("unexpected striped binding %+v", binding)
	}
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	payload := bytes.Repeat([]byte{0x5A}, 5000)
	if err := c.Write(binding.Volume, active, 9000, payload); err != nil {
		t.Fatal(err)
	}
	if got := must(c.Read(binding.Volume, active, 9000, len(payload)))(t); !bytes.Equal(got, payload) {
		t.Fatal("dynamic stripe round trip mismatch")
	}
	// Each child's bytes live in its own pool.
	seen := make(map[string]bool)
	for _, stripe := range binding.Stripes {
		if _, err := os.Stat(filepath.Join(path, "devices", stripe.Device, "data.bin")); err != nil {
			t.Fatal(err)
		}
		if seen[stripe.Pool] {
			t.Fatal("two children in one pool")
		}
		seen[stripe.Pool] = true
	}
}

func TestDynamicStripedReleaseAndAudit(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	must(c.PutNode(ledger.Node{Name: "a", Zone: "east"}))(t)
	for _, pool := range []ledger.Pool{{Name: "e1", Zone: "east", Bytes: 12288}, {Name: "e2", Zone: "east", Bytes: 12288}} {
		must(c.PutPool(pool))(t)
	}
	must(c.PutClass(ledger.StorageClass{Name: "spread", Mode: ledger.Immediate, Reclaim: ledger.Delete, Provision: true, Zones: []string{"east"}}))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "big", Class: "spread", Bytes: 20000}))(t)
	must(c.Reconcile("big"))(t)
	binding := must(c.Binding("big"))(t)
	// Restart before release proves the layout is rebuilt from the ledger.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ready(t, path, nil)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	payload := bytes.Repeat([]byte{0xC3}, 7000)
	if err := c.Write(binding.Volume, active, 11000, payload); err != nil {
		t.Fatal(err)
	}
	if got := must(c.Read(binding.Volume, active, 11000, len(payload)))(t); !bytes.Equal(got, payload) {
		t.Fatal("dynamic stripe did not survive restart")
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if report := must(driver.Audit(path, raw))(t); len(report.Findings) != 0 {
		t.Fatal(report.Findings)
	}
	receipt := must(c.Release("big"))(t)
	if !receipt.Deleted || !receipt.Detached {
		t.Fatalf("release %+v", receipt)
	}
	capacity := must(c.Topology("east"))(t).Capacity
	for _, pool := range capacity {
		if pool.Used != 0 || pool.Reserved != 0 || pool.Free != pool.Bytes {
			t.Fatalf("pool capacity not returned: %+v", pool)
		}
	}
}

func TestDynamicStripedRecoveryReusesCreatedChildren(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("interrupt")
	var fired bool
	hook := func(at string) error {
		if at == "driver.after.create" && !fired {
			fired = true
			return trigger
		}
		return nil
	}
	c := ready(t, path, hook)
	must(c.PutNode(ledger.Node{Name: "a", Zone: "east"}))(t)
	for _, pool := range []ledger.Pool{{Name: "e1", Zone: "east", Bytes: 12288}, {Name: "e2", Zone: "east", Bytes: 12288}} {
		must(c.PutPool(pool))(t)
	}
	must(c.PutClass(ledger.StorageClass{Name: "spread", Mode: ledger.Immediate, Reclaim: ledger.Delete, Provision: true, Zones: []string{"east"}}))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "big", Class: "spread", Bytes: 20000}))(t)
	if _, err := c.Reconcile("big"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if len(raw.Reservations) != 1 || len(raw.Bindings) != 0 || len(raw.Volumes) != 0 {
		t.Fatalf("half volume after create fault: %d reservations %d bindings %d volumes",
			len(raw.Reservations), len(raw.Bindings), len(raw.Volumes))
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	binding := must(reopened.Binding("big"))(t)
	if len(binding.Stripes) != 2 {
		t.Fatalf("unexpected binding %+v", binding)
	}
	devices := map[string]bool{}
	for _, item := range must(reopened.local.Inventory())(t) {
		devices[item.Layout.ID] = true
	}
	for _, stripe := range binding.Stripes {
		if !devices[stripe.Device] {
			t.Fatal("child not created", stripe.Device)
		}
	}
}
