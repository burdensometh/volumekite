package claims

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
)

func ready(t testing.TB, path string, hook ledger.Hook) *Controller {
	t.Helper()
	c := must(Open(path, Options{Hook: hook}))(t)
	t.Cleanup(func() { c.Close() })
	return c
}

func must[T any](value T, err error) func(testing.TB) T {
	return func(t testing.TB) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
}

func bootstrap(t testing.TB, c *Controller) {
	t.Helper()
	for _, node := range []ledger.Node{{Name: "a", Zone: "east"}, {Name: "b", Zone: "east"}, {Name: "c", Zone: "west"}} {
		must(c.PutNode(node))(t)
	}
	for _, pool := range []ledger.Pool{{Name: "east", Zone: "east", Bytes: 32768}, {Name: "west", Zone: "west", Bytes: 32768}} {
		must(c.PutPool(pool))(t)
	}
	for _, class := range []ledger.StorageClass{
		{Name: "fast", Mode: ledger.WaitForConsumer, Reclaim: ledger.Delete, Provision: true, Zones: []string{"east"}},
		{Name: "keep", Mode: ledger.Immediate, Reclaim: ledger.Retain, Provision: true, Zones: []string{"east"}},
		{Name: "scratch", Mode: ledger.Immediate, Reclaim: ledger.Delete, Provision: true, Zones: []string{"west"}},
	} {
		must(c.PutClass(class))(t)
	}
}

func session(a ledger.Attachment) attach.Credential {
	return attach.Credential{Node: a.Node, Epoch: a.Epoch, Token: a.Token}
}

func claim(t testing.TB, c *Controller, name, class string, size int64) {
	t.Helper()
	must(c.Submit(ledger.ClaimSpec{Name: name, Class: class, Bytes: size}))(t)
}

func TestTopologyStaticAndHandoffAcrossRestart(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	static := must(c.RegisterStatic(ledger.StaticSpec{Name: "fixture", Class: "fast", Pool: "east", Bytes: 4096}))(t)
	claim(t, c, "first", "fast", 2048)
	claim(t, c, "second", "fast", 4096)
	if current := must(c.Reconcile("first"))(t).Claim; current.Phase != ledger.Pending || current.Reason != "WaitingForConsumer" {
		t.Fatal(current)
	}
	if _, err := c.SelectConsumer("first", "c"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	must(c.SelectConsumer("first", "a"))(t)
	must(c.SelectConsumer("second", "a"))(t)
	report := must(c.Tick())(t)
	if report.Failures != 0 {
		t.Fatal(report)
	}
	one := must(c.Binding("first"))(t)
	two := must(c.Binding("second"))(t)
	if one.Volume != static.ID || two.Source != ledger.Dynamic || two.Zone != "east" {
		t.Fatalf("bindings %v %v", one, two)
	}
	old := session(must(c.Attach(one.Volume, attach.ConnectSpec{Node: "a"}))(t))
	data := []byte{0, 254, 255, 'x', 'y'}
	if err := c.Write(one.Volume, old, 17, data); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Attach(one.Volume, attach.ConnectSpec{Node: "c", Previous: &old}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	new := session(must(c.Attach(one.Volume, attach.ConnectSpec{Node: "b", Previous: &old}))(t))
	if new.Epoch != old.Epoch+1 {
		t.Fatal(new.Epoch, old.Epoch)
	}
	if err := c.Write(one.Volume, old, 17, []byte("wrong")); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	got := must(reopened.Read(one.Volume, new, 17, len(data)))(t)
	if !bytes.Equal(got, data) {
		t.Fatal(got)
	}
	if receipt := must(reopened.Release("first"))(t); !receipt.Deleted || !receipt.Detached {
		t.Fatal(receipt)
	}
	if _, err := os.Stat(filepath.Join(path, "devices", one.Device)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	fresh := must(reopened.Topology("east"))(t).Capacity[0]
	if fresh.Used != two.Bytes || fresh.Reserved != 0 || fresh.Free != fresh.Bytes-two.Bytes {
		t.Fatal(fresh)
	}
}

func TestRecoveryReturnsOneUnderlyingDeviceAndRetainedBytes(t *testing.T) {
	for _, point := range []string{"driver.before.create", "driver.after.create", "ledger.before.binding.dynamic"} {
		t.Run(point, func(t *testing.T) {
			path := t.TempDir()
			trigger := errors.New("fixture interrupted")
			var fired bool
			c := ready(t, path, func(at string) error {
				if at == point && !fired {
					fired = true
					return trigger
				}
				return nil
			})
			bootstrap(t, c)
			claim(t, c, "retain", "keep", 4096)
			if _, err := c.Reconcile("retain"); !errors.Is(err, trigger) {
				t.Fatal(err)
			}
			before := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
			if len(before.Bindings) != 0 || len(before.Reservations) != 1 {
				t.Fatal(before.Bindings, before.Reservations)
			}
			c.Close()
			new := ready(t, path, nil)
			recovered := must(new.Recover())(t)
			if recovered.Failures != 0 || len(recovered.Operations) != 1 {
				t.Fatal(recovered)
			}
			binding := must(new.Binding("retain"))(t)
			devices := must(new.local.Inventory())(t)
			if len(devices) != 1 || devices[0].Layout.ID != binding.Device {
				t.Fatal(devices, binding)
			}
			active := session(must(new.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
			if err := new.Write(binding.Volume, active, 2, []byte("persist")); err != nil {
				t.Fatal(err)
			}
			result := must(new.Release("retain"))(t)
			if result.Deleted || !result.Detached || result.Policy != ledger.Retain {
				t.Fatal(result)
			}
			if _, err := new.Read(binding.Volume, active, 2, 7); !errors.Is(err, ledger.ErrFenced) {
				t.Fatal(err)
			}
			disk := must(os.ReadFile(filepath.Join(path, "devices", binding.Device, "data.bin")))(t)
			if string(disk[2:9]) != "persist" {
				t.Fatal(disk[2:9])
			}
		})
	}
}

func TestConcurrentClaimsDoNotOvercommit(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "first", "scratch", 32768)
	claim(t, c, "second", "scratch", 32768)
	var group sync.WaitGroup
	for _, name := range []string{"first", "second", "first"} {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := c.Reconcile(name); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	list := must(c.Claims())(t)
	bound := 0
	for _, item := range list {
		if item.Phase == ledger.Bound {
			bound++
		}
	}
	if bound != 1 {
		t.Fatal(list)
	}
	status := must(c.Status())(t)
	if status.Reservations != 0 || status.Pending != 1 {
		t.Fatal(status)
	}
}

func TestAttachAndReclaimCheckpoints(t *testing.T) {
	root := t.TempDir()
	var point string
	broken := errors.New("stop")
	c := ready(t, root, func(at string) error {
		if point == at {
			return broken
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "delete", "scratch", 4096)
	item := must(c.Reconcile("delete"))(t).Claim
	point = "ledger.before.attach.publish"
	if _, err := c.Attach(item.Volume, attach.ConnectSpec{Node: "c"}); !errors.Is(err, broken) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(root, ledger.Filename)))(t)
	if len(raw.AttachIntents) != 1 || len(raw.Attachments) != 0 {
		t.Fatal(raw.Attachments, raw.AttachIntents)
	}
	audit := must(driver.Audit(root, raw))(t)
	if len(audit.Findings) != 0 || audit.Observations[0].Physical.Access.Node != "c" {
		t.Fatal(audit)
	}
	point = ""
	if report := must(c.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	a := must(c.Attach(item.Volume, attach.ConnectSpec{Node: "c"}))(t)
	if a.Epoch != 1 {
		t.Fatal(a)
	}
	point = "ledger.before.reclaim.publish"
	if _, err := c.Release("delete"); !errors.Is(err, broken) {
		t.Fatal(err)
	}
	raw = must(ledger.ReadV1(filepath.Join(root, ledger.Filename)))(t)
	if len(raw.Reclaims) != 1 || len(raw.ReleaseReceipts) != 0 {
		t.Fatal(raw.Reclaims, raw.ReleaseReceipts)
	}
	audit = must(driver.Audit(root, raw))(t)
	if len(audit.Findings) != 0 || audit.Observations[0].Present {
		t.Fatal(audit)
	}
	point = ""
	if report := must(c.Recover())(t); report.Failures != 0 || len(report.Operations) != 1 {
		t.Fatal(report)
	}
	if receipt := must(c.Reclaim("delete"))(t); !receipt.Deleted || !receipt.Detached {
		t.Fatal(receipt)
	}
}

func findOperation(t *testing.T, report Cycle, kind, resource string) OperationResult {
	t.Helper()
	for _, op := range report.Operations {
		if op.Kind == kind && op.Resource == resource {
			return op
		}
	}
	t.Fatalf("operation %s %s missing from %+v", kind, resource, report.Operations)
	return OperationResult{}
}

func TestMissingDeviceEntersRecoverableOutageAndResumesWithSameAttachment(t *testing.T) {
	root := t.TempDir()
	c := ready(t, root, nil)
	bootstrap(t, c)

	// Two independently bound volumes, each attached on a node.
	claim(t, c, "lost", "keep", 4096)
	claim(t, c, "neighbor", "keep", 4096)
	lost := must(c.Reconcile("lost"))(t).Claim
	neighbor := must(c.Reconcile("neighbor"))(t).Claim
	lostAttach := must(c.Attach(lost.Volume, attach.ConnectSpec{Node: "a"}))(t)
	neighborAttach := must(c.Attach(neighbor.Volume, attach.ConnectSpec{Node: "b"}))(t)
	payload := []byte("original bytes survive the outage")
	if err := c.Write(lost.Volume, session(lostAttach), 4, payload); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(neighbor.Volume, session(neighborAttach), 0, []byte("neighbor")); err != nil {
		t.Fatal(err)
	}
	beforeTopology := must(c.Topology("east"))(t).Capacity[0]

	// The physical device becomes temporarily unavailable and the controller
	// is restarted against the same durable state.
	deviceDir := filepath.Join(root, "devices", lostAttach.Volume)
	holdingDir := filepath.Join(root, "holding-"+lostAttach.Volume)
	if err := os.Rename(deviceDir, holdingDir); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, root, nil)

	report := must(reopened.Recover())(t)
	if report.Failures != 0 {
		t.Fatalf("a missing device must not fail the recovery cycle: %+v", report)
	}
	op := findOperation(t, report, "outage", lost.Volume)
	if op.Error != "" {
		t.Fatal(op)
	}

	// The outage is queryable; binding, active attachment identity and the
	// capacity charge are all retained.
	status := must(reopened.Volume(lost.Volume))(t)
	if status.Outage == nil || status.Outage.AttachKey != lostAttach.AttachKey ||
		status.Outage.Epoch != lostAttach.Epoch || status.Outage.Node != lostAttach.Node ||
		status.Outage.Since.IsZero() {
		t.Fatalf("outage not recorded: %+v", status)
	}
	if status.Active == nil || status.Active.Epoch != lostAttach.Epoch {
		t.Fatalf("original attachment must stay bound: %+v", status.Active)
	}
	if status.Volume.Phase != ledger.Allocated {
		t.Fatalf("volume phase changed to %s", status.Volume.Phase)
	}
	afterTopology := must(reopened.Topology("east"))(t).Capacity[0]
	if afterTopology.Used != beforeTopology.Used || afterTopology.Free != beforeTopology.Free {
		t.Fatalf("capacity charge changed during outage: before %+v after %+v", beforeTopology, afterTopology)
	}

	// Read, write, re-attach and reclaim are all frozen for the stuck volume.
	if _, err := reopened.Read(lost.Volume, session(lostAttach), 4, len(payload)); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("read should be frozen: %v", err)
	}
	if err := reopened.Write(lost.Volume, session(lostAttach), 4, []byte("x")); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("write should be frozen: %v", err)
	}
	if _, err := reopened.Attach(lost.Volume, attach.ConnectSpec{Node: "b", Previous: &attach.Credential{
		Node: lostAttach.Node, Epoch: lostAttach.Epoch, Token: lostAttach.Token,
	}}); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("re-attach should be frozen: %v", err)
	}
	if _, err := reopened.Release("lost"); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("release should be frozen: %v", err)
	}

	// The other volume keeps serving reads and writes.
	got := must(reopened.Read(neighbor.Volume, session(neighborAttach), 0, 8))(t)
	if string(got) != "neighbor" {
		t.Fatal(got)
	}

	// The stopped-state audit treats the outage as a legal intermediate state.
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	var audit driver.AuditReport
	if err := ledger.InspectQuiescent(root, func(state *ledger.State) error {
		var auditErr error
		audit, auditErr = driver.Audit(root, state)
		return auditErr
	}); err != nil {
		t.Fatal(err)
	}
	if len(audit.Findings) != 0 {
		t.Fatalf("outage missing device should not be an audit finding: %+v", audit.Findings)
	}
	var observed bool
	for _, row := range audit.Observations {
		if row.Device == lost.Volume && row.Outage && !row.Present {
			observed = true
		}
	}
	if !observed {
		t.Fatalf("missing device not marked as an outage observation: %+v", audit.Observations)
	}

	// The outage survives another restart while the device is still absent.
	stillDown := ready(t, root, nil)
	if again := must(stillDown.Recover())(t); again.Failures != 0 {
		t.Fatal(again)
	}
	if must(stillDown.Volume(lost.Volume))(t).Outage == nil {
		t.Fatal("outage should remain open while the device stays missing")
	}
	if err := stillDown.Close(); err != nil {
		t.Fatal(err)
	}

	// The physical device returns with its original bytes and marker.
	if err := os.Rename(holdingDir, deviceDir); err != nil {
		t.Fatal(err)
	}
	resumed := ready(t, root, nil)
	report = must(resumed.Recover())(t)
	if report.Failures != 0 || len(report.Operations) != 0 {
		t.Fatalf("recovered device must clear without an outage row: %+v", report.Operations)
	}
	status = must(resumed.Volume(lost.Volume))(t)
	if status.Outage != nil {
		t.Fatalf("outage should be cleared: %+v", status.Outage)
	}

	// The same attachment credential and the original bytes keep working.
	got = must(resumed.Read(lost.Volume, session(lostAttach), 4, len(payload)))(t)
	if !bytes.Equal(got, payload) {
		t.Fatalf("original bytes lost across outage: %q", got)
	}
	next := []byte("new bytes after recovery")
	if err := resumed.Write(lost.Volume, session(lostAttach), 100, next); err != nil {
		t.Fatal(err)
	}
	if got = must(resumed.Read(lost.Volume, session(lostAttach), 100, len(next)))(t); !bytes.Equal(got, next) {
		t.Fatal(got)
	}
}

func TestOutageStaysOpenWhenReturnedDeviceMarkerIsForeign(t *testing.T) {
	root := t.TempDir()
	c := ready(t, root, nil)
	bootstrap(t, c)
	claim(t, c, "lost", "keep", 4096)
	bound := must(c.Reconcile("lost"))(t).Claim
	active := session(must(c.Attach(bound.Volume, attach.ConnectSpec{Node: "a"}))(t))
	deviceDir := filepath.Join(root, "devices", bound.Volume)
	holdingDir := filepath.Join(root, "holding-"+bound.Volume)
	if err := os.Rename(deviceDir, holdingDir); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	down := ready(t, root, nil)
	if report := must(down.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	if must(down.Volume(bound.Volume))(t).Outage == nil {
		t.Fatal("expected an open outage")
	}
	if err := down.Close(); err != nil {
		t.Fatal(err)
	}

	// The directory returns, but its attachment marker was rewritten by a
	// foreign session. Recheck must keep the volume frozen rather than serve
	// bytes under a session the ledger never committed.
	if err := os.Rename(holdingDir, deviceDir); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(deviceDir, "attachment.json")
	if err := os.WriteFile(marker, []byte(`{"node":"b","epoch":99}`), 0600); err != nil {
		t.Fatal(err)
	}
	suspicious := ready(t, root, nil)
	report := must(suspicious.Recover())(t)
	if report.Failures != 1 {
		t.Fatalf("foreign marker should be reported as a failure: %+v", report.Operations)
	}
	op := findOperation(t, report, "device", bound.Volume)
	if !strings.Contains(op.Error, "marker") {
		t.Fatalf("unexpected failure detail: %q", op.Error)
	}
	status := must(suspicious.Volume(bound.Volume))(t)
	if status.Outage == nil {
		t.Fatal("outage must remain open while the marker disagrees")
	}
	if _, err := suspicious.Read(bound.Volume, active, 0, 1); !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("I/O must stay frozen: %v", err)
	}
}

func BenchmarkAttachedRead(b *testing.B) {
	c := ready(b, b.TempDir(), nil)
	bootstrap(b, c)
	claim(b, c, "hot", "keep", 8192)
	item := must(c.Reconcile("hot"))(b).Claim
	active := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(b))
	if err := c.Write(item.Volume, active, 0, bytes.Repeat([]byte{42}, 4096)); err != nil {
		b.Fatal(err)
	}
	before := c.local.Stats().Descriptions
	b.SetBytes(4096)
	b.ReportAllocs()
	for b.Loop() {
		data, err := c.Read(item.Volume, active, 0, 4096)
		if err != nil || len(data) != 4096 || data[4095] != 42 {
			b.Fatal(len(data), err)
		}
	}
	b.ReportMetric(float64(c.local.Stats().Descriptions-before)/float64(b.N), "describes/op")
}
