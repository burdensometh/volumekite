package claims

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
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
	return attach.Credential{Node: a.Node, Epoch: a.Epoch, Token: a.Token, ReadOnly: a.ReadOnly}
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

func sharedBootstrap(t testing.TB, c *Controller) {
	t.Helper()
	bootstrap(t, c)
	must(c.PutClass(ledger.StorageClass{
		Name: "shared", Mode: ledger.Immediate, Reclaim: ledger.Retain,
		Provision: true, Zones: []string{"east"}, SharedRead: true,
	}))(t)
}

func TestSharedReadAttachments(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	sharedBootstrap(t, c)
	claim(t, c, "ro", "shared", 4096)
	volume := must(c.Reconcile("ro"))(t).Claim.Volume

	// A single writer seeds content; readers can only attach once it left.
	data := []byte("shared bytes")
	writer := session(must(c.Attach(volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(volume, writer, 0, data); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Detach(volume, writer); err != nil {
		t.Fatal(err)
	}

	first := must(c.Attach(volume, attach.ConnectSpec{Node: "a", ReadOnly: true}))(t)
	second := must(c.Attach(volume, attach.ConnectSpec{Node: "b", ReadOnly: true}))(t)
	if !first.ReadOnly || !second.ReadOnly || first.Epoch == second.Epoch {
		t.Fatalf("readers %+v %+v", first, second)
	}
	// Readers observe the existing bytes concurrently and cannot write.
	if got := must(c.Read(volume, session(first), 0, len(data)))(t); string(got) != string(data) {
		t.Fatal(got)
	}
	if got := must(c.Read(volume, session(second), 0, len(data)))(t); string(got) != string(data) {
		t.Fatal(got)
	}
	if err := c.Write(volume, session(second), 0, data); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("read-only write: %v", err)
	}
	// An exclusive writer is mutually exclusive with readers.
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "a"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("exclusive attach with readers: %v", err)
	}

	if _, err := c.Detach(volume, session(first)); err != nil {
		t.Fatal(err)
	}
	if got := must(c.Read(volume, session(second), 0, len(data)))(t); string(got) != string(data) {
		t.Fatal("released reader broke the survivor", got)
	}
	if _, err := c.Read(volume, session(first), 0, 1); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("released reader still reads: %v", err)
	}

	// Both committed readers survive a restart.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if got := must(reopened.Read(volume, session(second), 0, 3))(t); len(got) != 3 {
		t.Fatal(got)
	}
	status := must(reopened.Volume(volume))(t)
	if len(status.Readers) != 1 || status.Readers[0].Node != "b" {
		t.Fatalf("readers after restart %+v", status.Readers)
	}
	if _, err := reopened.Detach(volume, session(second)); err != nil {
		t.Fatal(err)
	}
	// With no readers, an exclusive writer can attach and write.
	lateWriter := must(reopened.Attach(volume, attach.ConnectSpec{Node: "a"}))(t)
	if err := reopened.Write(volume, session(lateWriter), 0, data); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Write(volume, session(second), 0, []byte("x")); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("detached reader still writes: %v", err)
	}
}

func TestExclusiveVolumesRemainExclusive(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "hot", "keep", 4096)
	volume := must(c.Reconcile("hot"))(t).Claim.Volume
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "a", ReadOnly: true}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("read-only attach on exclusive volume: %v", err)
	}
	first := session(must(c.Attach(volume, attach.ConnectSpec{Node: "a"}))(t))
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "b"}); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("second writer without previous: %v", err)
	}
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "b", ReadOnly: true}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("exclusive volume accepted reader: %v", err)
	}
	if err := c.Write(volume, first, 0, []byte("z")); err != nil {
		t.Fatal(err)
	}
}

func TestSharedReadersSurviveDetachAndReclaimReleasesThem(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	sharedBootstrap(t, c)
	claim(t, c, "ro", "shared", 4096)
	volume := must(c.Reconcile("ro"))(t).Claim.Volume
	r1 := must(c.Attach(volume, attach.ConnectSpec{Node: "a", ReadOnly: true}))(t)
	r2 := must(c.Attach(volume, attach.ConnectSpec{Node: "b", ReadOnly: true}))(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	status := must(reopened.Volume(volume))(t)
	if len(status.Readers) != 2 {
		t.Fatalf("readers after restart: %+v", status.Readers)
	}
	for _, reader := range []ledger.Attachment{r1, r2} {
		if got := must(reopened.Read(volume, session(reader), 0, 4))(t); len(got) != 4 {
			t.Fatal(got)
		}
	}
	receipt := must(reopened.Release("ro"))(t)
	if !receipt.Detached || receipt.Deleted || receipt.Policy != ledger.Retain {
		t.Fatal(receipt)
	}
	for _, reader := range []ledger.Attachment{r1, r2} {
		if _, err := reopened.Read(volume, session(reader), 0, 1); !errors.Is(err, ledger.ErrFenced) {
			t.Fatalf("reader survived reclaim: %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(path, "devices", volume)); err != nil {
		t.Fatal("retained device was removed", err)
	}
}

func TestSharedAttachCheckpointRecovers(t *testing.T) {
	root := t.TempDir()
	var point string
	broken := errors.New("stop")
	c := ready(t, root, func(at string) error {
		if point == at {
			return broken
		}
		return nil
	})
	sharedBootstrap(t, c)
	claim(t, c, "ro", "shared", 4096)
	volume := must(c.Reconcile("ro"))(t).Claim.Volume
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "a", ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	point = "ledger.before.attach.publish"
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "b", ReadOnly: true}); !errors.Is(err, broken) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(root, ledger.Filename)))(t)
	if len(raw.SharedAttachments) != 1 || len(raw.AttachIntents) != 1 || len(raw.Attachments) != 0 {
		t.Fatal(raw.SharedAttachments, raw.AttachIntents, raw.Attachments)
	}
	point = ""
	if report := must(c.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	status := must(c.Volume(volume))(t)
	if len(status.Readers) != 2 {
		t.Fatalf("readers after recovery: %+v", status.Readers)
	}
}

func TestSharedAuditCleanAtEachStage(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	sharedBootstrap(t, c)
	claim(t, c, "ro", "shared", 4096)
	volume := must(c.Reconcile("ro"))(t).Claim.Volume
	audit := func() {
		t.Helper()
		state := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
		report := must(driver.Audit(path, state))(t)
		if len(report.Findings) != 0 {
			t.Fatal(report.Findings)
		}
	}
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "a", ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	audit()
	if _, err := c.Attach(volume, attach.ConnectSpec{Node: "b", ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	audit()
	// Reclaiming a shared volume with readers is auditable at its intent.
	if err := c.provision.BeginRelease("ro"); err != nil {
		t.Fatal(err)
	}
	audit()
}
