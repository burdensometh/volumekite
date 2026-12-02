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
	"volumekite/placement"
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

func bindCloneSource(t testing.TB, c *Controller) ledger.BindingReceipt {
	t.Helper()
	claim(t, c, "origin", "keep", 4096)
	binding := must(c.Reconcile("origin"))(t)
	if binding.Claim.Phase != ledger.Bound {
		t.Fatal(binding)
	}
	return must(c.Binding("origin"))(t)
}

func TestCloneCopiesBytesAndChargesWholeSource(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	origin := bindCloneSource(t, c)
	sourceAgent := session(must(c.Attach(origin.Volume, attach.ConnectSpec{Node: "a"}))(t))
	payload := []byte{0, 9, 8, 7, 255, 'z'}
	if err := c.Write(origin.Volume, sourceAgent, 31, payload); err != nil {
		t.Fatal(err)
	}
	must(c.Detach(origin.Volume, sourceAgent))(t)

	must(c.Submit(ledger.ClaimSpec{Name: "copy", Class: "keep", Bytes: 2048, SourceVolume: origin.Volume}))(t)
	before := must(c.Topology("east"))(t).Capacity[0]
	result := must(c.Reconcile("copy"))(t)
	if result.Claim.Phase != ledger.Bound {
		t.Fatal(result)
	}
	binding := must(c.Binding("copy"))(t)
	if binding.Source != ledger.Dynamic || binding.Bytes != origin.Bytes || binding.Pool != origin.Pool {
		t.Fatalf("clone binding %+v", binding)
	}
	if got, err := c.store.Snapshot(); err != nil {
		t.Fatal(err)
	} else if got.Volumes[binding.Volume].CloneOf != origin.Volume {
		t.Fatal(got.Volumes[binding.Volume])
	}
	after := must(c.Topology("east"))(t).Capacity[0]
	if after.Used-before.Used != origin.Bytes || after.Reserved != before.Reserved {
		t.Fatalf("before %+v after %+v", before, after)
	}
	cloneAgent := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	copied := must(c.Read(binding.Volume, cloneAgent, 31, len(payload)))(t)
	if !bytes.Equal(copied, payload) {
		t.Fatal(copied)
	}
	if err := c.Write(binding.Volume, cloneAgent, 31, []byte("clone")); err != nil {
		t.Fatal(err)
	}
	originAgent := session(must(c.Attach(origin.Volume, attach.ConnectSpec{Node: "a"}))(t))
	kept := must(c.Read(origin.Volume, originAgent, 31, len(payload)))(t)
	if !bytes.Equal(kept, payload) {
		t.Fatalf("source changed with clone: %v", kept)
	}
}

func TestCloneRequiresBoundDetachedSource(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "origin", "keep", 4096)
	if phase := must(c.Reconcile("origin"))(t).Claim.Phase; phase != ledger.Bound {
		t.Fatal(phase)
	}
	source := must(c.Binding("origin"))(t)
	must(c.Attach(source.Volume, attach.ConnectSpec{Node: "a"}))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "copy", Class: "keep", Bytes: 1024, SourceVolume: source.Volume}))(t)
	if result := must(c.Reconcile("copy"))(t); result.Claim.Phase != ledger.Pending || result.Claim.Reason != string(placement.CloneSourceBusy) {
		t.Fatal(result)
	}

	// A pending release fences the source just like a live attachment.
	if err := c.provision.BeginRelease("origin"); err != nil {
		t.Fatal(err)
	}
	if result := must(c.Reconcile("copy"))(t); result.Claim.Phase != ledger.Pending || result.Claim.Reason != string(placement.CloneSourceBusy) {
		t.Fatal(result)
	}
	must(c.provision.CompleteRelease("origin"))(t)
	if result := must(c.Reconcile("copy"))(t); result.Claim.Phase != ledger.Pending || result.Claim.Reason != string(placement.MissingCloneSource) {
		t.Fatal(result)
	}
}

func TestCloneNeedsSourceSizedCapacity(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "origin", "keep", 4096)
	must(c.Reconcile("origin"))(t)
	source := must(c.Binding("origin"))(t)

	// Fill the east pool exactly, leaving no room for one more 4 KiB source.
	claim(t, c, "hog", "keep", 32768-4096)
	must(c.SelectConsumer("hog", "a"))(t)
	must(c.Reconcile("hog"))(t)

	must(c.Submit(ledger.ClaimSpec{Name: "copy", Class: "keep", Bytes: 1024, SourceVolume: source.Volume}))(t)
	if result := must(c.Reconcile("copy"))(t); result.Claim.Phase != ledger.Pending || result.Claim.Reason != string(placement.NoCapacity) {
		t.Fatal(result)
	}
	if plan := must(c.Plan("copy"))(t); plan.Action != "Wait" || plan.Reason != placement.NoCapacity || plan.VolumeBytes != source.Bytes {
		t.Fatal(plan)
	}
}

func TestCloneReservationFencesSourceUntilCopyCompletes(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("fixture interrupted")
	var fired bool
	c := ready(t, path, func(at string) error {
		if at == "driver.after.clone" && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	origin := bindCloneSource(t, c)
	sourceAgent := session(must(c.Attach(origin.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(origin.Volume, sourceAgent, 0, []byte("seed")); err != nil {
		t.Fatal(err)
	}
	must(c.Detach(origin.Volume, sourceAgent))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "copy", Class: "keep", Bytes: 4096, SourceVolume: origin.Volume}))(t)
	if _, err := c.Reconcile("copy"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	if len(raw.Reservations) != 1 || raw.Reservations["copy"].SourceVolume != origin.Volume ||
		len(raw.Bindings) != 1 {
		t.Fatal(raw.Reservations, raw.Bindings)
	}
	if _, err := c.Attach(origin.Volume, attach.ConnectSpec{Node: "a"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal("source reattached during clone:", err)
	}
	if _, err := c.Release("origin"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal("source reclaimed during clone:", err)
	}
	fired = false
	// The interrupted device creation is already durable, so the retry must
	// finish the same clone rather than making a second one.
	if result := must(c.Reconcile("copy"))(t); result.Claim.Phase != ledger.Bound {
		t.Fatal(result)
	}
	binding := must(c.Binding("copy"))(t)
	if devices := must(c.local.Inventory())(t); len(devices) != 2 {
		t.Fatalf("retry made a different number of devices: %v", devices)
	}
	cloneAgent := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if got := must(c.Read(binding.Volume, cloneAgent, 0, 4))(t); string(got) != "seed" {
		t.Fatal(got)
	}
	sourceAgain := session(must(c.Attach(origin.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if sourceAgain.Epoch <= 0 {
		t.Fatal(sourceAgain)
	}
}

func TestCloneRecoverAfterRestartMakesOneDevice(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("fixture interrupted")
	var fired bool
	c := ready(t, path, func(at string) error {
		if at == "driver.before.clone" && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "origin", "keep", 4096)
	must(c.Reconcile("origin"))(t)
	source := must(c.Binding("origin"))(t)
	must(c.Submit(ledger.ClaimSpec{Name: "copy", Class: "keep", Bytes: 4096, SourceVolume: source.Volume}))(t)
	if _, err := c.Reconcile("copy"); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	binding := must(reopened.Binding("copy"))(t)
	if binding.Bytes != source.Bytes || binding.Pool != source.Pool {
		t.Fatal(binding)
	}
	if devices := must(reopened.local.Inventory())(t); len(devices) != 2 {
		t.Fatalf("recovery made the wrong number of devices: %v", devices)
	}
	// The source may be attached once the clone finished.
	if _, err := reopened.Attach(source.Volume, attach.ConnectSpec{Node: "a"}); err != nil {
		t.Fatal(err)
	}
}
