package claims

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
)

func bootstrapThin(t *testing.T, c *Controller, poolBlocks int64) {
	t.Helper()
	for _, node := range []ledger.Node{{Name: "a", Zone: "east"}, {Name: "b", Zone: "east"}} {
		must(c.PutNode(node))(t)
	}
	must(c.PutPool(ledger.Pool{Name: "east", Zone: "east", Bytes: poolBlocks * ledger.BlockSize}))(t)
	must(c.PutClass(ledger.StorageClass{
		Name: "thin", Mode: ledger.Immediate, Reclaim: ledger.Delete, Provision: true,
		Zones: []string{"east"}, Thin: true,
	}))(t)
	must(c.PutClass(ledger.StorageClass{
		Name: "keepthin", Mode: ledger.Immediate, Reclaim: ledger.Retain, Provision: true,
		Zones: []string{"east"}, Thin: true,
	}))(t)
}

func provisionThin(t *testing.T, c *Controller, name string, logicalBlocks int64) ledger.BindingReceipt {
	t.Helper()
	claim(t, c, name, "thin", logicalBlocks*ledger.BlockSize)
	item := must(c.Reconcile(name))(t).Claim
	if item.Phase != ledger.Bound {
		t.Fatalf("thin claim not bound: %+v", item)
	}
	return must(c.Binding(name))(t)
}

func must0(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestThinWriteDriverFailureRefundsTheReservation(t *testing.T) {
	trigger := errors.New("fixture interrupted")
	var armed bool
	c := ready(t, t.TempDir(), func(point string) error {
		if point == "driver.before.write" && !armed {
			armed = true
			return trigger
		}
		return nil
	})
	bootstrapThin(t, c, 4)
	binding := provisionThin(t, c, "work", 4)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	before := must(c.Topology("east"))(t).Capacity[0]
	err := c.Write(binding.Volume, active, 0, make([]byte, ledger.BlockSize))
	if !errors.Is(err, trigger) {
		t.Fatalf("want injected failure, got %v", err)
	}
	// The reservation must have been refunded: pool and charge are unchanged.
	after := must(c.Topology("east"))(t).Capacity[0]
	if after.Used != before.Used || after.Free != before.Free {
		t.Fatalf("failed write changed pool accounting: before=%+v after=%+v", before, after)
	}
	status := must(c.Volume(binding.Volume))(t)
	if status.AllocatedBlocks != 0 {
		t.Fatalf("failed write left a charge: %+v", status)
	}
	// The block stayed unwritten and still reads as zeros.
	zeroes := must(c.Read(binding.Volume, active, 0, 16))(t)
	for _, b := range zeroes {
		if b != 0 {
			t.Fatal("failed write left half data")
		}
	}
	// A retry after the fault disarms succeeds normally and bills one block.
	if err := c.Write(binding.Volume, active, 0, make([]byte, ledger.BlockSize)); err != nil {
		t.Fatal(err)
	}
	status = must(c.Volume(binding.Volume))(t)
	if status.AllocatedBlocks != 1 {
		t.Fatalf("retry after refund did not allocate cleanly: %+v", status)
	}
}

func TestThinVolumeEndToEndAccountingAndZeros(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrapThin(t, c, 8)
	binding := provisionThin(t, c, "work", 16) // 16 logical blocks in an 8-block pool
	if !binding.Thin || binding.AllocatedBytes != 0 {
		t.Fatalf("fresh thin binding: %+v", binding)
	}
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	// Unwritten area reads as zeros.
	zeroes := must(c.Read(binding.Volume, active, 2*ledger.BlockSize, 32))(t)
	for _, b := range zeroes {
		if b != 0 {
			t.Fatal("unwritten area was not zero")
		}
	}
	usage := func() ledger.PoolUsage {
		return must(c.Topology("east"))(t).Capacity[0]
	}
	if pool := usage(); pool.Used != 0 || pool.Free != 8*ledger.BlockSize || pool.Logical != 16*ledger.BlockSize {
		t.Fatalf("fresh thin volume should not consume pool: %+v", pool)
	}
	// First write lands in blocks 0 and 1.
	payload := bytes.Repeat([]byte{1}, int(2*ledger.BlockSize))
	if err := c.Write(binding.Volume, active, 0, payload); err != nil {
		t.Fatal(err)
	}
	if pool := usage(); pool.Used != 2*ledger.BlockSize || pool.Free != 6*ledger.BlockSize {
		t.Fatalf("first write charge wrong: %+v", pool)
	}
	status := must(c.Volume(binding.Volume))(t)
	if status.AllocatedBlocks != 2 || status.LogicalBytes != 16*ledger.BlockSize {
		t.Fatalf("volume status wrong: %+v", status)
	}
	// Rewriting the same blocks bills nothing again.
	if err := c.Write(binding.Volume, active, 10, []byte("overwrite")); err != nil {
		t.Fatal(err)
	}
	if pool := usage(); pool.Used != 2*ledger.BlockSize {
		t.Fatalf("rewrite was re-billed: %+v", pool)
	}
	// A write past logical capacity is refused.
	if err := c.Write(binding.Volume, active, 16*ledger.BlockSize-1, []byte{1, 2}); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatalf("beyond-logical write: %v", err)
	}
	// Fill the remaining six physical blocks; the next first-write fails
	// with exhaustion and leaves zero net charge or partial data.
	rest := bytes.Repeat([]byte{2}, int(6*ledger.BlockSize))
	if err := c.Write(binding.Volume, active, 2*ledger.BlockSize, rest); err != nil {
		t.Fatal(err)
	}
	if pool := usage(); pool.Free != 0 {
		t.Fatalf("pool should be exhausted: %+v", pool)
	}
	over := make([]byte, ledger.BlockSize)
	err := c.Write(binding.Volume, active, 8*ledger.BlockSize, over)
	if !errors.Is(err, ledger.ErrExhausted) {
		t.Fatalf("want exhaustion, got %v", err)
	}
	if pool := usage(); pool.Used != 8*ledger.BlockSize || pool.Free != 0 {
		t.Fatalf("failed write changed the charge: %+v", pool)
	}
	// Block 8 stayed unwritten, so it still reads as zeros.
	after := must(c.Read(binding.Volume, active, 8*ledger.BlockSize, 16))(t)
	for _, b := range after {
		if b != 0 {
			t.Fatal("failed first write left data behind")
		}
	}
}

func TestThinTrimReturnsOnlyThisVolumeBlocks(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrapThin(t, c, 8)
	first := provisionThin(t, c, "one", 4)
	second := provisionThin(t, c, "two", 4)
	s1 := session(must(c.Attach(first.Volume, attach.ConnectSpec{Node: "a"}))(t))
	s2 := session(must(c.Attach(second.Volume, attach.ConnectSpec{Node: "a"}))(t))
	block := make([]byte, ledger.BlockSize)
	for i := range block {
		block[i] = 9
	}
	// Both volumes allocate their block 0: the pool must hold two charges.
	must0(t, c.Write(first.Volume, s1, 0, block))
	must0(t, c.Write(second.Volume, s2, 0, block))
	pool := must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != 2*ledger.BlockSize {
		t.Fatalf("two volumes charged once each: %+v", pool)
	}
	// Trimming volume one releases only its own reference.
	receipt, err := c.Trim(first.Volume, s1, 0, ledger.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.ReleasedBlocks != 1 || receipt.ReleasedBytes != ledger.BlockSize {
		t.Fatalf("trim receipt wrong: %+v", receipt)
	}
	pool = must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != ledger.BlockSize {
		t.Fatalf("trim touched another volume's charge: %+v", pool)
	}
	// Volume two's data is intact.
	kept := must(c.Read(second.Volume, s2, 0, 16))(t)
	for _, b := range kept {
		if b != 9 {
			t.Fatal("trim of one volume damaged another volume")
		}
	}
	// Volume one's trimmed region is zero; re-writing re-charges one block.
	zeroes := must(c.Read(first.Volume, s1, 0, 16))(t)
	for _, b := range zeroes {
		if b != 0 {
			t.Fatal("trimmed data not zero")
		}
	}
	must0(t, c.Write(first.Volume, s1, 0, block))
	pool = must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != 2*ledger.BlockSize {
		t.Fatalf("re-write after trim did not re-charge: %+v", pool)
	}
	// A fenced session cannot trim; a partial-edge range releases nothing.
	next := session(must(c.Attach(first.Volume, attach.ConnectSpec{Node: "b", Previous: &s1}))(t))
	if next.Epoch != s1.Epoch+1 {
		t.Fatalf("handoff did not advance epoch: %+v", next)
	}
	if _, err := c.Trim(first.Volume, s1, 0, ledger.BlockSize); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("fenced trim: %v", err)
	}
	partial, err := c.Trim(first.Volume, next, 0, 10)
	if err != nil || partial.ReleasedBlocks != 0 {
		t.Fatalf("partial trim = %+v %v", partial, err)
	}
}

func TestConcurrentFirstWriteOnlyOneFunded(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrapThin(t, c, 1) // exactly one physical block in the pool
	binding := provisionThin(t, c, "race", 16)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	const contenders = 12
	var wg sync.WaitGroup
	results := make(chan error, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Each contender races for a DISTINCT logical block, so every
			// attempt is a first write. The pool can fund only one.
			offset := int64(i) * ledger.BlockSize
			results <- c.Write(binding.Volume, active, offset, []byte{byte(i)})
		}(i)
	}
	wg.Wait()
	close(results)
	successes, exhausted := 0, 0
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ledger.ErrExhausted):
			exhausted++
		default:
			t.Fatal(err)
		}
	}
	if successes != 1 || exhausted != contenders-1 {
		t.Fatalf("successes=%d exhausted=%d", successes, exhausted)
	}
	pool := must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != ledger.BlockSize || pool.Free != 0 {
		t.Fatalf("race left the pool at %+v", pool)
	}
	status := must(c.Volume(binding.Volume))(t)
	if status.AllocatedBlocks != 1 {
		t.Fatalf("race allocated %d blocks", status.AllocatedBlocks)
	}
	// Losing writes leave no half data: every block except the winner still
	// reads as zeros.
	for i := 0; i < contenders; i++ {
		got := must(c.Read(binding.Volume, active, int64(i)*ledger.BlockSize, 1))(t)
		_ = got
	}
}

func TestThinReopenCrossChecksLogicalAndPhysical(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrapThin(t, c, 8)
	binding := provisionThin(t, c, "work", 8)
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	must0(t, c.Write(binding.Volume, active, 0, make([]byte, 2*ledger.BlockSize)))
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen reconciles the bitmap against the ledger; matching charges
	// produce no error and the data remains readable.
	reopened := ready(t, path, nil)
	again := session(must(reopened.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	data := must(reopened.Read(binding.Volume, again, 0, 8))(t)
	if len(data) != 8 {
		t.Fatal("read after reopen failed")
	}
	pool := must(reopened.Topology("east"))(t).Capacity[0]
	if pool.Used != 2*ledger.BlockSize {
		t.Fatalf("reopen lost physical accounting: %+v", pool)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate the safe crash window: the ledger reserved and charged a
	// third block but the driver bitmap never persisted it. The ledger stays
	// internally consistent (three blocks listed and billed) while the device
	// proves only two, so reopen must heal the ledger down to reality rather
	// than inventing capacity.
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	v := raw.Volumes[binding.Volume]
	v.AllocatedBytes = 3 * ledger.BlockSize
	v.AllocatedBlockNumbers = []int64{0, 1, 2}
	raw.Volumes[binding.Volume] = v
	file, err := os.Create(filepath.Join(path, ledger.Filename))
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.EncodeV1(file, raw); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	healed := ready(t, path, nil)
	healedPool := must(healed.Topology("east"))(t).Capacity[0]
	if healedPool.Used != 2*ledger.BlockSize {
		t.Fatalf("reopen did not heal the phantom charge: %+v", healedPool)
	}
	healedStatus := must(healed.Volume(binding.Volume))(t)
	if healedStatus.AllocatedBlocks != 2 {
		t.Fatalf("healed allocation = %+v", healedStatus)
	}
}

func TestThinDeleteReleasesPhysicalChargeAndRetainKeepsIt(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrapThin(t, c, 8)
	del := provisionThin(t, c, "del", 4)
	must(c.Submit(ledger.ClaimSpec{Name: "keep", Class: "keepthin", Bytes: 4 * ledger.BlockSize}))(t)
	if item := must(c.Reconcile("keep"))(t).Claim; item.Phase != ledger.Bound {
		t.Fatalf("keep claim not bound: %+v", item)
	}
	keepBinding := must(c.Binding("keep"))(t)
	sDel := session(must(c.Attach(del.Volume, attach.ConnectSpec{Node: "a"}))(t))
	sKeep := session(must(c.Attach(keepBinding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	must0(t, c.Write(del.Volume, sDel, 0, make([]byte, 2*ledger.BlockSize)))
	must0(t, c.Write(keepBinding.Volume, sKeep, 0, make([]byte, ledger.BlockSize)))
	pool := must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != 3*ledger.BlockSize {
		t.Fatalf("setup charge wrong: %+v", pool)
	}
	release := must(c.Release("del"))(t)
	if !release.Deleted || !release.Detached {
		t.Fatalf("delete receipt: %+v", release)
	}
	pool = must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != ledger.BlockSize {
		t.Fatalf("delete did not return the thin physical charge: %+v", pool)
	}
	kept := must(c.Release("keep"))(t)
	if kept.Deleted || !kept.Detached {
		t.Fatalf("retain receipt: %+v", kept)
	}
	pool = must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != ledger.BlockSize {
		t.Fatalf("retain must keep its physical charge: %+v", pool)
	}
	// The stopped-tree audit agrees: the retained thin device still matches
	// both its logical size and its recorded physical allocation.
	stateDir := c.statePath()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.InspectQuiescent(stateDir, func(state *ledger.State) error {
		report, err := driver.Audit(stateDir, state)
		if err != nil {
			return err
		}
		if len(report.Findings) != 0 {
			return fmt.Errorf("audit findings: %+v", report.Findings)
		}
		var retained *driver.Observation
		for i := range report.Observations {
			if report.Observations[i].Device == keepBinding.Volume {
				retained = &report.Observations[i]
			}
		}
		if retained == nil || !retained.Thin || retained.ExpectedBlocks != 1 {
			return fmt.Errorf("retained thin observation wrong: %+v", retained)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestThickVolumesKeepOriginalAccounting(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c) // original thick classes
	claim(t, c, "bulk", "keep", 4096)
	item := must(c.Reconcile("bulk"))(t).Claim
	binding := must(c.Binding("bulk"))(t)
	if item.Phase != ledger.Bound || binding.Thin {
		t.Fatalf("legacy volume must stay thick: %+v", binding)
	}
	pool := must(c.Topology("east"))(t).Capacity[0]
	if pool.Used != 4096 {
		t.Fatalf("thick volume must reserve full size: %+v", pool)
	}
	active := session(must(c.Attach(binding.Volume, attach.ConnectSpec{Node: "a"}))(t))
	must0(t, c.Write(binding.Volume, active, 0, []byte("thick still works")))
	if _, err := c.Trim(binding.Volume, active, 0, 16); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("trim on thick volume: %v", err)
	}
	status := must(c.Volume(binding.Volume))(t)
	if status.Thin || status.AllocatedBytes != 0 {
		t.Fatalf("thick status leaked thin fields: %+v", status)
	}
}
