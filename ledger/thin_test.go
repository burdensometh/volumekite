package ledger

import (
	"errors"
	"fmt"
	"testing"
)

func TestBlockMath(t *testing.T) {
	cases := []struct {
		size   int64
		blocks int64
	}{
		{1, 1}, {BlockSize, 1}, {BlockSize + 1, 2}, {3 * BlockSize, 3},
	}
	for _, tc := range cases {
		if got := BlocksFor(tc.size); got != tc.blocks {
			t.Fatalf("BlocksFor(%d) = %d, want %d", tc.size, got, tc.blocks)
		}
	}
	span := BlocksCovered(BlockSize-1, 2, 4*BlockSize)
	if span.First != 0 || span.Last != 2 {
		t.Fatalf("cross-boundary span = %+v", span)
	}
	if got := BlocksCovered(10, 0, 100); got != (BlockRange{}) {
		t.Fatalf("empty range covered blocks: %+v", got)
	}
	// A valid partial write inside the final block maps to that block only.
	final := BlocksCovered(2*BlockSize+100, BlockSize-100, 3*BlockSize)
	if final.First != 2 || final.Last != 3 {
		t.Fatalf("final-block span = %+v", final)
	}
}

func newThinState(t *testing.T, poolBytes int64) *State {
	t.Helper()
	s := NewState()
	s.Nodes["n1"] = Node{Name: "n1", Zone: "east"}
	s.Pools["p1"] = Pool{Name: "p1", Zone: "east", Bytes: poolBytes}
	s.Classes["thin"] = StorageClass{Name: "thin", Mode: WaitForConsumer, Reclaim: Delete, Provision: true, Thin: true}
	s.Classes["thick"] = StorageClass{Name: "thick", Mode: Immediate, Reclaim: Delete, Provision: true}
	return s
}

func addThinVolume(s *State, id string, logical, allocated int64) {
	s.Sequence++
	claimName := "c-" + id
	s.Claims[claimName] = Claim{
		ClaimSpec: ClaimSpec{Name: claimName, Class: "thin", Bytes: logical},
		Serial:    s.Sequence, Revision: 1, Phase: Bound, Volume: id,
	}
	blockCount := AllocatedBlocks(allocated)
	blockNumbers := make([]int64, 0, blockCount)
	for i := int64(0); i < blockCount; i++ {
		blockNumbers = append(blockNumbers, i)
	}
	v := Volume{
		ID: id, Class: "thin", Pool: "p1", Zone: "east", Bytes: logical,
		Source: Dynamic, Reclaim: Delete, Phase: Allocated, Claim: claimName,
		Device: id, CreateKey: "create-" + id, Thin: true, AllocatedBytes: allocated,
		AllocatedBlockNumbers: blockNumbers,
	}
	s.Volumes[id] = v
	s.DeviceReceipts[v.CreateKey] = DeviceReceipt{Key: v.CreateKey, Action: "Create", Device: id, Bytes: logical}
	s.Bindings[claimName] = BindingReceipt{
		Claim: claimName, Volume: id, Device: id, Pool: "p1", Zone: "east",
		Bytes: logical, Source: Dynamic, CreateKey: v.CreateKey,
		Revision: 1, Thin: true, AllocatedBytes: allocated,
	}
}

func TestThinPoolUsagePhysicalVsLogical(t *testing.T) {
	s := newThinState(t, 4*BlockSize)
	// A thin volume logically declares 16 blocks but holds only 2.
	addThinVolume(s, "d-1", 16*BlockSize, 2*BlockSize)
	usage, err := s.PoolUsage()
	if err != nil {
		t.Fatal(err)
	}
	pool := usage["p1"]
	if pool.Used != 2*BlockSize || pool.Free != 2*BlockSize {
		t.Fatalf("physical accounting wrong: %+v", pool)
	}
	if pool.Logical != 16*BlockSize {
		t.Fatalf("logical oversubscription not reported: %+v", pool)
	}
	if err := s.validateVolumes(); err != nil {
		t.Fatal(err)
	}
}

func TestThinReservationChargesNoPhysicalCapacity(t *testing.T) {
	s := newThinState(t, BlockSize)
	s.Sequence++
	s.Reservations["c-9"] = Reservation{
		Key: "create-d-9", Claim: "c-9", Volume: "d-9",
		Class: "thin", Pool: "p1", Zone: "east", Bytes: 8 * BlockSize,
		Reclaim: Delete, Thin: true,
	}
	usage, err := s.PoolUsage()
	if err != nil {
		t.Fatal(err)
	}
	pool := usage["p1"]
	if pool.Reserved != 0 || pool.Free != BlockSize {
		t.Fatalf("thin reservation must hold no physical bytes: %+v", pool)
	}
	if pool.Logical != 8*BlockSize {
		t.Fatalf("logical size missing: %+v", pool)
	}
}

func TestChargeAndRefundThinWrite(t *testing.T) {
	s := newThinState(t, 2*BlockSize)
	addThinVolume(s, "d-1", 8*BlockSize, 0)
	plan, err := s.ReserveThinWrite("d-1", 0, 2*BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.NewBlocks) != 2 || plan.ChargeBytes != 2*BlockSize {
		t.Fatalf("reserve plan = %+v", plan)
	}
	if s.Volumes["d-1"].AllocatedBytes != 2*BlockSize || len(s.Volumes["d-1"].AllocatedBlockNumbers) != 2 {
		t.Fatal("charge not recorded with block list")
	}
	// Pool is now empty: a further block must be refused outright and the
	// existing block list must be untouched.
	if _, err := s.ReserveThinWrite("d-1", 2*BlockSize, BlockSize); !errors.Is(err, ErrExhausted) {
		t.Fatalf("want exhaustion, got %v", err)
	}
	if s.Volumes["d-1"].AllocatedBytes != 2*BlockSize || len(s.Volumes["d-1"].AllocatedBlockNumbers) != 2 {
		t.Fatal("refused write moved the charge")
	}
	// A refund after a failed physical write returns to zero net charge.
	s.RefundThinWrite("d-1", plan)
	if s.Volumes["d-1"].AllocatedBytes != 0 || len(s.Volumes["d-1"].AllocatedBlockNumbers) != 0 {
		t.Fatal("refund did not release the charge and block list")
	}
	usage, _ := s.PoolUsage()
	if usage["p1"].Free != 2*BlockSize {
		t.Fatalf("pool not restored: %+v", usage["p1"])
	}
}

func TestReserveThinWriteSerializesSameBlockInOneState(t *testing.T) {
	s := newThinState(t, 4*BlockSize)
	addThinVolume(s, "d-1", 8*BlockSize, 0)
	first, err := s.ReserveThinWrite("d-1", 0, BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	// A second reservation against the now-live state sees the block funded.
	second, err := s.ReserveThinWrite("d-1", 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.NewBlocks) != 0 || second.ChargeBytes != 0 {
		t.Fatalf("same block billed twice: %+v", second)
	}
	if len(first.NewBlocks) != 1 || first.NewBlocks[0] != 0 {
		t.Fatalf("first reservation = %+v", first)
	}
}

func TestRewriteSameBlockBillsOnce(t *testing.T) {
	allocated := AllocationSet([]int64{2})
	plan := PlanThinWrite(allocated, 2*BlockSize+10, 100, 8*BlockSize)
	if len(plan.NewBlocks) != 0 || plan.ChargeBytes != 0 {
		t.Fatalf("rewriting an allocated block was billed: %+v", plan)
	}
	// A write straddling blocks 2 and 3 bills only the new block 3.
	plan = PlanThinWrite(allocated, 2*BlockSize+10, BlockSize, 8*BlockSize)
	if len(plan.NewBlocks) != 1 || plan.NewBlocks[0] != 3 || plan.ChargeBytes != BlockSize {
		t.Fatalf("partial new-block plan wrong: %+v", plan)
	}
}

func TestTrimReleasesOnlyFullyCoveredReferencedBlocks(t *testing.T) {
	allocated := AllocationSet([]int64{1, 2, 3})
	// Aligned two-block range [BlockSize, 3*BlockSize) fully covers blocks
	// 1 and 2; block 3 is outside it. Partial-edge blocks would be skipped.
	released, bytes := TrimPlan(allocated, BlockSize, 2*BlockSize, 16*BlockSize)
	if len(released) != 2 || released[0] != 1 || released[1] != 2 || bytes != 2*BlockSize {
		t.Fatalf("trim plan = %v / %d", released, bytes)
	}
	// An unaligned range starts inside block 1 and ends inside block 3:
	// only block 2 is fully interior and releasable.
	released, bytes = TrimPlan(allocated, BlockSize+5, 2*BlockSize-5, 16*BlockSize)
	if len(released) != 1 || released[0] != 2 || bytes != BlockSize {
		t.Fatalf("partial-edge trim plan = %v / %d", released, bytes)
	}
	if err := NewState().ReleaseThinBlocks("d-x", []int64{0}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict for unknown volume, got %v", err)
	}
	s := newThinState(t, 4*BlockSize)
	addThinVolume(s, "d-1", 16*BlockSize, 3*BlockSize)
	v0 := s.Volumes["d-1"]
	v0.AllocatedBlockNumbers = append(v0.AllocatedBlockNumbers, 0, 1, 2)
	s.Volumes["d-1"] = v0
	if err := s.ReleaseThinBlocks("d-1", []int64{1}); err != nil {
		t.Fatal(err)
	}
	if s.Volumes["d-1"].AllocatedBytes != 2*BlockSize {
		t.Fatal("trim did not release exactly one block")
	}
	if err := s.ReleaseThinBlocks("d-1", []int64{4, 5, 9}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("over-release must be invalid, got %v", err)
	}
}

func TestReconcileThinAllocationHealsSafeSideOnly(t *testing.T) {
	s := newThinState(t, 4*BlockSize)
	addThinVolume(s, "d-1", 8*BlockSize, 3*BlockSize)
	v0 := s.Volumes["d-1"]
	v0.AllocatedBlockNumbers = append(v0.AllocatedBlockNumbers, 0, 1, 2)
	s.Volumes["d-1"] = v0
	// Device proves only one block: ledger is ahead after a crashed write,
	// which is the healable direction.
	delta, err := s.ReconcileThinAllocation("d-1", []int64{0})
	if err != nil || delta != 2*BlockSize {
		t.Fatalf("heal delta=%d err=%v", delta, err)
	}
	if s.Volumes["d-1"].AllocatedBytes != BlockSize ||
		len(s.Volumes["d-1"].AllocatedBlockNumbers) != 1 {
		t.Fatal("charge not reconciled to the physical truth")
	}
	// Device holding more than the ledger charges can never happen under
	// reserve-before-write and must be a hard conflict.
	if _, err := s.ReconcileThinAllocation("d-1", []int64{0, 4}); !errors.Is(err, ErrConflict) {
		t.Fatalf("want conflict for uncharged device blocks, got %v", err)
	}
}

func TestThinValidationRejectsBadAllocations(t *testing.T) {
	s := newThinState(t, 4*BlockSize)
	addThinVolume(s, "d-1", 2*BlockSize, 0)
	v := s.Volumes["d-1"]
	v.AllocatedBytes = 3 * BlockSize // exceeds logical size
	v.AllocatedBlockNumbers = []int64{0, 1, 2}
	s.Volumes["d-1"] = v
	if err := s.validateVolumes(); err == nil {
		t.Fatal("accepted allocation beyond logical capacity")
	}
	v = s.Volumes["d-1"]
	v.AllocatedBytes = 12 // not block aligned, block list intentionally mismatched
	s.Volumes["d-1"] = v
	if err := s.validateVolumes(); err == nil {
		t.Fatal("accepted unaligned allocation")
	}
	// Thick volumes must never carry a thin charge.
	s2 := newThinState(t, 4*BlockSize)
	s2.Sequence++
	s2.Claims["c-8"] = Claim{
		ClaimSpec: ClaimSpec{Name: "c-8", Class: "thick", Bytes: BlockSize},
		Serial:    s2.Sequence, Phase: Bound, Volume: "d-8",
	}
	thick := Volume{
		ID: "d-8", Class: "thick", Pool: "p1", Zone: "east", Bytes: BlockSize,
		Source: Dynamic, Reclaim: Delete, Phase: Allocated, Claim: "c-8",
		Device: "d-8", CreateKey: "create-d-8", AllocatedBytes: BlockSize,
	}
	s2.Volumes["d-8"] = thick
	s2.DeviceReceipts[thick.CreateKey] = DeviceReceipt{Key: thick.CreateKey, Action: "Create", Device: "d-8", Bytes: BlockSize}
	if err := s2.validateVolumes(); err == nil {
		t.Fatal("accepted thin charge on a thick volume")
	}
}

func ExampleBlocksFor() {
	fmt.Println(BlocksFor(BlockSize + 1))
	// Output: 2
}
