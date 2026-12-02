package ledger

import (
	"fmt"
	"slices"
)

// BlockRange describes the half-open span of blocks covered by a byte range.
type BlockRange struct {
	First int64
	Last  int64 // exclusive
}

// BlocksCovered maps a byte range inside a thin volume to its accounting
// blocks. An empty range covers no blocks. The caller has already verified
// that the range lies inside the logical volume.
func BlocksCovered(offset, length, logicalBytes int64) BlockRange {
	if length == 0 {
		return BlockRange{}
	}
	first := offset / BlockSize
	last := (offset + length + BlockSize - 1) / BlockSize
	max := BlocksFor(logicalBytes)
	if last > max {
		return BlockRange{}
	}
	return BlockRange{First: first, Last: last}
}

// AllocationPlan is the result of comparing a write against the blocks a
// thin volume already charges.
type AllocationPlan struct {
	// NewBlocks are blocks the write touches for the first time.
	NewBlocks []int64
	// ChargeBytes is the pool capacity the new blocks require.
	ChargeBytes int64
}

// PlanThinWrite determines which blocks a write must newly charge. Existing
// blocks are covered again for free: rewriting the same block never bills
// the pool twice.
func PlanThinWrite(allocated map[int64]struct{}, offset, length, logicalBytes int64) AllocationPlan {
	span := BlocksCovered(offset, length, logicalBytes)
	plan := AllocationPlan{}
	for block := span.First; block < span.Last; block++ {
		if _, ok := allocated[block]; ok {
			continue
		}
		plan.NewBlocks = append(plan.NewBlocks, block)
	}
	plan.ChargeBytes = int64(len(plan.NewBlocks)) * BlockSize
	return plan
}

// AllocationSet expands the compact stored block list into a lookup set.
func AllocationSet(blocks []int64) map[int64]struct{} {
	set := make(map[int64]struct{}, len(blocks))
	for _, block := range blocks {
		set[block] = struct{}{}
	}
	return set
}

// ReserveThinWrite decides and records a first-write allocation inside one
// ledger transaction, using the volume's live block list rather than an
// external snapshot. Concurrent writes to the same block therefore serialize
// here: the first transaction adds the block and charges the pool, and every
// later transaction sees it already allocated and bills nothing. A write the
// pool cannot fund is rejected as a whole, so no partial charge is recorded.
func (s *State) ReserveThinWrite(volumeID string, offset, length int64) (AllocationPlan, error) {
	v, ok := s.Volumes[volumeID]
	if !ok || !v.Thin {
		return AllocationPlan{}, fmt.Errorf("%w: volume %q is not a thin volume", ErrConflict, volumeID)
	}
	plan := PlanThinWrite(AllocationSet(v.AllocatedBlockNumbers), offset, length, v.Bytes)
	if plan.ChargeBytes == 0 {
		return plan, nil
	}
	pool, ok := s.Pools[v.Pool]
	if !ok {
		return AllocationPlan{}, fmt.Errorf("%w: pool %q for volume %q", ErrNotFound, v.Pool, volumeID)
	}
	usage, err := s.PoolUsage()
	if err != nil {
		return AllocationPlan{}, err
	}
	if plan.ChargeBytes > usage[pool.Name].Free {
		return AllocationPlan{}, fmt.Errorf("%w: pool %q has %d free bytes, thin write needs %d",
			ErrExhausted, pool.Name, usage[pool.Name].Free, plan.ChargeBytes)
	}
	if v.AllocatedBytes+plan.ChargeBytes > v.MaxAllocatedBytes() {
		return AllocationPlan{}, fmt.Errorf("%w: thin write would exceed logical capacity of %q", ErrInvalid, volumeID)
	}
	v.AllocatedBytes += plan.ChargeBytes
	// Build a fresh slice rather than appending to the cloned backing
	// array, which is shared with the pre-transaction state.
	v.AllocatedBlockNumbers = append(slices.Clone(v.AllocatedBlockNumbers), plan.NewBlocks...)
	slices.Sort(v.AllocatedBlockNumbers)
	s.Volumes[volumeID] = v
	return plan, nil
}

// RefundThinWrite reverses a reservation whose physical allocation could not
// be made durable. The matching blocks are removed from the block list and
// the charge returns to the pool, so a failed write nets zero pool bytes.
func (s *State) RefundThinWrite(volumeID string, plan AllocationPlan) {
	v, ok := s.Volumes[volumeID]
	if !ok || !v.Thin || plan.ChargeBytes == 0 {
		return
	}
	drop := AllocationSet(plan.NewBlocks)
	kept := make([]int64, 0, len(v.AllocatedBlockNumbers))
	for _, block := range v.AllocatedBlockNumbers {
		if _, dropIt := drop[block]; !dropIt {
			kept = append(kept, block)
		}
	}
	v.AllocatedBlockNumbers = kept
	v.AllocatedBytes -= plan.ChargeBytes
	if v.AllocatedBytes < 0 {
		v.AllocatedBytes = 0
	}
	s.Volumes[volumeID] = v
}

// TrimPlan selects the blocks a TRIM range may release: only blocks fully
// contained in [offset, offset+length) and currently charged. Partially
// covered blocks keep their data and their charge.
func TrimPlan(allocated map[int64]struct{}, offset, length, logicalBytes int64) ([]int64, int64) {
	if length == 0 {
		return nil, 0
	}
	first := (offset + BlockSize - 1) / BlockSize
	end := (offset + length) / BlockSize
	max := BlocksFor(logicalBytes)
	if end > max {
		end = max
	}
	var released []int64
	for block := first; block < end; block++ {
		if _, ok := allocated[block]; ok {
			released = append(released, block)
		}
	}
	return released, int64(len(released)) * BlockSize
}

// ReleaseThinBlocks returns pool capacity for blocks a TRIM proved this
// volume no longer references, updating both the charge and the block list.
func (s *State) ReleaseThinBlocks(volumeID string, released []int64) error {
	v, ok := s.Volumes[volumeID]
	if !ok || !v.Thin {
		return fmt.Errorf("%w: volume %q is not a thin volume", ErrConflict, volumeID)
	}
	bytes := int64(len(released)) * BlockSize
	if bytes < 0 || bytes > v.AllocatedBytes {
		return fmt.Errorf("%w: invalid trim release of %d bytes for %q", ErrInvalid, bytes, volumeID)
	}
	drop := AllocationSet(released)
	kept := make([]int64, 0, len(v.AllocatedBlockNumbers))
	for _, block := range v.AllocatedBlockNumbers {
		if _, dropIt := drop[block]; !dropIt {
			kept = append(kept, block)
		}
	}
	v.AllocatedBlockNumbers = kept
	v.AllocatedBytes -= bytes
	s.Volumes[volumeID] = v
	return nil
}

// ReconcileThinAllocation forces the ledger charge of a thin volume to match
// the physically observed allocation. It only ever removes capacity that
// vanished without a recorded refund (crash windows), never invents capacity
// for blocks the device cannot prove. A physical allocation exceeding the
// ledger charge is reported rather than silently accepted.
func (s *State) ReconcileThinAllocation(volumeID string, physicalBlocks []int64) (int64, error) {
	v, ok := s.Volumes[volumeID]
	if !ok {
		return 0, fmt.Errorf("%w: volume %q", ErrNotFound, volumeID)
	}
	if !v.Thin {
		return 0, nil
	}
	physicalSet := AllocationSet(physicalBlocks)
	physical := int64(len(physicalSet)) * BlockSize
	if physical > v.MaxAllocatedBytes() {
		return 0, fmt.Errorf("%w: physical allocation of %q exceeds its logical size", ErrConflict, volumeID)
	}
	switch {
	case physical > v.AllocatedBytes:
		return physical, fmt.Errorf("%w: thin volume %q charges %d bytes but the device holds %d",
			ErrConflict, volumeID, v.AllocatedBytes, physical)
	case physical == v.AllocatedBytes:
		return 0, nil
	default:
		delta := v.AllocatedBytes - physical
		v.AllocatedBytes = physical
		v.AllocatedBlockNumbers = slices.Clone(physicalBlocks)
		slices.Sort(v.AllocatedBlockNumbers)
		s.Volumes[volumeID] = v
		return delta, nil
	}
}
