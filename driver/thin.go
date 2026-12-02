package driver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"volumekite/ledger"
)

// AllocatedBlocks returns the block numbers a thin device currently charges.
func (d *Local) AllocatedBlocks(id string) ([]int64, error) {
	dir, err := d.checkedPath(id)
	if err != nil {
		return nil, err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	layout, err := d.describe(dir, id)
	if err != nil {
		return nil, err
	}
	if !layout.Thin {
		return nil, nil
	}
	a, err := d.loadAllocation(dir, layout)
	if err != nil {
		return nil, err
	}
	return a.List(), nil
}

// ThinWrite is the serialized first-write path for a thin device. The
// per-device statLock makes two concurrent first writes to the same block
// race-free: the loser sees the block already allocated and bills nothing.
// On any failure the in-memory and persisted bitmap stay at their pre-write
// frontier, so the caller's ledger refund leaves the pool exactly as it was.
func (d *Local) ThinWrite(id string, access Access, offset int64, data []byte) (ThinWriteResult, error) {
	dir, err := d.checkedPath(id)
	if err != nil {
		return ThinWriteResult{}, err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	layout, err := d.authorize(dir, id, access)
	if err != nil {
		return ThinWriteResult{}, err
	}
	if !layout.Thin {
		return ThinWriteResult{}, fmt.Errorf("%w: device %q is not thin-provisioned", ledger.ErrConflict, id)
	}
	if offset < 0 || offset > layout.Bytes || int64(len(data)) > layout.Bytes-offset {
		return ThinWriteResult{}, fmt.Errorf("%w: write exceeds device layout", ledger.ErrInvalid)
	}
	a, err := d.loadAllocation(dir, layout)
	if err != nil {
		return ThinWriteResult{}, err
	}
	span := ledger.BlocksCovered(offset, int64(len(data)), layout.Bytes)
	newBlocks := a.markNew(span)
	result := ThinWriteResult{AllocatedBlocks: a.List(), NewBlocks: newBlocks}
	if err := ledger.Checkpoint(d.hook, "driver.before.write"); err != nil {
		a.rollback(newBlocks)
		return ThinWriteResult{}, err
	}
	if len(data) != 0 {
		if err := writeData(filepath.Join(dir, dataFile), offset, data); err != nil {
			a.rollback(newBlocks)
			return ThinWriteResult{}, err
		}
	}
	if err := d.persistAllocation(dir, layout, a); err != nil {
		a.rollback(newBlocks)
		return ThinWriteResult{}, err
	}
	d.thinWrites.Add(1)
	d.writes.Add(1)
	d.bytesWritten.Add(uint64(len(data)))
	result.AllocatedBlocks = a.List()
	return result, ledger.Checkpoint(d.hook, "driver.after.write")
}

// Trim releases whole blocks fully inside the requested range. Partial end
// blocks keep both their bytes and their pool charge. The data file is
// punched so the freed extents return to the host filesystem; a filesystem
// without hole punching keeps the zeros but the bitmap still releases this
// volume's reference, which is what pool accounting bills.
func (d *Local) Trim(id string, access Access, offset, length int64) (TrimResult, error) {
	dir, err := d.checkedPath(id)
	if err != nil {
		return TrimResult{}, err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	layout, err := d.authorize(dir, id, access)
	if err != nil {
		return TrimResult{}, err
	}
	if !layout.Thin {
		return TrimResult{}, fmt.Errorf("%w: device %q is not thin-provisioned", ledger.ErrConflict, id)
	}
	if offset < 0 || length < 0 || offset > layout.Bytes || length > layout.Bytes-offset {
		return TrimResult{}, fmt.Errorf("%w: trim exceeds device layout", ledger.ErrInvalid)
	}
	a, err := d.loadAllocation(dir, layout)
	if err != nil {
		return TrimResult{}, err
	}
	first := (offset + ledger.BlockSize - 1) / ledger.BlockSize
	end := (offset + length) / ledger.BlockSize
	var released []int64
	for block := first; block < end; block++ {
		if a.has(block) {
			released = append(released, block)
		}
	}
	if len(released) == 0 {
		return TrimResult{}, nil
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.trim"); err != nil {
		return TrimResult{}, err
	}
	if err := punchHoles(filepath.Join(dir, dataFile), released); err != nil {
		return TrimResult{}, err
	}
	a.release(released)
	if err := d.persistAllocation(dir, layout, a); err != nil {
		// The hole is durable but the bitmap rewrite failed; reload from the
		// stale bitmap on next access would over-charge, so drop the cache
		// and surface the error rather than pretending the trim committed.
		d.dropAllocation(id)
		return TrimResult{}, err
	}
	d.trims.Add(1)
	return TrimResult{ReleasedBlocks: released}, ledger.Checkpoint(d.hook, "driver.after.trim")
}

func punchHoles(path string, blocks []int64) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	zeroMode := false
	for _, block := range blocks {
		start := block * ledger.BlockSize
		if zeroMode {
			if err := zeroFallback(file, start); err != nil {
				return err
			}
			continue
		}
		const flags = fallocPunchHole | fallocKeepSize
		if err := syscall.Fallocate(int(file.Fd()), flags, start, ledger.BlockSize); err != nil {
			if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EOPNOTSUPP) {
				zeroMode = true
				if err := zeroFallback(file, start); err != nil {
					return err
				}
				continue
			}
			return err
		}
	}
	return file.Sync()
}

// zeroFallback is used on filesystems that cannot punch holes: overwrite the
// extent with explicit zeros so reads still observe deallocated data. The
// bitmap remains the source of truth for pool charges.
func zeroFallback(file *os.File, start int64) error {
	zero := make([]byte, ledger.BlockSize)
	if _, err := file.WriteAt(zero, start); err != nil {
		return err
	}
	return file.Sync()
}
