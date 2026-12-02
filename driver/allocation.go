package driver

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"volumekite/ledger"
)

// allocation is the driver-side truth about which blocks of a thin device
// physically consume pool capacity. The on-disk bitmap is one bit per block,
// little-endian bit order, matching the bit numbers used by the ledger.
type allocation struct {
	mu     sync.Mutex
	blocks map[int64]struct{}
	cap    int64 // total blocks of the logical device
}

func newAllocation(capacityBlocks int64) *allocation {
	return &allocation{blocks: map[int64]struct{}{}, cap: capacityBlocks}
}

func (a *allocation) List() []int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]int64, 0, len(a.blocks))
	for block := range a.blocks {
		out = append(out, block)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// markNew returns the input blocks that were not already allocated.
func (a *allocation) markNew(span ledger.BlockRange) []int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	var fresh []int64
	for block := span.First; block < span.Last; block++ {
		if block < 0 || block >= a.cap {
			continue
		}
		if _, ok := a.blocks[block]; ok {
			continue
		}
		a.blocks[block] = struct{}{}
		fresh = append(fresh, block)
	}
	return fresh
}

func (a *allocation) rollback(blocks []int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, block := range blocks {
		delete(a.blocks, block)
	}
}

func (a *allocation) release(blocks []int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, block := range blocks {
		delete(a.blocks, block)
	}
}

func (a *allocation) has(block int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.blocks[block]
	return ok
}

func encodeBitmap(set map[int64]struct{}, capacityBlocks int64) []byte {
	bytes := (capacityBlocks + 7) / 8
	raw := make([]byte, bytes)
	for block := range set {
		if block < 0 || block >= capacityBlocks {
			continue
		}
		raw[block/8] |= 1 << uint(block%8)
	}
	return raw
}

func decodeBitmap(raw []byte, capacityBlocks int64) (map[int64]struct{}, error) {
	expected := (capacityBlocks + 7) / 8
	if int64(len(raw)) != expected {
		return nil, fmt.Errorf("%w: allocation bitmap has %d bytes, expected %d",
			ledger.ErrConflict, len(raw), expected)
	}
	set := make(map[int64]struct{})
	for index, value := range raw {
		for bit := 0; bit < 8; bit++ {
			if value&(1<<uint(bit)) == 0 {
				continue
			}
			block := int64(index*8 + bit)
			if block >= capacityBlocks {
				return nil, fmt.Errorf("%w: allocation bitmap references block %d beyond the device",
					ledger.ErrConflict, block)
			}
			set[block] = struct{}{}
		}
	}
	return set, nil
}

// loadAllocation returns the cached allocation for a device, reading and
// validating the persisted bitmap on first use after an open.
func (d *Local) loadAllocation(dir string, layout Layout) (*allocation, error) {
	if cached, ok := d.bitmaps.Load(layout.ID); ok {
		return cached.(*allocation), nil
	}
	capacityBlocks := ledger.BlocksFor(layout.Bytes)
	a := newAllocation(capacityBlocks)
	raw, err := os.ReadFile(filepath.Join(dir, bitmapFile))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err == nil {
		set, err := decodeBitmap(raw, capacityBlocks)
		if err != nil {
			return nil, err
		}
		a.blocks = set
	}
	actual, _ := d.bitmaps.LoadOrStore(layout.ID, a)
	return actual.(*allocation), nil
}

// persistAllocation writes the bitmap atomically next to the data file.
func (d *Local) persistAllocation(dir string, layout Layout, a *allocation) error {
	a.mu.Lock()
	raw := encodeBitmap(a.blocks, a.cap)
	a.mu.Unlock()
	tmp, err := os.CreateTemp(dir, ".bitmap-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, bitmapFile)); err != nil {
		return err
	}
	return syncDir(dir)
}

func (d *Local) dropAllocation(id string) {
	d.bitmaps.Delete(id)
}
