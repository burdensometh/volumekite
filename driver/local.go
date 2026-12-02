package driver

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"volumekite/ledger"
)

const (
	DevicesDirectory = "devices"
	layoutFile       = "layout.json"
	dataFile         = "data.bin"
	markerFile       = "attachment.json"
	bitmapFile       = "allocation.bitmap"
)

type Local struct {
	directory    string
	hook         ledger.Hook
	locks        [64]sync.Mutex
	bitmaps      sync.Map // device ID -> *allocation
	descriptions atomic.Uint64
	reads        atomic.Uint64
	writes       atomic.Uint64
	bytesRead    atomic.Uint64
	bytesWritten atomic.Uint64
	thinWrites   atomic.Uint64
	trims        atomic.Uint64
}

var _ Device = (*Local)(nil)

func Open(directory string, hook ledger.Hook) (*Local, error) {
	path := filepath.Join(directory, DevicesDirectory)
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: devices path must be a directory", ledger.ErrInvalid)
	}
	return &Local{directory: path, hook: hook}, nil
}

func (d *Local) statLock(id string) *sync.Mutex {
	var hash uint32 = 2166136261
	for i := 0; i < len(id); i++ {
		hash ^= uint32(id[i])
		hash *= 16777619
	}
	return &d.locks[hash%uint32(len(d.locks))]
}

func (d *Local) checkedPath(id string) (string, error) {
	if !ledger.ValidDeviceID(id) {
		return "", fmt.Errorf("%w: invalid device %q", ledger.ErrInvalid, id)
	}
	return filepath.Join(d.directory, id), nil
}

func (d *Local) Stats() Stats {
	return Stats{
		Descriptions: d.descriptions.Load(),
		Reads:        d.reads.Load(),
		Writes:       d.writes.Load(),
		BytesRead:    d.bytesRead.Load(),
		BytesWritten: d.bytesWritten.Load(),
		ThinWrites:   d.thinWrites.Load(),
		Trims:        d.trims.Load(),
	}
}

func (d *Local) Describe(id string) (Layout, error) {
	dir, err := d.checkedPath(id)
	if err != nil {
		return Layout{}, err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	return d.describe(dir, id)
}

func (d *Local) describe(dir, id string) (Layout, error) {
	d.descriptions.Add(1)
	info, err := os.Lstat(dir)
	if err != nil {
		return Layout{}, err
	}
	if !info.IsDir() {
		return Layout{}, fmt.Errorf("%w: device %q is not a directory", ledger.ErrConflict, id)
	}
	var layout Layout
	if err := readJSON(filepath.Join(dir, layoutFile), &layout); err != nil {
		return Layout{}, err
	}
	if layout.ID != id || !ledger.ValidBytes(layout.Bytes) {
		return Layout{}, fmt.Errorf("%w: invalid layout for %q", ledger.ErrConflict, id)
	}
	info, err = os.Lstat(filepath.Join(dir, dataFile))
	if err != nil {
		return Layout{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != layout.Bytes {
		return Layout{}, fmt.Errorf("%w: data file for %q disagrees with its layout", ledger.ErrConflict, id)
	}
	if layout.Thin {
		if _, err := d.loadAllocation(dir, layout); err != nil {
			return Layout{}, err
		}
	} else if _, err := os.Lstat(filepath.Join(dir, bitmapFile)); !errors.Is(err, fs.ErrNotExist) {
		if err != nil {
			return Layout{}, err
		}
		return Layout{}, fmt.Errorf("%w: thick device %q must not carry an allocation bitmap", ledger.ErrConflict, id)
	}
	return layout, nil
}

func (d *Local) Inventory() ([]FileInfo, error) {
	entries, err := os.ReadDir(d.directory)
	if err != nil {
		return nil, err
	}
	result := make([]FileInfo, 0, len(entries))
	for _, entry := range entries {
		id := entry.Name()
		if !ledger.ValidDeviceID(id) {
			continue
		}
		item, err := d.inspect(id)
		if err != nil {
			return nil, fmt.Errorf("device %s: %w", id, err)
		}
		result = append(result, item)
	}
	slices.SortFunc(result, func(left, right FileInfo) int {
		if left.Layout.ID < right.Layout.ID {
			return -1
		}
		if left.Layout.ID > right.Layout.ID {
			return 1
		}
		return 0
	})
	return result, nil
}

func (d *Local) inspect(id string) (FileInfo, error) {
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	path := filepath.Join(d.directory, id)
	layout, err := d.describe(path, id)
	if err != nil {
		return FileInfo{}, err
	}
	marker, err := accessMarker(path)
	if err != nil {
		return FileInfo{}, err
	}
	item := FileInfo{Layout: layout, Access: marker}
	if layout.Thin {
		blocks, err := d.loadAllocation(path, layout)
		if err != nil {
			return FileInfo{}, err
		}
		item.Allocated = blocks.List()
	}
	return item, nil
}

func readJSON(path string, dest any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > 65536 {
		return fmt.Errorf("%w: invalid device metadata %s", ledger.ErrConflict, filepath.Base(path))
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	decoder := json.NewDecoder(f)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: trailing device metadata", ledger.ErrConflict)
	}
	return nil
}

func writeJSON(directory, name string, value any) error {
	tmp, err := os.CreateTemp(directory, ".metadata-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err := json.NewEncoder(tmp).Encode(value); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(directory, name)); err != nil {
		return err
	}
	return syncDir(directory)
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
