package driver

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"volumekite/ledger"
)

func (d *Local) Create(req CreateRequest) (ledger.DeviceReceipt, error) {
	id := req.Layout.ID
	dir, err := d.checkedPath(id)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || !ledger.ValidBytes(req.Layout.Bytes) {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid create request", ledger.ErrInvalid)
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	receipt := ledger.DeviceReceipt{Key: req.Key, Action: "Create", Device: id, Bytes: req.Layout.Bytes}
	_, err = os.Lstat(dir)
	switch {
	case err == nil:
		current, err := d.describe(dir, id)
		if err != nil {
			return ledger.DeviceReceipt{}, err
		}
		if current != req.Layout {
			return ledger.DeviceReceipt{}, fmt.Errorf("%w: device %q already has a different layout", ledger.ErrConflict, id)
		}
		return receipt, syncDir(d.directory)
	case !errors.Is(err, fs.ErrNotExist):
		return ledger.DeviceReceipt{}, err
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.create"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if err := d.createFiles(dir, req.Layout); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return receipt, ledger.Checkpoint(d.hook, "driver.after.create")
}

func (d *Local) createFiles(dir string, layout Layout) error {
	stage := filepath.Join(d.directory, ".creating-"+layout.ID)
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := createData(filepath.Join(stage, dataFile), layout.Bytes); err != nil {
		return err
	}
	if err := writeJSON(stage, layoutFile, layout); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	return syncDir(d.directory)
}

func createData(path string, length int64) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := f.Truncate(length); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

const cloneChunkBytes = 1 << 20

func (d *Local) Clone(req CloneRequest) (ledger.DeviceReceipt, error) {
	layout := req.Layout
	dir, err := d.checkedPath(layout.ID)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	sourceDir, err := d.checkedPath(req.Source)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || req.Source == "" || req.Source == layout.ID || !ledger.ValidBytes(layout.Bytes) {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid clone request", ledger.ErrInvalid)
	}
	d.cloneLock(layout.ID, req.Source)
	defer d.cloneUnlock(layout.ID, req.Source)
	receipt := ledger.DeviceReceipt{Key: req.Key, Action: "Clone", Device: layout.ID, Bytes: layout.Bytes, Source: req.Source}
	source, err := d.describe(sourceDir, req.Source)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if source.Bytes != layout.Bytes {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: clone source %q holds %d bytes, target needs %d", ledger.ErrConflict, req.Source, source.Bytes, layout.Bytes)
	}
	if _, err := os.Lstat(dir); err == nil {
		existing, err := d.describe(dir, layout.ID)
		if err != nil {
			return ledger.DeviceReceipt{}, err
		}
		if existing != layout {
			return ledger.DeviceReceipt{}, fmt.Errorf("%w: clone target %q already has a different layout", ledger.ErrConflict, layout.ID)
		}
		// A completed target is only accepted once its staged copy was made
		// durable; a leftover staging directory otherwise means the copy
		// never finished.
		if stale := filepath.Join(d.directory, ".cloning-"+layout.ID); pathExists(stale) {
			return ledger.DeviceReceipt{}, fmt.Errorf("%w: interrupted clone of %q needs cleanup", ledger.ErrConflict, layout.ID)
		}
		return receipt, syncDir(d.directory)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return ledger.DeviceReceipt{}, err
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.clone"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if err := d.cloneFiles(sourceDir, dir, layout); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return receipt, ledger.Checkpoint(d.hook, "driver.after.clone")
}

func (d *Local) cloneFiles(sourceDir, targetDir string, layout Layout) error {
	stage := filepath.Join(d.directory, ".cloning-"+layout.ID)
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	if err := copyData(filepath.Join(sourceDir, dataFile), filepath.Join(stage, dataFile), layout.Bytes); err != nil {
		os.RemoveAll(stage)
		return err
	}
	if err := writeJSON(stage, layoutFile, layout); err != nil {
		os.RemoveAll(stage)
		return err
	}
	if err := os.Rename(stage, targetDir); err != nil {
		os.RemoveAll(stage)
		return err
	}
	return syncDir(d.directory)
}

func copyData(source, target string, bytes int64) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	// Grow the target to the full layout before copying so a sparse source
	// with trailing holes still yields a complete sparse target.
	if err := out.Truncate(bytes); err != nil {
		out.Close()
		return err
	}
	buffer := make([]byte, cloneChunkBytes)
	for offset := int64(0); offset < bytes; {
		want := min(int64(len(buffer)), bytes-offset)
		chunk := buffer[:want]
		if _, err := in.ReadAt(chunk, offset); err != nil && !errors.Is(err, io.EOF) {
			out.Close()
			return err
		}
		if _, err := out.WriteAt(chunk, offset); err != nil {
			out.Close()
			return err
		}
		offset += want
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func (d *Local) cloneLock(first, second string) {
	a, b := d.statLockIndex(first), d.statLockIndex(second)
	if a > b {
		a, b = b, a
	}
	d.locks[a].Lock()
	if a != b {
		d.locks[b].Lock()
	}
}

func (d *Local) cloneUnlock(first, second string) {
	a, b := d.statLockIndex(first), d.statLockIndex(second)
	if a > b {
		a, b = b, a
	}
	if a != b {
		d.locks[b].Unlock()
	}
	d.locks[a].Unlock()
}

func pathExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func (d *Local) Delete(req DeleteRequest) (ledger.DeviceReceipt, error) {
	path, err := d.checkedPath(req.Device)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: missing delete key", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Device)
	mu.Lock()
	defer mu.Unlock()
	if err := ledger.Checkpoint(d.hook, "driver.before.delete"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if err := d.deleteFiles(path, req.Device); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	receipt := ledger.DeviceReceipt{Key: req.Key, Action: "Delete", Device: req.Device}
	return receipt, ledger.Checkpoint(d.hook, "driver.after.delete")
}

func (d *Local) deleteFiles(dir, id string) error {
	trash := filepath.Join(d.directory, ".deleting-"+id)
	_, err := os.Lstat(dir)
	if err == nil {
		if _, err := d.describe(dir, id); err != nil {
			return err
		}
		access, err := accessMarker(dir)
		if err != nil {
			return err
		}
		if access.Node != "" {
			return fmt.Errorf("%w: device %q is attached", ledger.ErrConflict, id)
		}
		if _, err := os.Lstat(trash); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return err
			}
			return fmt.Errorf("%w: conflicting deletion staging for %q", ledger.ErrConflict, id)
		}
		if err := os.Rename(dir, trash); err != nil {
			return err
		}
		if err := syncDir(d.directory); err != nil {
			return err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.RemoveAll(trash); err != nil {
		return err
	}
	return syncDir(d.directory)
}
