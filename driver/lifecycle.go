package driver

import (
	"errors"
	"fmt"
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
		// Snapshots share the live data.bin and may still be independently
		// attached, so the volume cannot be unlinked while any survive.
		if snapshots, err := listSnapshots(dir); err != nil {
			return err
		} else if len(snapshots) != 0 {
			return fmt.Errorf("%w: device %q still has %d snapshot(s)", ledger.ErrConflict, id, len(snapshots))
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
