package driver

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"volumekite/ledger"
)

func accessMarker(dir string) (Access, error) {
	var result Access
	err := readJSON(filepath.Join(dir, markerFile), &result)
	if errors.Is(err, fs.ErrNotExist) {
		return Access{}, nil
	}
	if err != nil {
		return Access{}, err
	}
	if result.Epoch == 0 || (result.Node != "" && !ledger.ValidName(result.Node)) {
		return Access{}, fmt.Errorf("%w: invalid attachment marker", ledger.ErrConflict)
	}
	return result, nil
}

// Marker reports the attachment session currently committed in the device's
// marker file. A missing device directory is reported as fs.ErrNotExist so
// callers can distinguish a temporarily absent device from an unmarked one.
func (d *Local) Marker(id string) (Access, error) {
	dir, err := d.checkedPath(id)
	if err != nil {
		return Access{}, err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	if _, err := os.Lstat(dir); err != nil {
		return Access{}, err
	}
	return accessMarker(dir)
}

func (d *Local) Connect(req ConnectRequest) (ledger.DeviceReceipt, error) {
	dir, err := d.checkedPath(req.Device)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || !ledger.ValidName(req.Target.Node) || req.Target.Epoch == 0 ||
		req.Target.Epoch <= req.Previous.Epoch {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid attachment transition", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Device)
	mu.Lock()
	defer mu.Unlock()
	if _, err := d.describe(dir, req.Device); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	current, err := accessMarker(dir)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	result := ledger.DeviceReceipt{Key: req.Key, Action: string(ledger.Connect), Device: req.Device, Node: req.Target.Node, Epoch: req.Target.Epoch}
	if current == req.Target {
		return result, syncDir(dir)
	}
	if current.Epoch >= req.Target.Epoch ||
		(!req.Previous.Empty() && req.Previous != current) ||
		(req.Previous.Empty() && current.Node != "") {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device cannot move from %v to %v", ledger.ErrFenced, current, req.Target)
	}
	if err := d.changeMarker(dir, req.Target, "attach"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return result, nil
}

func (d *Local) Disconnect(req DisconnectRequest) (ledger.DeviceReceipt, error) {
	dir, err := d.checkedPath(req.Device)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || !ledger.ValidName(req.Previous.Node) || req.Previous.Epoch == 0 {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid detach request", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Device)
	mu.Lock()
	defer mu.Unlock()
	result := ledger.DeviceReceipt{Key: req.Key, Action: string(ledger.Disconnect), Device: req.Device, Node: req.Previous.Node, Epoch: req.Previous.Epoch}
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		// Reclaim can replay a recorded detach after its subsequent delete.
		return result, nil
	} else if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if _, err := d.describe(dir, req.Device); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	current, err := accessMarker(dir)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	tombstone := Access{Epoch: req.Previous.Epoch}
	if current == tombstone {
		return result, syncDir(dir)
	}
	if current != req.Previous {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device currently has attachment %v", ledger.ErrFenced, current)
	}
	if err := d.changeMarker(dir, tombstone, "detach"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return result, nil
}

func (d *Local) changeMarker(dir string, access Access, action string) error {
	if err := ledger.Checkpoint(d.hook, "driver.before."+action); err != nil {
		return err
	}
	if err := writeJSON(dir, markerFile, access); err != nil {
		return err
	}
	return ledger.Checkpoint(d.hook, "driver.after."+action)
}
