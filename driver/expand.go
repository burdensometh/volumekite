package driver

import (
	"fmt"
	"os"
	"path/filepath"

	"volumekite/ledger"
)

// Expand grows an offline device. The data file is extended before the
// layout metadata is rewritten, so a crash between the two leaves a file
// that is at least as large as the recorded layout and the replay below can
// still complete the same expansion.
func (d *Local) Expand(req ExpandRequest) (ledger.DeviceReceipt, error) {
	dir, err := d.checkedPath(req.Device)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || !ledger.ValidBytes(req.FromBytes) ||
		!ledger.ValidBytes(req.ToBytes) || req.ToBytes <= req.FromBytes {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid expand request", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Device)
	mu.Lock()
	defer mu.Unlock()
	receipt := ledger.DeviceReceipt{
		Key: req.Key, Action: string(ledger.Expand), Device: req.Device, Bytes: req.ToBytes,
	}
	var layout Layout
	if err := readJSON(filepath.Join(dir, layoutFile), &layout); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if layout.ID != req.Device {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: layout for %q has another identity", ledger.ErrConflict, req.Device)
	}
	info, err := os.Lstat(filepath.Join(dir, dataFile))
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if !info.Mode().IsRegular() {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: data file for %q is not regular", ledger.ErrConflict, req.Device)
	}
	actual := info.Size()
	if layout.Bytes == req.ToBytes && actual == req.ToBytes {
		return receipt, syncDir(dir)
	}
	if layout.Bytes != req.FromBytes || (actual != req.FromBytes && actual != req.ToBytes) {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device %q is neither at %d nor %d bytes", ledger.ErrConflict, req.Device, req.FromBytes, req.ToBytes)
	}
	marker, err := accessMarker(dir)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if marker.Node != "" {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device %q is attached", ledger.ErrConflict, req.Device)
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.expand"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if actual == req.FromBytes {
		if err := growData(filepath.Join(dir, dataFile), req.ToBytes); err != nil {
			return ledger.DeviceReceipt{}, err
		}
	}
	layout.Bytes = req.ToBytes
	if err := writeJSON(dir, layoutFile, layout); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return receipt, ledger.Checkpoint(d.hook, "driver.after.expand")
}

func growData(path string, length int64) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := file.Truncate(length); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
