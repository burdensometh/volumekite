package driver

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"

	"volumekite/ledger"
)

func accessMarker(dir string) (Access, error) {
	m, err := readMarker(dir)
	if err != nil {
		return Access{}, err
	}
	return m.access(), nil
}

func (d *Local) Connect(req ConnectRequest) (ledger.DeviceReceipt, error) {
	dir, err := d.checkedPath(req.Device)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.Key == "" || !ledger.ValidName(req.Target.Node) || req.Target.Epoch == 0 ||
		req.Target.Epoch <= req.Previous.Epoch || (req.ReadOnly && !req.Previous.Empty()) {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid attachment transition", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Device)
	mu.Lock()
	defer mu.Unlock()
	if _, err := d.describe(dir, req.Device); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	current, err := readMarker(dir)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	action := string(ledger.Connect)
	if req.ReadOnly {
		action = string(ledger.AttachShared)
	}
	result := ledger.DeviceReceipt{Key: req.Key, Action: action, Device: req.Device, Node: req.Target.Node, Epoch: req.Target.Epoch}
	if req.ReadOnly {
		return d.connectReader(dir, current, req.Target, result)
	}
	if len(current.Readers) != 0 {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device is held by read-only attachments", ledger.ErrConflict)
	}
	if current.access() == req.Target {
		return result, syncDir(dir)
	}
	// An exclusive attachment takes the volume away from every reader and
	// from the current writer in one atomic marker replacement.
	if current.Epoch >= req.Target.Epoch ||
		(!req.Previous.Empty() && req.Previous != current.access()) ||
		(req.Previous.Empty() && current.Node != "") {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device cannot move from %v to %v", ledger.ErrFenced, current.access(), req.Target)
	}
	next := deviceMarker{Node: req.Target.Node, Epoch: req.Target.Epoch}
	if err := d.changeMarker(dir, next, "attach"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return result, nil
}

func (d *Local) connectReader(dir string, current deviceMarker, target Access, result ledger.DeviceReceipt) (ledger.DeviceReceipt, error) {
	if current.Node != "" {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device already has an exclusive attachment", ledger.ErrConflict)
	}
	if !target.ReadOnly {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: invalid reader target", ledger.ErrInvalid)
	}
	if current.find(target) {
		return result, syncDir(dir)
	}
	if target.Epoch <= current.Epoch {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: stale read-only epoch %d", ledger.ErrFenced, target.Epoch)
	}
	readers := slices.Clone(current.Readers)
	readers = append(readers, Reader{Node: target.Node, Epoch: target.Epoch})
	next := deviceMarker{Epoch: target.Epoch, Readers: readers}
	if err := d.changeMarker(dir, next, "attach"); err != nil {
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
	action := string(ledger.Disconnect)
	if req.ReadOnly {
		action = string(ledger.DetachShared)
	}
	result := ledger.DeviceReceipt{Key: req.Key, Action: action, Device: req.Device, Node: req.Previous.Node, Epoch: req.Previous.Epoch}
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		// Reclaim can replay a recorded detach after its subsequent delete.
		return result, nil
	} else if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if _, err := d.describe(dir, req.Device); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	current, err := readMarker(dir)
	if err != nil {
		return ledger.DeviceReceipt{}, err
	}
	if req.ReadOnly {
		return d.disconnectReader(dir, current, req.Previous, result)
	}
	if current.access() == (Access{Epoch: req.Previous.Epoch}) && len(current.Readers) == 0 {
		return result, syncDir(dir)
	}
	if current.Node != req.Previous.Node || current.Epoch != req.Previous.Epoch || len(current.Readers) != 0 {
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device currently has attachment %v", ledger.ErrFenced, current.access())
	}
	next := deviceMarker{Epoch: req.Previous.Epoch}
	if err := d.changeMarker(dir, next, "detach"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return result, nil
}

func (d *Local) disconnectReader(dir string, current deviceMarker, previous Access, result ledger.DeviceReceipt) (ledger.DeviceReceipt, error) {
	if !current.find(previous) {
		// A replay after the reader already left is idempotent as long as
		// the frontier has not moved past the released epoch.
		if previous.Epoch <= current.Epoch && current.Node == "" {
			return result, syncDir(dir)
		}
		return ledger.DeviceReceipt{}, fmt.Errorf("%w: device currently has attachment %v", ledger.ErrFenced, current.access())
	}
	readers := make([]Reader, 0, len(current.Readers))
	for _, r := range current.Readers {
		if r.Node == previous.Node && r.Epoch == previous.Epoch {
			continue
		}
		readers = append(readers, r)
	}
	next := deviceMarker{Epoch: current.Epoch, Node: current.Node, Readers: readers}
	if err := d.changeMarker(dir, next, "detach"); err != nil {
		return ledger.DeviceReceipt{}, err
	}
	return result, nil
}

func (d *Local) changeMarker(dir string, marker deviceMarker, action string) error {
	if err := ledger.Checkpoint(d.hook, "driver.before."+action); err != nil {
		return err
	}
	if err := writeJSON(dir, markerFile, marker); err != nil {
		return err
	}
	return ledger.Checkpoint(d.hook, "driver.after."+action)
}
