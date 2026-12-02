package driver

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"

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

// groupLocks serializes compound operations against every per-device lock and
// then against all other compound operations.
func (d *Local) groupLocks(ids []string) func() {
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		seen[id] = true
	}
	ordered := make([]string, 0, len(seen))
	for id := range seen {
		ordered = append(ordered, id)
	}
	slices.Sort(ordered)
	mutexes := make([]*sync.Mutex, 0, len(ordered))
	for _, id := range ordered {
		mu := d.statLock(id)
		mu.Lock()
		mutexes = append(mutexes, mu)
	}
	d.group.Lock()
	return func() {
		d.group.Unlock()
		for _, mu := range mutexes {
			mu.Unlock()
		}
	}
}

var _ Compound = (*Local)(nil)

func (d *Local) ConnectAll(keys []string, devices []string, target Access, previous Access) ([]ledger.DeviceReceipt, error) {
	if len(keys) != len(devices) || len(devices) < 2 {
		return nil, fmt.Errorf("%w: compound attach needs one key per device", ledger.ErrInvalid)
	}
	if !ledger.ValidName(target.Node) || target.Epoch == 0 || target.Epoch <= previous.Epoch {
		return nil, fmt.Errorf("%w: invalid attachment transition", ledger.ErrInvalid)
	}
	unlock := d.groupLocks(devices)
	defer unlock()
	reachable := make([]Access, len(devices))
	for i, id := range devices {
		if keys[i] == "" {
			return nil, fmt.Errorf("%w: missing attach key", ledger.ErrInvalid)
		}
		dir, err := d.checkedPath(id)
		if err != nil {
			return nil, err
		}
		if _, err := d.describe(dir, id); err != nil {
			return nil, err
		}
		current, err := accessMarker(dir)
		if err != nil {
			return nil, err
		}
		if current == target {
			reachable[i] = current
			continue
		}
		if current.Epoch >= target.Epoch || current != previous {
			return nil, fmt.Errorf("%w: device %q cannot move from %v to %v", ledger.ErrFenced, id, current, target)
		}
		reachable[i] = current
	}
	for i, id := range devices {
		if reachable[i] == target {
			continue
		}
		dir, _ := d.checkedPath(id)
		if err := d.changeMarker(dir, target, "attach"); err != nil {
			return nil, err
		}
	}
	result := make([]ledger.DeviceReceipt, len(devices))
	for i, id := range devices {
		result[i] = ledger.DeviceReceipt{Key: keys[i], Action: string(ledger.Connect), Device: id, Node: target.Node, Epoch: target.Epoch}
	}
	return result, nil
}

func (d *Local) DisconnectAll(keys []string, devices []string, previous Access) ([]ledger.DeviceReceipt, error) {
	if len(keys) != len(devices) || len(devices) < 2 {
		return nil, fmt.Errorf("%w: compound detach needs one key per device", ledger.ErrInvalid)
	}
	if !ledger.ValidName(previous.Node) || previous.Epoch == 0 {
		return nil, fmt.Errorf("%w: invalid detach request", ledger.ErrInvalid)
	}
	unlock := d.groupLocks(devices)
	defer unlock()
	tombstone := Access{Epoch: previous.Epoch}
	for i, id := range devices {
		if keys[i] == "" {
			return nil, fmt.Errorf("%w: missing detach key", ledger.ErrInvalid)
		}
		dir, err := d.checkedPath(id)
		if err != nil {
			return nil, err
		}
		if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
			// Reclaim can replay a recorded detach after its subsequent delete.
			continue
		} else if err != nil {
			return nil, err
		}
		if _, err := d.describe(dir, id); err != nil {
			return nil, err
		}
		current, err := accessMarker(dir)
		if err != nil {
			return nil, err
		}
		if current == tombstone {
			continue
		}
		if current != previous {
			return nil, fmt.Errorf("%w: device %q currently has attachment %v", ledger.ErrFenced, id, current)
		}
	}
	for _, id := range devices {
		dir, _ := d.checkedPath(id)
		if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		current, err := accessMarker(dir)
		if err != nil {
			return nil, err
		}
		if current == tombstone {
			continue
		}
		if err := d.changeMarker(dir, tombstone, "detach"); err != nil {
			return nil, err
		}
	}
	result := make([]ledger.DeviceReceipt, len(devices))
	for i, id := range devices {
		result[i] = ledger.DeviceReceipt{Key: keys[i], Action: string(ledger.Disconnect), Device: id, Node: previous.Node, Epoch: previous.Epoch}
	}
	return result, nil
}

func (d *Local) DeleteAll(keys []string, devices []string) ([]ledger.DeviceReceipt, error) {
	if len(keys) != len(devices) || len(devices) < 1 {
		return nil, fmt.Errorf("%w: compound delete needs one key per device", ledger.ErrInvalid)
	}
	unlock := d.groupLocks(devices)
	defer unlock()
	for i, id := range devices {
		if keys[i] == "" {
			return nil, fmt.Errorf("%w: missing delete key", ledger.ErrInvalid)
		}
		if _, err := d.checkedPath(id); err != nil {
			return nil, err
		}
	}
	for _, id := range devices {
		path, _ := d.checkedPath(id)
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if _, err := d.describe(path, id); err != nil {
			return nil, err
		}
		access, err := accessMarker(path)
		if err != nil {
			return nil, err
		}
		if access.Node != "" {
			return nil, fmt.Errorf("%w: device %q is attached", ledger.ErrConflict, id)
		}
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.delete"); err != nil {
		return nil, err
	}
	for _, id := range devices {
		path, _ := d.checkedPath(id)
		if err := d.deleteFiles(path, id); err != nil {
			return nil, err
		}
	}
	result := make([]ledger.DeviceReceipt, len(devices))
	for i, id := range devices {
		result[i] = ledger.DeviceReceipt{Key: keys[i], Action: "Delete", Device: id}
	}
	return result, ledger.Checkpoint(d.hook, "driver.after.delete")
}
