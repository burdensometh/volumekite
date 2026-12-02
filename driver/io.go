package driver

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"volumekite/ledger"
)

// markerFile records the physical attachment frontier of a device. An
// exclusive attachment uses Node and Epoch. A shared-read volume instead
// lists its independent read-only sessions in Readers and leaves Node empty.
// Epoch is the highest attachment epoch that has been applied physically, so
// a tombstone after detach carries the same monotonic frontier.
type deviceMarker struct {
	Node    string   `json:"node,omitempty"`
	Epoch   uint64   `json:"epoch,omitempty"`
	Readers []Reader `json:"readers,omitempty"`
}

// Reader is the on-disk identity of one admitted read-only session.
type Reader struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
}

func (m deviceMarker) access() Access {
	return Access{Node: m.Node, Epoch: m.Epoch}
}

func (m deviceMarker) readerAccesses() []Access {
	result := make([]Access, 0, len(m.Readers))
	for _, r := range m.Readers {
		result = append(result, Access{Node: r.Node, Epoch: r.Epoch, ReadOnly: true})
	}
	slices.SortFunc(result, compareAccess)
	return result
}

func (m deviceMarker) find(access Access) bool {
	if access.ReadOnly {
		for _, r := range m.Readers {
			if r.Node == access.Node && r.Epoch == access.Epoch {
				return true
			}
		}
		return false
	}
	return m.Node == access.Node && m.Epoch == access.Epoch
}

func (m deviceMarker) valid() bool {
	if m.Node != "" {
		if !ledger.ValidName(m.Node) || m.Epoch == 0 || len(m.Readers) != 0 {
			return false
		}
	}
	seen := make(map[uint64]bool, len(m.Readers))
	for _, r := range m.Readers {
		if !ledger.ValidName(r.Node) || r.Epoch == 0 || r.Epoch > m.Epoch || seen[r.Epoch] {
			return false
		}
		seen[r.Epoch] = true
	}
	return true
}

func compareAccess(a, b Access) int {
	if a.Node != b.Node {
		if a.Node < b.Node {
			return -1
		}
		return 1
	}
	if a.Epoch < b.Epoch {
		return -1
	}
	if a.Epoch > b.Epoch {
		return 1
	}
	return 0
}

func readMarker(dir string) (deviceMarker, error) {
	var result deviceMarker
	err := readJSON(filepath.Join(dir, markerFile), &result)
	if os.IsNotExist(err) {
		return deviceMarker{}, nil
	}
	if err != nil {
		return deviceMarker{}, err
	}
	if !result.valid() {
		return deviceMarker{}, fmt.Errorf("%w: invalid attachment marker", ledger.ErrConflict)
	}
	return result, nil
}

func (d *Local) Read(id string, access Access, offset int64, out []byte) error {
	dir, err := d.checkedPath(id)
	if err != nil {
		return err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	layout, err := d.authorize(dir, id, access)
	if err != nil {
		return err
	}
	if offset < 0 || offset > layout.Bytes || int64(len(out)) > layout.Bytes-offset {
		return fmt.Errorf("%w: read exceeds device layout", ledger.ErrInvalid)
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.read"); err != nil {
		return err
	}
	if len(out) != 0 {
		file, err := os.Open(filepath.Join(dir, dataFile))
		if err != nil {
			return err
		}
		defer file.Close()
		n, err := file.ReadAt(out, offset)
		if err != nil {
			return err
		}
		if n != len(out) {
			return io.ErrUnexpectedEOF
		}
	}
	d.reads.Add(1)
	d.bytesRead.Add(uint64(len(out)))
	return nil
}

func (d *Local) Write(id string, access Access, offset int64, data []byte) error {
	dir, err := d.checkedPath(id)
	if err != nil {
		return err
	}
	mu := d.statLock(id)
	mu.Lock()
	defer mu.Unlock()
	if access.ReadOnly {
		return fmt.Errorf("%w: read-only attachment cannot write device %q", ledger.ErrFenced, id)
	}
	layout, err := d.authorize(dir, id, access)
	if err != nil {
		return err
	}
	if offset < 0 || offset > layout.Bytes || int64(len(data)) > layout.Bytes-offset {
		return fmt.Errorf("%w: write exceeds device layout", ledger.ErrInvalid)
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.write"); err != nil {
		return err
	}
	if len(data) != 0 {
		if err := writeData(filepath.Join(dir, dataFile), offset, data); err != nil {
			return err
		}
	}
	d.writes.Add(1)
	d.bytesWritten.Add(uint64(len(data)))
	return ledger.Checkpoint(d.hook, "driver.after.write")
}

func (d *Local) authorize(dir, id string, access Access) (Layout, error) {
	layout, err := d.describe(dir, id)
	if err != nil {
		return Layout{}, err
	}
	current, err := readMarker(dir)
	if err != nil {
		return Layout{}, err
	}
	if access.Node == "" || access.Epoch == 0 || !current.find(access) {
		return Layout{}, fmt.Errorf("%w: device %q has a different attachment", ledger.ErrFenced, id)
	}
	return layout, nil
}

func writeData(path string, offset int64, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if n, err := file.WriteAt(data, offset); err != nil || n != len(data) {
		file.Close()
		if err != nil {
			return err
		}
		return io.ErrShortWrite
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
