package driver

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"volumekite/ledger"
)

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
		if err := d.writeDataPreserving(dir, offset, data); err != nil {
			return err
		}
	}
	d.writes.Add(1)
	d.bytesWritten.Add(uint64(len(data)))
	return ledger.Checkpoint(d.hook, "driver.after.write")
}

// writeDataPreserving copies the pre-image of every block the write touches
// into each snapshot that has not captured it yet, so no snapshot ever observes
// a torn or overwritten page. Cross-page writes are preserved atomically here:
// all pre-images are durable before the first live byte changes, all under the
// volume's stat lock.
func (d *Local) writeDataPreserving(dir string, offset int64, data []byte) error {
	first, last := blockRange(offset, int64(len(data)))
	pending, err := d.snapshotBlockDirs(dir, first, last)
	if err != nil {
		return err
	}
	live, err := os.OpenFile(filepath.Join(dir, dataFile), os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer live.Close()
	if len(pending) != 0 {
		if err := d.preserveBlocks(live, pending); err != nil {
			return err
		}
	}
	if n, err := live.WriteAt(data, offset); err != nil || n != len(data) {
		if err != nil {
			return err
		}
		return io.ErrShortWrite
	}
	return live.Sync()
}

func (d *Local) authorize(dir, id string, access Access) (Layout, error) {
	layout, err := d.describe(dir, id)
	if err != nil {
		return Layout{}, err
	}
	current, err := accessMarker(dir)
	if err != nil {
		return Layout{}, err
	}
	if access.Node == "" || access.Epoch == 0 || access != current {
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
