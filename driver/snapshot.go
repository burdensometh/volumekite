package driver

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"volumekite/ledger"
)

// A volume directory may hold one or more read-only snapshots. Each snapshot
// lives in a sibling directory "snapshots/<name>" that owns a sparse
// blocks.bin of pre-images plus a small blocks.json map. Reads fall through to
// the live data.bin for blocks the snapshot has not captured; copy-on-write
// preserves a block's pre-image in every snapshot that has not captured it
// before the live block is overwritten. Snapshots therefore cost O(changed
// blocks), not O(volume), and a captured pre-image is never disturbed again.
const (
	snapshotsDirectory = "snapshots"
	snapshotBlocksFile = "blocks.json"
	snapshotDataFile   = "blocks.bin"
	snapshotMetaFile   = "snapshot.json"
	snapshotMarkerFile = "attachment.json"
	// SnapshotBlockBytes is the copy-on-write granularity. It must be a power
	// of two so any write range maps to whole aligned blocks.
	SnapshotBlockBytes int64 = 4096
)

var errSnapshotMissing = errors.New("snapshot not found")

type snapshotMeta struct {
	Volume string `json:"volume"`
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
}

// snapshotCovers reports which block indexes exist in a snapshot's own
// pre-image file. Only covered blocks shadow the live volume.
type snapshotCovers map[int64]bool

func snapshotDir(volumeDir, name string) string {
	return filepath.Join(volumeDir, snapshotsDirectory, name)
}

func readSnapshotCovers(dir string) (snapshotCovers, error) {
	var raw map[string]bool
	if err := readJSON(filepath.Join(dir, snapshotBlocksFile), &raw); err != nil {
		return nil, err
	}
	covers := make(snapshotCovers, len(raw))
	for key, covered := range raw {
		i, err := strconv.ParseInt(key, 10, 64)
		if err != nil || i < 0 {
			return nil, fmt.Errorf("%w: invalid covered block %q", ledger.ErrConflict, key)
		}
		if covered {
			covers[i] = true
		}
	}
	return covers, nil
}

func writeSnapshotCovers(dir string, covers snapshotCovers) error {
	raw := make(map[string]bool, len(covers))
	for i, covered := range covers {
		if covered {
			raw[strconv.FormatInt(i, 10)] = true
		}
	}
	return writeJSON(dir, snapshotBlocksFile, raw)
}

func validSnapshotName(name string) bool {
	if len(name) == 0 || len(name) > 48 {
		return false
	}
	for i, c := range name {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			continue
		}
		if (c != '-' && c != '_') || i == 0 || i == len(name)-1 {
			return false
		}
	}
	return true
}

func (d *Local) snapshotPath(volume, name string) (string, string, error) {
	volumeDir, err := d.checkedPath(volume)
	if err != nil {
		return "", "", err
	}
	if !validSnapshotName(name) {
		return "", "", fmt.Errorf("%w: invalid snapshot name %q", ledger.ErrInvalid, name)
	}
	return volumeDir, snapshotDir(volumeDir, name), nil
}

func readSnapshotMeta(dir string) (snapshotMeta, error) {
	var meta snapshotMeta
	if err := readJSON(filepath.Join(dir, snapshotMetaFile), &meta); err != nil {
		return snapshotMeta{}, err
	}
	if meta.Volume == "" || !validSnapshotName(meta.Name) || !ledger.ValidBytes(meta.Bytes) {
		return snapshotMeta{}, fmt.Errorf("%w: invalid snapshot metadata", ledger.ErrConflict)
	}
	return meta, nil
}

func (d *Local) SnapshotCreate(req SnapshotRequest) (SnapshotInfo, error) {
	volumeDir, dir, err := d.snapshotPath(req.Volume, req.Name)
	if err != nil {
		return SnapshotInfo{}, err
	}
	mu := d.statLock(req.Volume)
	mu.Lock()
	defer mu.Unlock()
	layout, err := d.describe(volumeDir, req.Volume)
	if err != nil {
		return SnapshotInfo{}, err
	}
	if meta, err := readSnapshotMeta(dir); err == nil {
		if meta.Volume != req.Volume || meta.Name != req.Name || meta.Bytes != layout.Bytes {
			return SnapshotInfo{}, fmt.Errorf("%w: snapshot %q already has a different shape", ledger.ErrConflict, req.Name)
		}
		return SnapshotInfo{Volume: meta.Volume, Name: meta.Name, Bytes: meta.Bytes}, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return SnapshotInfo{}, err
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.snapshot.create"); err != nil {
		return SnapshotInfo{}, err
	}
	if err := d.createSnapshotFiles(dir, req.Volume, req.Name, layout.Bytes); err != nil {
		return SnapshotInfo{}, err
	}
	return SnapshotInfo{Volume: req.Volume, Name: req.Name, Bytes: layout.Bytes},
		ledger.Checkpoint(d.hook, "driver.after.snapshot.create")
}

func (d *Local) createSnapshotFiles(dir, volume, name string, bytes int64) error {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	stage := filepath.Join(parent, ".creating-"+name)
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := createData(filepath.Join(stage, snapshotDataFile), blocksFor(bytes)*SnapshotBlockBytes); err != nil {
		return err
	}
	if err := writeJSON(stage, snapshotMetaFile, snapshotMeta{Volume: volume, Name: name, Bytes: bytes}); err != nil {
		return err
	}
	if err := writeSnapshotCovers(stage, snapshotCovers{}); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	return syncDir(parent)
}

func blocksFor(bytes int64) int64 {
	return (bytes + SnapshotBlockBytes - 1) / SnapshotBlockBytes
}

func blockRange(offset, length int64) (first, last int64) {
	if length == 0 {
		return 0, -1
	}
	return offset / SnapshotBlockBytes, (offset + length - 1) / SnapshotBlockBytes
}

func (d *Local) SnapshotDelete(req SnapshotRequest) (SnapshotInfo, error) {
	volumeDir, dir, err := d.snapshotPath(req.Volume, req.Name)
	if err != nil {
		return SnapshotInfo{}, err
	}
	mu := d.statLock(req.Volume)
	mu.Lock()
	defer mu.Unlock()
	meta, err := readSnapshotMeta(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return SnapshotInfo{Volume: req.Volume, Name: req.Name}, nil
	}
	if err != nil {
		return SnapshotInfo{}, err
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.snapshot.delete"); err != nil {
		return SnapshotInfo{}, err
	}
	if err := os.RemoveAll(dir); err != nil {
		return SnapshotInfo{}, err
	}
	// Remove the now-empty container so deleting the last snapshot leaves no
	// stray directory behind.
	os.Remove(filepath.Join(volumeDir, snapshotsDirectory))
	if err := syncDir(volumeDir); err != nil {
		return SnapshotInfo{}, err
	}
	return SnapshotInfo{Volume: meta.Volume, Name: meta.Name, Bytes: meta.Bytes},
		ledger.Checkpoint(d.hook, "driver.after.snapshot.delete")
}

func (d *Local) SnapshotDescribe(volume, name string) (SnapshotInfo, error) {
	volumeDir, dir, err := d.snapshotPath(volume, name)
	if err != nil {
		return SnapshotInfo{}, err
	}
	mu := d.statLock(volume)
	mu.Lock()
	defer mu.Unlock()
	meta, err := readSnapshotMeta(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return SnapshotInfo{}, errSnapshotMissing
	}
	if err != nil {
		return SnapshotInfo{}, err
	}
	if err := d.verifySnapshotFiles(volumeDir, dir, meta); err != nil {
		return SnapshotInfo{}, err
	}
	return SnapshotInfo{Volume: meta.Volume, Name: meta.Name, Bytes: meta.Bytes}, nil
}

func (d *Local) verifySnapshotFiles(volumeDir, dir string, meta snapshotMeta) error {
	info, err := os.Lstat(filepath.Join(dir, snapshotDataFile))
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != blocksFor(meta.Bytes)*SnapshotBlockBytes {
		return fmt.Errorf("%w: snapshot data file disagrees with its metadata", ledger.ErrConflict)
	}
	if _, err := readSnapshotCovers(dir); err != nil {
		return err
	}
	if _, err := d.describe(volumeDir, meta.Volume); err != nil {
		return err
	}
	return nil
}

func (d *Local) SnapshotList(volume string) ([]SnapshotInfo, error) {
	volumeDir, err := d.checkedPath(volume)
	if err != nil {
		return nil, err
	}
	mu := d.statLock(volume)
	mu.Lock()
	defer mu.Unlock()
	return listSnapshots(volumeDir)
}

// listSnapshots reads the snapshot directory without taking the volume lock;
// callers must already hold it.
func listSnapshots(volumeDir string) ([]SnapshotInfo, error) {
	root := filepath.Join(volumeDir, snapshotsDirectory)
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return []SnapshotInfo{}, nil
	}
	if err != nil {
		return nil, err
	}
	result := make([]SnapshotInfo, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || !validSnapshotName(entry.Name()) {
			continue
		}
		meta, err := readSnapshotMeta(filepath.Join(root, entry.Name()))
		if err != nil {
			return nil, err
		}
		result = append(result, SnapshotInfo{Volume: meta.Volume, Name: meta.Name, Bytes: meta.Bytes})
	}
	return result, nil
}

// snapshotBlockDirs lists the snapshot directories that currently shadow no
// pre-image for block i. Only these capture the live block before a write.
func (d *Local) snapshotBlockDirs(volumeDir string, first, last int64) (map[int64][]string, error) {
	root := filepath.Join(volumeDir, snapshotsDirectory)
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	pending := make(map[int64][]string)
	for _, entry := range entries {
		if !entry.IsDir() || !validSnapshotName(entry.Name()) {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		if _, err := readSnapshotMeta(dir); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return nil, err
		}
		covers, err := readSnapshotCovers(dir)
		if err != nil {
			return nil, err
		}
		for i := first; i <= last; i++ {
			if !covers[i] {
				pending[i] = append(pending[i], dir)
			}
		}
	}
	return pending, nil
}

// preserveBlocks copies the live pre-images of every pending block into each
// snapshot that does not yet own it, then records the new blocks as covered.
// Pre-images are made durable before their coverage is recorded and before the
// caller writes the live bytes, so a crash can only ever leave an extra
// (unreferenced) pre-image, never a snapshot that falls through to overwritten
// live data. The live file is only read here, so it stays usable for the write.
func (d *Local) preserveBlocks(live *os.File, pending map[int64][]string) error {
	indexes := make([]int64, 0, len(pending))
	for i := range pending {
		indexes = append(indexes, i)
	}
	slices.Sort(indexes)
	// Group work per snapshot directory so each covers map is read and written
	// once, and the pre-image file is synced once.
	perDir := make(map[string][]int64)
	for _, i := range indexes {
		for _, dir := range pending[i] {
			perDir[dir] = append(perDir[dir], i)
		}
	}
	dirs := make([]string, 0, len(perDir))
	for dir := range perDir {
		dirs = append(dirs, dir)
	}
	slices.Sort(dirs)
	for _, dir := range dirs {
		covers, err := readSnapshotCovers(dir)
		if err != nil {
			return err
		}
		data, err := os.OpenFile(filepath.Join(dir, snapshotDataFile), os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		for _, i := range perDir[dir] {
			block := make([]byte, SnapshotBlockBytes)
			offset := i * SnapshotBlockBytes
			n, err := live.ReadAt(block, offset)
			if err != nil && !errors.Is(err, io.EOF) {
				data.Close()
				return err
			}
			if n != 0 {
				if written, err := data.WriteAt(block[:n], offset); err != nil || written != n {
					data.Close()
					if err != nil {
						return err
					}
					return io.ErrShortWrite
				}
			}
		}
		if err := data.Sync(); err != nil {
			data.Close()
			return err
		}
		if err := data.Close(); err != nil {
			return err
		}
		for _, i := range perDir[dir] {
			covers[i] = true
		}
		if err := writeSnapshotCovers(dir, covers); err != nil {
			return err
		}
	}
	return nil
}

func (d *Local) SnapshotRead(volume, name string, access Access, offset int64, out []byte) error {
	volumeDir, dir, err := d.snapshotPath(volume, name)
	if err != nil {
		return err
	}
	mu := d.statLock(volume)
	mu.Lock()
	defer mu.Unlock()
	meta, err := readSnapshotMeta(dir)
	if err != nil {
		return err
	}
	if err := d.verifySnapshotFiles(volumeDir, dir, meta); err != nil {
		return err
	}
	marker, err := snapshotMarker(dir)
	if err != nil {
		return err
	}
	if access.Node == "" || access.Epoch == 0 || access != marker {
		return fmt.Errorf("%w: snapshot %q has a different attachment", ledger.ErrFenced, name)
	}
	if offset < 0 || offset > meta.Bytes || int64(len(out)) > meta.Bytes-offset {
		return fmt.Errorf("%w: snapshot read exceeds layout", ledger.ErrInvalid)
	}
	if len(out) == 0 {
		return nil
	}
	covers, err := readSnapshotCovers(dir)
	if err != nil {
		return err
	}
	live, err := os.Open(filepath.Join(volumeDir, dataFile))
	if err != nil {
		return err
	}
	defer live.Close()
	pre, err := os.Open(filepath.Join(dir, snapshotDataFile))
	if err != nil {
		return err
	}
	defer pre.Close()
	for done := 0; done < len(out); {
		position := offset + int64(done)
		i := position / SnapshotBlockBytes
		into := position % SnapshotBlockBytes
		span := min(int64(len(out)-done), SnapshotBlockBytes-into)
		source := live
		if covers[i] {
			source = pre
		}
		n, err := source.ReadAt(out[done:done+int(span)], position)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if int64(n) != span {
			return io.ErrUnexpectedEOF
		}
		done += int(span)
	}
	return nil
}

func (d *Local) SnapshotConnect(req SnapshotConnectRequest) error {
	_, dir, err := d.snapshotPath(req.Volume, req.Name)
	if err != nil {
		return err
	}
	if req.Key == "" || !ledger.ValidName(req.Target.Node) || req.Target.Epoch == 0 ||
		req.Target.Epoch <= req.Previous.Epoch {
		return fmt.Errorf("%w: invalid snapshot attachment transition", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Volume)
	mu.Lock()
	defer mu.Unlock()
	if _, err := readSnapshotMeta(dir); err != nil {
		return err
	}
	current, err := snapshotMarker(dir)
	if err != nil {
		return err
	}
	if current == req.Target {
		return nil
	}
	if current.Epoch >= req.Target.Epoch ||
		(!req.Previous.Empty() && req.Previous != current) ||
		(req.Previous.Empty() && current.Node != "") {
		return fmt.Errorf("%w: snapshot cannot move from %v to %v", ledger.ErrFenced, current, req.Target)
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.snapshot.attach"); err != nil {
		return err
	}
	if err := writeJSON(dir, snapshotMarkerFile, req.Target); err != nil {
		return err
	}
	return ledger.Checkpoint(d.hook, "driver.after.snapshot.attach")
}

func (d *Local) SnapshotDisconnect(req SnapshotDisconnectRequest) error {
	_, dir, err := d.snapshotPath(req.Volume, req.Name)
	if err != nil {
		return err
	}
	if req.Key == "" || !ledger.ValidName(req.Previous.Node) || req.Previous.Epoch == 0 {
		return fmt.Errorf("%w: invalid snapshot detach request", ledger.ErrInvalid)
	}
	mu := d.statLock(req.Volume)
	mu.Lock()
	defer mu.Unlock()
	if _, err := os.Lstat(dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	current, err := snapshotMarker(dir)
	if err != nil {
		return err
	}
	tombstone := Access{Epoch: req.Previous.Epoch}
	if current == tombstone {
		return nil
	}
	if current != req.Previous {
		return fmt.Errorf("%w: snapshot currently has attachment %v", ledger.ErrFenced, current)
	}
	if err := ledger.Checkpoint(d.hook, "driver.before.snapshot.detach"); err != nil {
		return err
	}
	if err := writeJSON(dir, snapshotMarkerFile, tombstone); err != nil {
		return err
	}
	return ledger.Checkpoint(d.hook, "driver.after.snapshot.detach")
}

func snapshotMarker(dir string) (Access, error) {
	var result Access
	err := readJSON(filepath.Join(dir, snapshotMarkerFile), &result)
	if errors.Is(err, fs.ErrNotExist) {
		return Access{}, nil
	}
	if err != nil {
		return Access{}, err
	}
	if result.Epoch == 0 || (result.Node != "" && !ledger.ValidName(result.Node)) {
		return Access{}, fmt.Errorf("%w: invalid snapshot attachment marker", ledger.ErrConflict)
	}
	return result, nil
}
