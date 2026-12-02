package driver

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func newDevice(t *testing.T, id string, size int64) (*Local, Access) {
	t.Helper()
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-" + id, Layout: Layout{ID: id, Bytes: size}}); err != nil {
		t.Fatal(err)
	}
	access := Access{Node: "reader", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "attach-" + id + "-1", Device: id, Target: access}); err != nil {
		t.Fatal(err)
	}
	return d, access
}

func snapshotAccess(t *testing.T, d *Local, volume, name string, epoch uint64) Access {
	t.Helper()
	access := Access{Node: "reader", Epoch: epoch}
	if err := d.SnapshotConnect(SnapshotConnectRequest{
		Key: "snap-attach-" + volume + "-" + name + "-1", Volume: volume, Name: name, Target: access,
	}); err != nil {
		t.Fatal(err)
	}
	return access
}

func TestSnapshotPinsBytesAcrossCrossPageWrites(t *testing.T) {
	const size = 3 * SnapshotBlockBytes
	d, live := newDevice(t, "d-1", size)
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{0x11}, int(size))); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "first"}); err != nil {
		t.Fatal(err)
	}
	// Overwrite a range that straddles a block boundary. The snapshot must
	// retain both the whole first and second blocks.
	cross := bytes.Repeat([]byte{0x22}, 100)
	if err := d.Write("d-1", live, SnapshotBlockBytes-50, cross); err != nil {
		t.Fatal(err)
	}
	snap := snapshotAccess(t, d, "d-1", "first", 1)
	want := bytes.Repeat([]byte{0x11}, int(size))
	got := make([]byte, size)
	if err := d.SnapshotRead("d-1", "first", snap, 0, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("snapshot observed the overwrite:\n got %x\nwant %x", got[:200], want[:200])
	}
	// The live volume does show the new bytes.
	liveNow := make([]byte, 100)
	if err := d.Read("d-1", live, SnapshotBlockBytes-50, liveNow); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(liveNow, cross) {
		t.Fatalf("live write missing: %x", liveNow)
	}
}

func TestSnapshotTakenWhileWritingSeesCommittedPrefix(t *testing.T) {
	const size = 2 * SnapshotBlockBytes
	d, live := newDevice(t, "d-1", size)
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{'a'}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "cut"}); err != nil {
		t.Fatal(err)
	}
	// Two writes after the snapshot boundary.
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{'b'}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-1", live, 4096, bytes.Repeat([]byte{'c'}, 4096)); err != nil {
		t.Fatal(err)
	}
	snap := snapshotAccess(t, d, "d-1", "cut", 1)
	got := make([]byte, size)
	if err := d.SnapshotRead("d-1", "cut", snap, 0, got); err != nil {
		t.Fatal(err)
	}
	// Only the first block existed at snapshot time; the second block was
	// still sparse zeros and the later write of 'c' must not leak in.
	want := append(bytes.Repeat([]byte{'a'}, 4096), bytes.Repeat([]byte{0}, 4096)...)
	if !bytes.Equal(got, want) {
		t.Fatalf("snapshot split across writes: %x", got)
	}
}

func TestSnapshotIsolationBetweenSnapshotsAndDelete(t *testing.T) {
	const size = 2 * SnapshotBlockBytes
	d, live := newDevice(t, "d-1", size)
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{1}, int(size))); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "one"}); err != nil {
		t.Fatal(err)
	}
	// Create a second snapshot after changing the first block only.
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{2}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "two"}); err != nil {
		t.Fatal(err)
	}
	// Overwrite both blocks; each snapshot keeps its own boundary.
	if err := d.Write("d-1", live, 0, bytes.Repeat([]byte{3}, int(size))); err != nil {
		t.Fatal(err)
	}
	one := snapshotAccess(t, d, "d-1", "one", 1)
	two := snapshotAccess(t, d, "d-1", "two", 2)
	gotOne := make([]byte, size)
	gotTwo := make([]byte, size)
	if err := d.SnapshotRead("d-1", "one", one, 0, gotOne); err != nil {
		t.Fatal(err)
	}
	if err := d.SnapshotRead("d-1", "two", two, 0, gotTwo); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotOne, bytes.Repeat([]byte{1}, int(size))) {
		t.Fatalf("snapshot one: %x", gotOne)
	}
	wantTwo := append(bytes.Repeat([]byte{2}, 4096), bytes.Repeat([]byte{1}, 4096)...)
	if !bytes.Equal(gotTwo, wantTwo) {
		t.Fatalf("snapshot two: %x", gotTwo)
	}
	// Deleting one snapshot leaves the other and the live volume intact.
	if _, err := d.SnapshotDelete(SnapshotRequest{Volume: "d-1", Name: "one"}); err != nil {
		t.Fatal(err)
	}
	gotTwo = make([]byte, size)
	if err := d.SnapshotRead("d-1", "two", two, 0, gotTwo); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotTwo, wantTwo) {
		t.Fatalf("snapshot two changed after deleting one: %x", gotTwo)
	}
	if _, err := d.Describe("d-1"); err != nil {
		t.Fatal(err)
	}
	// The volume cannot be deleted while a snapshot references it.
	if _, err := d.Delete(DeleteRequest{Key: "remove", Device: "d-1"}); err == nil {
		t.Fatal("delete should be refused while a snapshot exists")
	}
	if _, err := d.SnapshotDelete(SnapshotRequest{Volume: "d-1", Name: "two"}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "detach", Device: "d-1", Previous: live}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Delete(DeleteRequest{Key: "remove", Device: "d-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(d.directory, "d-1")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestSnapshotCreateIsIdempotentByName(t *testing.T) {
	d, live := newDevice(t, "d-1", 2*SnapshotBlockBytes)
	if err := d.Write("d-1", live, 0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	first, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "again"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "again"})
	if err != nil || first != second {
		t.Fatalf("idempotent create: %+v %+v %v", first, second, err)
	}
	list, err := d.SnapshotList("d-1")
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %+v %v", list, err)
	}
}

func TestSnapshotReadIsFenced(t *testing.T) {
	d, live := newDevice(t, "d-1", 2*SnapshotBlockBytes)
	if err := d.Write("d-1", live, 0, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-1", Name: "read"}); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, 7)
	if err := d.SnapshotRead("d-1", "read", Access{Node: "reader", Epoch: 1}, 0, out); err == nil {
		t.Fatal("unattached read must be fenced")
	}
	access := snapshotAccess(t, d, "d-1", "read", 9)
	if err := d.SnapshotRead("d-1", "read", access, 0, out); err != nil || string(out) != "payload" {
		t.Fatal(string(out), err)
	}
	// The same node at a different epoch is not the live credential, but the
	// live marker still fences it on the live device.
	if err := d.Read("d-1", access, 0, out); err == nil {
		t.Fatal("snapshot credential must not unlock the live device")
	}
}

func TestSnapshotSurvivesReopen(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-d-7", Layout: Layout{ID: "d-7", Bytes: 2 * SnapshotBlockBytes}}); err != nil {
		t.Fatal(err)
	}
	live := Access{Node: "reader", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a", Device: "d-7", Target: live}); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-7", live, 0, bytes.Repeat([]byte{9}, 8192)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SnapshotCreate(SnapshotRequest{Volume: "d-7", Name: "keep"}); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-7", live, 0, bytes.Repeat([]byte{8}, 8192)); err != nil {
		t.Fatal(err)
	}
	snap := snapshotAccess(t, d, "d-7", "keep", 1)
	// Reopen the driver against the same directory.
	reopened, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 8192)
	if err := reopened.SnapshotRead("d-7", "keep", snap, 0, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, bytes.Repeat([]byte{9}, 8192)) {
		t.Fatalf("reopened snapshot lost its bytes: %x", got[:32])
	}
}
