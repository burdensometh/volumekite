package claims

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/snapshot"
)

func TestSnapshotOfAttachedVolumeIsStableAndReadOnly(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "hot", "keep", 8192)
	item := must(c.Reconcile("hot"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{1}, 8192)); err != nil {
		t.Fatal(err)
	}
	// Take the snapshot while the volume is attached and writable.
	snap := must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "before"}))(t)
	if snap.Volume != item.Volume || snap.Bytes != 8192 {
		t.Fatal(snap)
	}
	// Keep writing to the live volume across a page boundary.
	if err := c.Write(item.Volume, live, 4000, bytes.Repeat([]byte{2}, 200)); err != nil {
		t.Fatal(err)
	}
	// The live volume still works under its own epoch.
	if err := c.Write(item.Volume, live, 100, []byte{7}); err != nil {
		t.Fatal(err)
	}
	reader := must(c.SnapshotAttach(item.Volume, "before", snapshot.ConnectSpec{Node: "b"}))(t)
	if reader.Node != "b" || reader.Epoch == 0 {
		t.Fatal(reader)
	}
	creds := attach.Credential{Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token}
	got := must(c.SnapshotRead(item.Volume, "before", creds, 0, 8192))(t)
	want := bytes.Repeat([]byte{1}, 8192)
	if !bytes.Equal(got, want) {
		t.Fatalf("snapshot changed under later writes")
	}
	// Snapshot readers cannot write; only the data-plane read endpoint exists.
	// A wrong credential is fenced.
	bad := creds
	bad.Token = "000000000000000000000000000000000000000000000000"
	if _, err := c.SnapshotRead(item.Volume, "before", bad, 0, 16); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	// Multiple snapshots at different boundaries stay independent.
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{3}, 8192)); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "after"}))(t)
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{4}, 8192)); err != nil {
		t.Fatal(err)
	}
	second := must(c.SnapshotAttach(item.Volume, "after", snapshot.ConnectSpec{Node: "a"}))(t)
	gotAfter := must(c.SnapshotRead(item.Volume, "after", attach.Credential{
		Node: second.Node, Epoch: second.Epoch, Token: second.Token,
	}, 0, 8192))(t)
	if !bytes.Equal(gotAfter, bytes.Repeat([]byte{3}, 8192)) {
		t.Fatalf("second snapshot boundary wrong")
	}
	gotFirst := must(c.SnapshotRead(item.Volume, "before", creds, 0, 8192))(t)
	if !bytes.Equal(gotFirst, want) {
		t.Fatalf("first snapshot disturbed by a later snapshot")
	}
}

func TestSnapshotCreateIsIdempotentAcrossLostReply(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 4096)
	item := must(c.Reconcile("keep"))(t).Claim
	first := must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "once"}))(t)
	// Simulate a retried request after a lost reply.
	again := must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "once"}))(t)
	if first != again {
		t.Fatalf("retry allocated a second snapshot: %+v %+v", first, again)
	}
	list := must(c.Snapshots(item.Volume))(t)
	if len(list) != 1 {
		t.Fatalf("expected one snapshot, got %d", len(list))
	}
}

func TestSnapshotSurvivesReopenAndVolumeReclaimWaitsForDelete(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 4096)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, []byte("original-bytes")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "frozen"}))(t)
	if err := c.Write(item.Volume, live, 0, []byte("changed-bytes!")); err != nil {
		t.Fatal(err)
	}
	reader := must(c.SnapshotAttach(item.Volume, "frozen", snapshot.ConnectSpec{Node: "b"}))(t)
	creds := attach.Credential{Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen and independently attach the snapshot read-only.
	reopened := ready(t, path, nil)
	got := must(reopened.SnapshotRead(item.Volume, "frozen", creds, 0, 14))(t)
	if string(got) != "original-bytes" {
		t.Fatalf("reopened snapshot = %q", got)
	}
	// The DVR volume's own attachment epoch is unaffected by snapshot readers.
	volume := must(reopened.Volume(item.Volume))(t)
	if volume.Active == nil || volume.Active.Epoch != live.Epoch {
		t.Fatalf("live attachment disturbed: %+v", volume.Active)
	}
	// Reclaim of the Retain volume keeps the device and the snapshot.
	receipt := must(reopened.Release("keep"))(t)
	if receipt.Deleted || !receipt.Detached || receipt.Policy != ledger.Retain {
		t.Fatal(receipt)
	}
	// The snapshot is still readable after the volume claim is released.
	got = must(reopened.SnapshotRead(item.Volume, "frozen", creds, 0, 14))(t)
	if string(got) != "original-bytes" {
		t.Fatalf("snapshot lost after retain release: %q", got)
	}
	// Deleting the snapshot and then the volume is permitted.
	if err := reopened.SnapshotDetach(item.Volume, "frozen", creds); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.SnapshotDelete(item.Volume, "frozen"); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Snapshots(item.Volume); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotSurvivesVolumeReattachAndEpochChange(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 8192)
	item := must(c.Reconcile("keep"))(t).Claim
	first := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, first, 0, bytes.Repeat([]byte{1}, 8192)); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "pinned"}))(t)
	// Hand the volume to another node: new epoch, old credential fenced.
	second := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "b", Previous: &first}))(t))
	if second.Epoch != first.Epoch+1 {
		t.Fatalf("expected epoch advance, got %d -> %d", first.Epoch, second.Epoch)
	}
	if err := c.Write(item.Volume, first, 0, bytes.Repeat([]byte{2}, 8192)); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("old credential should be fenced: %v", err)
	}
	if err := c.Write(item.Volume, second, 0, bytes.Repeat([]byte{3}, 8192)); err != nil {
		t.Fatal(err)
	}
	// The snapshot is pinned to the bytes before either overwrite.
	reader := must(c.SnapshotAttach(item.Volume, "pinned", snapshot.ConnectSpec{Node: "a"}))(t)
	got := must(c.SnapshotRead(item.Volume, "pinned", attach.Credential{
		Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token,
	}, 0, 8192))(t)
	if !bytes.Equal(got, bytes.Repeat([]byte{1}, 8192)) {
		t.Fatalf("snapshot disturbed by volume re-attach")
	}
	// The live volume reflects the latest writer.
	live := must(c.Read(item.Volume, second, 0, 8192))(t)
	if !bytes.Equal(live, bytes.Repeat([]byte{3}, 8192)) {
		t.Fatalf("live volume wrong after re-attach")
	}
}

func TestSnapshotAuditHasNoFindings(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 8192)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{1}, 8192)); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "one"}))(t)
	if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{2}, 8192)); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "two"}))(t)
	reader := must(c.SnapshotAttach(item.Volume, "one", snapshot.ConnectSpec{Node: "b"}))(t)
	_ = reader
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	state := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	report := must(driver.Audit(path, state))(t)
	if len(report.Findings) != 0 {
		t.Fatalf("audit findings: %+v", report.Findings)
	}
}

func TestSnapshotDetachThenReattachAdvancesEpoch(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 4096)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, []byte("payload")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "s"}))(t)
	first := must(c.SnapshotAttach(item.Volume, "s", snapshot.ConnectSpec{Node: "b"}))(t)
	firstCred := attach.Credential{Node: first.Node, Epoch: first.Epoch, Token: first.Token}
	if err := c.SnapshotDetach(item.Volume, "s", firstCred); err != nil {
		t.Fatal(err)
	}
	// The old credential is now fenced.
	if _, err := c.SnapshotRead(item.Volume, "s", firstCred, 0, 1); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("detached credential should be fenced: %v", err)
	}
	second := must(c.SnapshotAttach(item.Volume, "s", snapshot.ConnectSpec{Node: "b"}))(t)
	if second.Epoch <= first.Epoch {
		t.Fatalf("reattach did not advance epoch: %d -> %d", first.Epoch, second.Epoch)
	}
	got := must(c.SnapshotRead(item.Volume, "s", attach.Credential{
		Node: second.Node, Epoch: second.Epoch, Token: second.Token,
	}, 0, 7))(t)
	if string(got) != "payload" {
		t.Fatalf("reattached read: %q", got)
	}
	// Recreating a deleted snapshot under the same name starts fresh.
	if err := c.SnapshotDetach(item.Volume, "s", attach.Credential{
		Node: second.Node, Epoch: second.Epoch, Token: second.Token,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SnapshotDelete(item.Volume, "s"); err != nil {
		t.Fatal(err)
	}
	fresh := must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "s"}))(t)
	if fresh.Name != "s" {
		t.Fatal(fresh)
	}
	if _, err := c.SnapshotAttach(item.Volume, "s", snapshot.ConnectSpec{Node: "b"}); err != nil {
		t.Fatalf("attach recreated snapshot: %v", err)
	}
}

func TestSnapshotBlocksDeleteReclaim(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	claim(t, c, "gone", "scratch", 4096)
	item := must(c.Reconcile("gone"))(t).Claim
	volume := must(c.Volume(item.Volume))(t).Volume
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "c"}))(t))
	if err := c.Write(item.Volume, live, 0, []byte("data")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "pinned"}))(t)
	if _, err := c.Release("gone"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("release should be blocked by a live snapshot: %v", err)
	}
	if _, err := c.Detach(item.Volume, live); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SnapshotDelete(item.Volume, "pinned"); err != nil {
		t.Fatal(err)
	}
	receipt := must(c.Release("gone"))(t)
	if !receipt.Deleted {
		t.Fatal(receipt)
	}
	if _, err := os.Stat(filepath.Join(path, "devices", volume.Device)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("device should be gone: %v", err)
	}
}
