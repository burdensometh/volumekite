package driver

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"volumekite/ledger"
)

func TestLifecycleAndDeviceFences(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := CreateRequest{Key: "create-d-1", Layout: Layout{ID: "d-1", Bytes: 4096}}
	first, err := d.Create(req)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := d.Create(req); err != nil || again != first {
		t.Fatal(again, err)
	}
	req.Layout.Bytes++
	if _, err := d.Create(req); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("conflicting layout: %v", err)
	}
	one := Access{Node: "one", Epoch: 1}
	two := Access{Node: "two", Epoch: 2}
	if _, err := d.Connect(ConnectRequest{Key: "one", Device: "d-1", Target: one}); err != nil {
		t.Fatal(err)
	}
	payload := []byte{0, 127, 255}
	if err := d.Write("d-1", one, 4093, payload); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-1", one, 4094, payload); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "two", Device: "d-1", Target: two, Previous: one}); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-1", one, 4093, payload); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "old", Device: "d-1", Previous: one}); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	out := make([]byte, 3)
	if err := d.Read("d-1", two, 4093, out); err != nil || !bytes.Equal(out, payload) {
		t.Fatal(out, err)
	}
	if _, err := d.Delete(DeleteRequest{Key: "remove", Device: "d-1"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "new", Device: "d-1", Previous: two}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := d.Delete(DeleteRequest{Key: "remove", Device: "d-1"}); err != nil {
			t.Fatal(err)
		}
	}
	after, err := os.ReadDir(filepath.Join(root, DevicesDirectory))
	if err != nil || len(after) != 0 {
		t.Fatal(after, err)
	}
}

func TestCloneCopiesBytesIndependently(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-s", Layout: Layout{ID: "s-one", Bytes: 8192}}); err != nil {
		t.Fatal(err)
	}
	source := Access{Node: "one", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "one", Device: "s-one", Target: source}); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{7}, 4096)
	if err := d.Write("s-one", source, 0, want); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Clone(CloneRequest{Key: "create-d", Source: "s-one", Layout: Layout{ID: "d-copy", Bytes: 4096}}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("mismatched layout: %v", err)
	}
	if _, err := d.Clone(CloneRequest{Key: "create-d", Source: "s-one", Layout: Layout{ID: "d-copy", Bytes: 8192}}); err != nil {
		t.Fatal(err)
	}
	if again, err := d.Clone(CloneRequest{Key: "create-d", Source: "s-one", Layout: Layout{ID: "d-copy", Bytes: 8192}}); err != nil || again.Action != "Clone" {
		t.Fatal(again, err)
	}
	copyAccess := Access{Node: "one", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "copy", Device: "d-copy", Target: copyAccess}); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, 4096)
	if err := d.Read("d-copy", copyAccess, 0, out); err != nil || !bytes.Equal(out, want) {
		t.Fatal(err)
	}
	if err := d.Write("d-copy", copyAccess, 0, bytes.Repeat([]byte{9}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := d.Read("s-one", source, 0, out); err != nil || !bytes.Equal(out, want) {
		t.Fatalf("source changed after clone write: %v", err)
	}
}
