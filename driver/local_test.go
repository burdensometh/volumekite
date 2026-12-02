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

func TestSharedReadMarkers(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-d-1", Layout: Layout{ID: "d-1", Bytes: 4096}}); err != nil {
		t.Fatal(err)
	}
	one := Access{Node: "one", Epoch: 1, ReadOnly: true}
	two := Access{Node: "two", Epoch: 2, ReadOnly: true}
	if _, err := d.Connect(ConnectRequest{Key: "one", Device: "d-1", Target: one, ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "two", Device: "d-1", Target: two, ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	payload := []byte{1, 2, 3}
	out := make([]byte, 3)
	if err := d.Read("d-1", one, 0, out); err != nil || !bytes.Equal(out, []byte{0, 0, 0}) {
		t.Fatal(out, err)
	}
	if err := d.Read("d-1", two, 0, out); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-1", one, 0, payload); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "writer", Device: "d-1", Target: Access{Node: "one", Epoch: 3}}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal(err)
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "one", Device: "d-1", Previous: one, ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if err := d.Read("d-1", one, 0, out); !errors.Is(err, ledger.ErrFenced) {
		t.Fatal(err)
	}
	if err := d.Read("d-1", two, 0, out); err != nil {
		t.Fatal("surviving reader fenced", err)
	}
	if _, err := d.Delete(DeleteRequest{Key: "remove", Device: "d-1"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatal("delete with readers")
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "two", Device: "d-1", Previous: two, ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "writer", Device: "d-1", Target: Access{Node: "one", Epoch: 3}}); err != nil {
		t.Fatal(err)
	}
	if err := d.Write("d-1", Access{Node: "one", Epoch: 3}, 0, payload); err != nil {
		t.Fatal(err)
	}
}
