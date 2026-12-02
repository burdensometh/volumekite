package driver

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"volumekite/ledger"
)

func TestExpandGrowsOfflineDeviceAndIsIdempotent(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := CreateRequest{Key: "create-d-7", Layout: Layout{ID: "d-7", Bytes: 4096}}
	if _, err := d.Create(req); err != nil {
		t.Fatal(err)
	}
	original := []byte("retained-payload")
	data, err := os.OpenFile(filepath.Join(root, DevicesDirectory, "d-7", dataFile), os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := data.WriteAt(original, 100); err != nil {
		t.Fatal(err)
	}
	if err := data.Close(); err != nil {
		t.Fatal(err)
	}
	expansion := ExpandRequest{Key: "expand-d-7-1", Device: "d-7", FromBytes: 4096, ToBytes: 8192}
	receipt, err := d.Expand(expansion)
	if err != nil {
		t.Fatal(err)
	}
	expected := ledger.DeviceReceipt{Key: "expand-d-7-1", Action: string(ledger.Expand), Device: "d-7", Bytes: 8192}
	if receipt != expected {
		t.Fatalf("receipt = %+v", receipt)
	}
	if again, err := d.Expand(expansion); err != nil || again != receipt {
		t.Fatal(again, err)
	}
	layout, err := d.Describe("d-7")
	if err != nil || layout != (Layout{ID: "d-7", Bytes: 8192}) {
		t.Fatal(layout, err)
	}
	path := filepath.Join(root, DevicesDirectory, "d-7", dataFile)
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) != 8192 {
		t.Fatalf("data file length = %d", len(payload))
	}
	if !bytes.Equal(payload[100:100+len(original)], original) {
		t.Fatal("original bytes were not preserved")
	}
	for index, b := range payload[4096:] {
		if b != 0 {
			t.Fatalf("new range byte at %d is %d, want zero", index, b)
		}
	}
}

func TestExpandRejectsAttachedAndWrongLayout(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-d-8", Layout: Layout{ID: "d-8", Bytes: 1024}}); err != nil {
		t.Fatal(err)
	}
	access := Access{Node: "worker-a", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "attach-d-8-1", Device: "d-8", Target: access}); err != nil {
		t.Fatal(err)
	}
	_, err = d.Expand(ExpandRequest{Key: "expand-d-8-1", Device: "d-8", FromBytes: 1024, ToBytes: 2048})
	if !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("attached expand: %v", err)
	}
	if _, err := d.Disconnect(DisconnectRequest{Key: "detach-attach-d-8-1", Device: "d-8", Previous: access}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Expand(ExpandRequest{Key: "expand-d-8-1", Device: "d-8", FromBytes: 2048, ToBytes: 4096}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("from mismatch: %v", err)
	}
	if _, err := d.Expand(ExpandRequest{Key: "expand-d-8-1", Device: "d-8", FromBytes: 1024, ToBytes: 1024}); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatalf("non-growth: %v", err)
	}
}

func TestExpandResumesWithGrownFileAndStaleLayout(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Create(CreateRequest{Key: "create-d-9", Layout: Layout{ID: "d-9", Bytes: 4096}}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, DevicesDirectory, "d-9")
	// Simulate a crash after truncate but before the layout rewrite.
	file, err := os.OpenFile(filepath.Join(dir, dataFile), os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(6144); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	req := ExpandRequest{Key: "expand-d-9-1", Device: "d-9", FromBytes: 4096, ToBytes: 6144}
	receipt, err := d.Expand(req)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Bytes != 6144 {
		t.Fatal(receipt)
	}
	layout, err := d.Describe("d-9")
	if err != nil || layout.Bytes != 6144 {
		t.Fatal(layout, err)
	}
}
