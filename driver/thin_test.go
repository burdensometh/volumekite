package driver

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"volumekite/ledger"
)

func openThinDevice(t *testing.T, d *Local, id string, bytes int64) {
	t.Helper()
	req := CreateRequest{Key: "create-" + id, Layout: Layout{ID: id, Bytes: bytes, Thin: true}}
	if _, err := d.Create(req); err != nil {
		t.Fatal(err)
	}
}

func TestThinDeviceZeroReadAndBlockAccounting(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	openThinDevice(t, d, "d-7", 4*ledger.BlockSize)
	access := Access{Node: "n1", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a1", Device: "d-7", Target: access}); err != nil {
		t.Fatal(err)
	}
	// Unwritten regions read as zeros without any allocation.
	out := make([]byte, 64)
	if err := d.Read("d-7", access, 100, out); err != nil {
		t.Fatal(err)
	}
	for _, b := range out {
		if b != 0 {
			t.Fatal("unwritten thin region was not zero")
		}
	}
	blocks, err := d.AllocatedBlocks("d-7")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 0 {
		t.Fatalf("reads allocated blocks: %v", blocks)
	}
	payload := bytes.Repeat([]byte{7}, 128)
	if _, err := d.ThinWrite("d-7", access, ledger.BlockSize+10, payload); err != nil {
		t.Fatal(err)
	}
	blocks, err = d.AllocatedBlocks("d-7")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0] != 1 {
		t.Fatalf("expected only block 1 allocated, got %v", blocks)
	}
	// Rewriting the same block must not allocate anything new.
	rewrite, err := d.ThinWrite("d-7", access, ledger.BlockSize+20, payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(rewrite.NewBlocks) != 0 {
		t.Fatalf("rewrite allocated new blocks: %v", rewrite.NewBlocks)
	}
	// Writes past the logical end are rejected before touching the bitmap.
	if _, err := d.ThinWrite("d-7", access, 4*ledger.BlockSize-1, []byte{1, 2}); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatalf("want invalid beyond-logical write, got %v", err)
	}
	// Thick device refuses thin operations and vice versa.
	thick := CreateRequest{Key: "create-d-8", Layout: Layout{ID: "d-8", Bytes: ledger.BlockSize}}
	if _, err := d.Create(thick); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "a2", Device: "d-8", Target: Access{Node: "n1", Epoch: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ThinWrite("d-8", Access{Node: "n1", Epoch: 1}, 0, []byte{1}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("thin write on thick device: %v", err)
	}
}

func TestThinWriteBitmapPersistsAcrossReopen(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	openThinDevice(t, d, "d-3", 2*ledger.BlockSize)
	access := Access{Node: "n1", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a1", Device: "d-3", Target: access}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ThinWrite("d-3", access, 0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	// A brand new driver over the same directory must recover the bitmap.
	reopened, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := reopened.AllocatedBlocks("d-3")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0] != 0 {
		t.Fatalf("bitmap did not survive reopen: %v", blocks)
	}
	info, err := reopened.Describe("d-3")
	if err != nil || !info.Thin || info.Bytes != 2*ledger.BlockSize {
		t.Fatalf("layout lost thin mode: %+v %v", info, err)
	}
}

func TestConcurrentFirstWriteAllocatesEachBlockOnce(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	openThinDevice(t, d, "d-4", 64*ledger.BlockSize)
	access := Access{Node: "n1", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a1", Device: "d-4", Target: access}); err != nil {
		t.Fatal(err)
	}
	const writers = 16
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Every writer races on the same single block 0.
			_, err := d.ThinWrite("d-4", access, 0, []byte{byte(i)})
			errs <- err
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	blocks, err := d.AllocatedBlocks("d-4")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0] != 0 {
		t.Fatalf("raced first write allocated %v, want exactly block 0", blocks)
	}
}

func TestTrimPunchesBlocksAndReleasesOnlyReferences(t *testing.T) {
	root := t.TempDir()
	d, err := Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	openThinDevice(t, d, "d-5", 4*ledger.BlockSize)
	access := Access{Node: "n1", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a1", Device: "d-5", Target: access}); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0xAB}, int(ledger.BlockSize))
	for _, block := range []int64{0, 1, 2} {
		if _, err := d.ThinWrite("d-5", access, block*ledger.BlockSize, data); err != nil {
			t.Fatal(err)
		}
	}
	// Trim aligned blocks 1..2; block 0 stays referenced and readable.
	result, err := d.Trim("d-5", access, ledger.BlockSize, 2*ledger.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.ReleasedBlocks) != 2 {
		t.Fatalf("trim released %v", result.ReleasedBlocks)
	}
	blocks, _ := d.AllocatedBlocks("d-5")
	if len(blocks) != 1 || blocks[0] != 0 {
		t.Fatalf("after trim allocation = %v", blocks)
	}
	// The punched region reads back as zeros and block 0 keeps its data.
	zeroes := make([]byte, 32)
	if err := d.Read("d-5", access, ledger.BlockSize+5, zeroes); err != nil {
		t.Fatal(err)
	}
	for _, b := range zeroes {
		if b != 0 {
			t.Fatal("trimmed region was not zeroed")
		}
	}
	kept := make([]byte, 32)
	if err := d.Read("d-5", access, 0, kept); err != nil {
		t.Fatal(err)
	}
	for _, b := range kept {
		if b != 0xAB {
			t.Fatal("trim released a block the volume still references")
		}
	}
	// Trimming an already released range is a harmless no-op.
	again, err := d.Trim("d-5", access, ledger.BlockSize, 2*ledger.BlockSize)
	if err != nil || len(again.ReleasedBlocks) != 0 {
		t.Fatalf("repeat trim = %+v %v", again, err)
	}
	// A partial-edge trim leaves the edge block charged.
	partial, err := d.Trim("d-5", access, 10, ledger.BlockSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(partial.ReleasedBlocks) != 0 {
		t.Fatalf("partial trim released %v", partial.ReleasedBlocks)
	}
	info, err := os.Stat(filepath.Join(root, DevicesDirectory, "d-5", dataFile))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 4*ledger.BlockSize {
		t.Fatal("TRIM changed the logical file size")
	}
}

func TestFencedThinIORejected(t *testing.T) {
	d, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	openThinDevice(t, d, "d-6", ledger.BlockSize)
	old := Access{Node: "n1", Epoch: 1}
	if _, err := d.Connect(ConnectRequest{Key: "a1", Device: "d-6", Target: old}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Connect(ConnectRequest{Key: "a2", Device: "d-6", Target: Access{Node: "n2", Epoch: 2}, Previous: old}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ThinWrite("d-6", old, 0, []byte{1}); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("fenced thin write: %v", err)
	}
	if _, err := d.Trim("d-6", old, 0, ledger.BlockSize); !errors.Is(err, ledger.ErrFenced) {
		t.Fatalf("fenced trim: %v", err)
	}
}
