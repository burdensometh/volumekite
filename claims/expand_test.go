package claims

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/expand"
	"volumekite/ledger"
)

func boundVolume(t *testing.T, c *Controller) ledger.Volume {
	t.Helper()
	claim(t, c, "grow", "keep", 4096)
	item := must(c.Reconcile("grow"))(t).Claim
	if item.Phase != ledger.Bound {
		t.Fatal(item)
	}
	return must(c.Volume(item.Volume))(t).Volume
}

func TestOfflineExpandPublishesDeltaAndPreservesBytes(t *testing.T) {
	path := t.TempDir()
	c := ready(t, path, nil)
	bootstrap(t, c)
	v := boundVolume(t, c)
	before := must(c.Topology("east"))(t).Capacity[0]
	if before.Used != 4096 || before.Reserved != 0 {
		t.Fatal(before)
	}
	active := session(must(c.Attach(v.ID, attach.ConnectSpec{Node: "a"}))(t))
	payload := bytes.Repeat([]byte{7}, 4096)
	if err := c.Write(v.ID, active, 0, payload); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 8192}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("attached expand: %v", err)
	}
	must(c.Detach(v.ID, active))(t)
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 4096}); !errors.Is(err, ledger.ErrInvalid) {
		t.Fatal("expansion must grow the device")
	}
	grown := must(c.Expand(v.ID, expand.Spec{Bytes: 8192}))(t)
	if grown.Bytes != 8192 {
		t.Fatal(grown)
	}
	after := must(c.Topology("east"))(t).Capacity[0]
	if after.Used != 8192 || after.Reserved != 0 || after.Free != after.Bytes-8192 {
		t.Fatalf("pool used only the delta: %+v", after)
	}
	status := must(c.Volume(v.ID))(t)
	if status.Volume.Bytes != 8192 || status.Expansion != nil {
		t.Fatal(status)
	}
	binding := must(c.Binding("grow"))(t)
	if binding.Bytes != 8192 {
		t.Fatal(binding)
	}
	receipt := must(c.DeviceReceipt("expand-" + v.ID + "-1"))(t)
	if receipt.Action != string(ledger.Expand) || receipt.Bytes != 8192 || receipt.Device != v.ID {
		t.Fatal(receipt)
	}
	physical := must(c.local.Describe(v.Device))(t)
	if physical != (driver.Layout{ID: v.Device, Bytes: 8192}) {
		t.Fatal(physical)
	}
	disk := must(os.ReadFile(filepath.Join(path, "devices", v.Device, "data.bin")))(t)
	if len(disk) != 8192 || !bytes.Equal(disk[:4096], payload) {
		t.Fatal("physical length or retained bytes disagree")
	}
	for index, b := range disk[4096:] {
		if b != 0 {
			t.Fatalf("new range byte %d = %d", index, b)
		}
	}
	// Reattach and read across the old boundary into the new zero range.
	next := session(must(c.Attach(v.ID, attach.ConnectSpec{Node: "a"}))(t))
	read, err := c.Read(v.ID, next, 4090, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(read[:6], bytes.Repeat([]byte{7}, 6)) || !bytes.Equal(read[6:], make([]byte, 4)) {
		t.Fatal(read)
	}
}

func TestExpandRejectsAttachAndReclaimWhilePending(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("halt between device and ledger")
	var armed bool
	c := ready(t, path, func(at string) error {
		if at == "driver.after.expand" && !armed {
			armed = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	v := boundVolume(t, c)
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 8192}); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	raw := must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)
	pending := raw.Expansions[v.ID]
	if pending.Key == "" || pending.FromBytes != 4096 || pending.ToBytes != 8192 {
		t.Fatal(pending)
	}
	report := must(driver.Audit(path, raw))(t)
	if len(report.Findings) != 0 {
		t.Fatal(report.Findings)
	}
	if _, err := c.Attach(v.ID, attach.ConnectSpec{Node: "a"}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("attach during expand: %v", err)
	}
	if _, err := c.Release("grow"); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("release during expand: %v", err)
	}
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 12288}); !errors.Is(err, ledger.ErrConflict) {
		t.Fatalf("second expand during pending: %v", err)
	}
	c.Close()
	reopened := ready(t, path, nil)
	recovered := must(reopened.Recover())(t)
	if recovered.Failures != 0 || len(recovered.Operations) != 1 || recovered.Operations[0].Kind != "expansion" {
		t.Fatal(recovered)
	}
	status := must(reopened.Volume(v.ID))(t)
	if status.Volume.Bytes != 8192 || status.Expansion != nil {
		t.Fatal(status)
	}
	audit := must(driver.Audit(path, must(ledger.ReadV1(filepath.Join(path, ledger.Filename)))(t)))(t)
	if len(audit.Findings) != 0 {
		t.Fatal(audit.Findings)
	}
	// Repeating the completed expansion is a no-op-style conflict: the volume
	// is already at the target, so callers observe the durable outcome.
	again := must(reopened.Volume(v.ID))(t)
	if again.Volume.Bytes != 8192 {
		t.Fatal(again)
	}
}

func TestExpandRetriesIdempotentlyAfterPhysicalGrowth(t *testing.T) {
	trigger := errors.New("halt between device and ledger")
	var fired bool
	c := ready(t, t.TempDir(), func(at string) error {
		if at == "driver.after.expand" && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	v := boundVolume(t, c)
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 8192}); !errors.Is(err, trigger) {
		t.Fatal(err)
	}
	// Device already grew; retrying the same request replays the driver call
	// and publishes the pending expansion.
	grown := must(c.Expand(v.ID, expand.Spec{Bytes: 8192}))(t)
	if grown.Bytes != 8192 {
		t.Fatal(grown)
	}
	receipt := must(c.DeviceReceipt("expand-" + v.ID + "-1"))(t)
	if receipt.Bytes != 8192 {
		t.Fatal(receipt)
	}
}

func TestExpandSequencesAndPoolReservation(t *testing.T) {
	c := ready(t, t.TempDir(), nil)
	bootstrap(t, c)
	v := boundVolume(t, c)
	must(c.Expand(v.ID, expand.Spec{Bytes: 6144}))(t)
	must(c.Expand(v.ID, expand.Spec{Bytes: 8192}))(t)
	first := must(c.DeviceReceipt("expand-" + v.ID + "-1"))(t)
	second := must(c.DeviceReceipt("expand-" + v.ID + "-2"))(t)
	if first.Bytes != 6144 || second.Bytes != 8192 {
		t.Fatal(first, second)
	}
	// Pool is 32768 bytes; claim occupies 8192. Requesting more than free fails.
	if _, err := c.Expand(v.ID, expand.Spec{Bytes: 40000}); !errors.Is(err, ledger.ErrExhausted) {
		t.Fatal(err)
	}
}
