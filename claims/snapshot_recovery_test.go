package claims

import (
	"bytes"
	"errors"
	"testing"

	"volumekite/attach"
	"volumekite/ledger"
	"volumekite/snapshot"
)

// TestSnapshotCreateRecovery drives a snapshot create to a fault point and
// then reopens and resends the create (a lost reply). The result must be
// exactly one snapshot, readable, and pinned to the state at the retry. No
// crash point may leave a duplicate or an unreadable snapshot.
func TestSnapshotCreateRecovery(t *testing.T) {
	for _, point := range []string{
		"driver.before.snapshot.create",
		"driver.after.snapshot.create",
		"ledger.before.snapshot.publish",
	} {
		t.Run(point, func(t *testing.T) {
			path := t.TempDir()
			trigger := errors.New("fixture interrupted")
			var fired bool
			hook := func(at string) error {
				if at == point && !fired {
					fired = true
					return trigger
				}
				return nil
			}
			c := ready(t, path, hook)
			bootstrap(t, c)
			claim(t, c, "keep", "keep", 8192)
			item := must(c.Reconcile("keep"))(t).Claim
			live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
			if err := c.Write(item.Volume, live, 0, bytes.Repeat([]byte{5}, 8192)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "cut"}); !errors.Is(err, trigger) {
				t.Fatalf("expected interruption at %s: %v", point, err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := ready(t, path, nil)
			if report := must(reopened.Recover())(t); report.Failures != 0 {
				t.Fatal(report)
			}
			// The retried request must not find a duplicate left by the crash.
			if list, err := reopened.Snapshots(item.Volume); err != nil || len(list) != 0 {
				t.Fatalf("crash published a snapshot without confirmation: %+v %v", list, err)
			}
			liveAgain := session(must(reopened.Attach(item.Volume, attach.ConnectSpec{Node: "b", Previous: &live}))(t))
			want := bytes.Repeat([]byte{7}, 8192)
			if err := reopened.Write(item.Volume, liveAgain, 0, want); err != nil {
				t.Fatal(err)
			}
			created := must(reopened.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "cut"}))(t)
			if created.Name != "cut" || created.Volume != item.Volume {
				t.Fatal(created)
			}
			// A second resend of the same request returns the same snapshot.
			again := must(reopened.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "cut"}))(t)
			if again != created {
				t.Fatalf("resend duplicated the snapshot: %+v %+v", created, again)
			}
			if list, err := reopened.Snapshots(item.Volume); err != nil || len(list) != 1 {
				t.Fatalf("expected exactly one snapshot, got %+v %v", list, err)
			}
			if err := reopened.Write(item.Volume, liveAgain, 0, bytes.Repeat([]byte{8}, 8192)); err != nil {
				t.Fatal(err)
			}
			reader := must(reopened.SnapshotAttach(item.Volume, "cut", snapshot.ConnectSpec{Node: "a"}))(t)
			got := must(reopened.SnapshotRead(item.Volume, "cut", attach.Credential{
				Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token,
			}, 0, 8192))(t)
			if !bytes.Equal(got, want) {
				t.Fatalf("snapshot boundary drifted after recovery")
			}
		})
	}
}

func TestSnapshotDeleteRecoveryKeepsOtherSnapshot(t *testing.T) {
	path := t.TempDir()
	trigger := errors.New("fixture interrupted")
	var fired bool
	point := "driver.before.snapshot.delete"
	c := ready(t, path, func(at string) error {
		if at == point && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 4096)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "keep-me"}))(t)
	if err := c.Write(item.Volume, live, 0, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "drop-me"}))(t)
	if _, err := c.SnapshotDelete(item.Volume, "drop-me"); !errors.Is(err, trigger) {
		t.Fatalf("expected delete interruption: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	list, err := reopened.Snapshots(item.Volume)
	if err != nil || len(list) != 1 || list[0].Name != "keep-me" {
		t.Fatalf("after delete recovery: %+v %v", list, err)
	}
	reader := must(reopened.SnapshotAttach(item.Volume, "keep-me", snapshot.ConnectSpec{Node: "b"}))(t)
	got := must(reopened.SnapshotRead(item.Volume, "keep-me", attach.Credential{
		Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token,
	}, 0, 2))(t)
	if string(got) != "v1" {
		t.Fatalf("surviving snapshot boundary wrong: %q", got)
	}
}

func TestSnapshotAttachRecovery(t *testing.T) {
	point := "ledger.before.snapshot.attach.publish"
	path := t.TempDir()
	trigger := errors.New("fixture interrupted")
	var fired bool
	c := ready(t, path, func(at string) error {
		if at == point && !fired {
			fired = true
			return trigger
		}
		return nil
	})
	bootstrap(t, c)
	claim(t, c, "keep", "keep", 4096)
	item := must(c.Reconcile("keep"))(t).Claim
	live := session(must(c.Attach(item.Volume, attach.ConnectSpec{Node: "a"}))(t))
	if err := c.Write(item.Volume, live, 0, []byte("bytes")); err != nil {
		t.Fatal(err)
	}
	must(c.SnapshotCreate(item.Volume, snapshot.CreateSpec{Name: "s"}))(t)
	if _, err := c.SnapshotAttach(item.Volume, "s", snapshot.ConnectSpec{Node: "b"}); !errors.Is(err, trigger) {
		t.Fatalf("expected attach interruption: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := ready(t, path, nil)
	if report := must(reopened.Recover())(t); report.Failures != 0 {
		t.Fatal(report)
	}
	// Retrying the same attach returns the recovered credential.
	reader := must(reopened.SnapshotAttach(item.Volume, "s", snapshot.ConnectSpec{Node: "b"}))(t)
	if reader.Node != "b" || reader.Epoch == 0 {
		t.Fatal(reader)
	}
	got := must(reopened.SnapshotRead(item.Volume, "s", attach.Credential{
		Node: reader.Node, Epoch: reader.Epoch, Token: reader.Token,
	}, 0, 5))(t)
	if string(got) != "bytes" {
		t.Fatalf("read after attach recovery: %q", got)
	}
}

var _ = ledger.ErrConflict
