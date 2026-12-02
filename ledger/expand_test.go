package ledger

import (
	"errors"
	"testing"
)

func TestParseExpandKey(t *testing.T) {
	cases := []struct {
		key string
		id  string
		seq uint64
		ok  bool
	}{
		{"expand-d-1-1", "d-1", 1, true},
		{"expand-s-ready-3", "s-ready", 3, true},
		{"create-d-1", "", 0, false},
		{"expand-d-1", "", 0, false},
		{"expand-d-1-0", "", 0, false},
		{"attach-d-1-1", "", 0, false},
	}
	for _, tc := range cases {
		id, seq, ok := ParseExpandKey(tc.key)
		if ok != tc.ok || id != tc.id || seq != tc.seq {
			t.Fatalf("ParseExpandKey(%q) = %q,%d,%v want %q,%d,%v", tc.key, id, seq, ok, tc.id, tc.seq, tc.ok)
		}
	}
}

func TestPoolUsageReservesExpansionDelta(t *testing.T) {
	s := NewState()
	s.Pools["p1"] = Pool{Name: "p1", Zone: "east", Bytes: 1000}
	volume := Volume{ID: "d-1", Pool: "p1", Zone: "east", Bytes: 100, Phase: Allocated}
	s.Volumes["d-1"] = volume
	s.Expansions["d-1"] = ExpandIntent{
		Key: "expand-d-1-1", Volume: "d-1", Pool: "p1", FromBytes: 100, ToBytes: 250,
	}
	usage, err := s.PoolUsage()
	if err != nil {
		t.Fatal(err)
	}
	pool := usage["p1"]
	// Existing 100 stays in use; the 150-byte growth delta is reserved.
	if pool.Used != 100 || pool.Reserved != 150 || pool.Free != 750 {
		t.Fatalf("got used=%d reserved=%d free=%d", pool.Used, pool.Reserved, pool.Free)
	}
	// After publication the delta moves from reserved into the used charge.
	volume.Bytes = 250
	s.Volumes["d-1"] = volume
	delete(s.Expansions, "d-1")
	usage, _ = s.PoolUsage()
	pool = usage["p1"]
	if pool.Used != 250 || pool.Reserved != 0 || pool.Free != 750 {
		t.Fatalf("got used=%d reserved=%d free=%d", pool.Used, pool.Reserved, pool.Free)
	}
}

func TestExpansionDeltaRejectsPoolOverflow(t *testing.T) {
	s := NewState()
	s.Pools["p1"] = Pool{Name: "p1", Zone: "east", Bytes: 200}
	s.Volumes["d-1"] = Volume{ID: "d-1", Pool: "p1", Zone: "east", Bytes: 100, Phase: Allocated}
	// Growth of 150 on top of 100 exceeds the 200-byte pool.
	s.Expansions["d-1"] = ExpandIntent{
		Key: "expand-d-1-1", Volume: "d-1", Pool: "p1", FromBytes: 100, ToBytes: 250,
	}
	if _, err := s.PoolUsage(); !errors.Is(err, ErrExhausted) {
		t.Fatalf("got %v, want exhausted", err)
	}
}
