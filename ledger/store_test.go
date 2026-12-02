package ledger

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestV1RoundTripAndTransactionVisibility(t *testing.T) {
	dir := t.TempDir()
	var point string
	stop := errors.New("controlled interruption")
	store, err := Open(dir, StoreOptions{
		Clock: func() time.Time { return time.Unix(20, 0) },
		Hook: func(at string) error {
			if at == point {
				return stop
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if other, err := Open(dir, StoreOptions{}); err == nil {
		other.Close()
		t.Fatal("two controllers for one ledger")
	}
	insert := func(s *State) error {
		s.Nodes["east"] = Node{Name: "east", Zone: "zone"}
		return nil
	}
	point = "ledger.before.node"
	if err := store.Update("node", "east", insert); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	p := filepath.Join(dir, Filename)
	initial, err := ReadV1(p)
	if err != nil || initial.Revision != 0 || len(initial.Nodes) != 0 {
		t.Fatalf("before checkpoint leaked: %+v %v", initial, err)
	}
	point = "ledger.after.node"
	if err := store.Update("node", "east", insert); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	loaded, err := ReadV1(p)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Revision != 1 || len(loaded.Nodes) != 1 || len(loaded.Events) != 1 || loaded.Events[0].At.Unix() != 20 {
		t.Fatalf("after checkpoint not visible: %+v", loaded)
	}
	var encoded bytes.Buffer
	if err := EncodeV1(&encoded, loaded); err != nil {
		t.Fatal(err)
	}
	real, err := os.ReadFile(p)
	if err != nil || !bytes.Equal(encoded.Bytes(), real) {
		t.Fatal("raw store format differed from v1 codec", err)
	}
	for _, bad := range []string{
		strings.Replace(encoded.String(), `"version": 1`, `"version": 7`, 1),
		encoded.String() + "{}",
		strings.Replace(encoded.String(), `"nodes"`, `"nodeList"`, 1),
	} {
		if _, err := DecodeV1(strings.NewReader(bad)); err == nil {
			t.Fatalf("unexpectedly accepted invalid data %s", bad)
		}
	}
}

func TestEventRetentionCursor(t *testing.T) {
	state := NewState()
	for i := 10; i <= 12; i++ {
		state.Events = append(state.Events, Event{Revision: uint64(i)})
	}
	if e, cut := state.EventsAfter(0); len(e) != 3 || !cut {
		t.Fatalf("%v %v", e, cut)
	}
	if e, cut := state.EventsAfter(9); len(e) != 3 || cut {
		t.Fatalf("%v %v", e, cut)
	}
	if e, cut := state.EventsAfter(11); len(e) != 1 || cut || e[0].Revision != 12 {
		t.Fatalf("%v %v", e, cut)
	}
	if e, cut := state.EventsAfter(30); len(e) != 0 || cut {
		t.Fatalf("%v %v", e, cut)
	}
}

func TestDecodeLegacyStateWithoutSharedCollection(t *testing.T) {
	var encoded bytes.Buffer
	if err := EncodeV1(&encoded, NewState()); err != nil {
		t.Fatal(err)
	}
	legacy := strings.Replace(encoded.String(), "  \"sharedAttachments\": {},\n", "", 1)
	if legacy == encoded.String() {
		t.Fatal("shared collection was not present to remove")
	}
	state, err := DecodeV1(strings.NewReader(legacy))
	if err != nil || state.SharedAttachments == nil || len(state.SharedAttachments) != 0 {
		t.Fatalf("%+v %v", state, err)
	}
}
