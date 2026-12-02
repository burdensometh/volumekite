package ledger

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDecodeAcceptsStateWithoutSnapshotCollections(t *testing.T) {
	// A v1 file written before snapshots existed simply omits the new keys.
	var document map[string]any
	encoded, err := json.Marshal(NewState())
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"snapshots", "snapAttachments", "snapAttachIntents", "snapEpochs"} {
		delete(document, key)
	}
	legacy, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	state, err := DecodeV1(strings.NewReader(string(legacy)))
	if err != nil {
		t.Fatalf("legacy v1 without snapshot collections: %v", err)
	}
	if state.Snapshots == nil || state.SnapAttachments == nil || state.SnapAttachIntents == nil || state.SnapEpochs == nil {
		t.Fatal("legacy decode did not seed empty snapshot collections")
	}
}

func TestSnapshotCollectionsSurviveRoundTrip(t *testing.T) {
	state := NewState()
	state.Revision = 1
	state.Events = []Event{{Revision: 1, Kind: "test", Resource: "x", At: time.Unix(1, 0).UTC()}}
	// Minimal valid volume-free snapshot is rejected (needs a volume), so this
	// only exercises collection encoding/decoding through Validate.
	var buffer strings.Builder
	if err := EncodeV1(&buffer, state); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buffer.String(), `"snapshots": {}`) {
		t.Fatalf("snapshot collection not encoded: %s", buffer.String())
	}
	if _, err := DecodeV1(strings.NewReader(buffer.String())); err != nil {
		t.Fatal(err)
	}
}
