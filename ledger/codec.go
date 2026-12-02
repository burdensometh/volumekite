package ledger

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const Filename = "state.v1.json"
const maxStateBytes = 256 << 20

func ReadV1(path string) (*State, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxStateBytes {
		return nil, fmt.Errorf("state must be a regular file up to %d bytes", maxStateBytes)
	}
	return DecodeV1(file)
}

func DecodeV1(reader io.Reader) (*State, error) {
	d := json.NewDecoder(reader)
	d.DisallowUnknownFields()
	var state State
	if err := d.Decode(&state); err != nil {
		return nil, fmt.Errorf("decode v1 state: %w", err)
	}
	var trailing json.RawMessage
	if err := d.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("v1 state must contain one JSON document")
	}
	// Snapshot collections were added after the first v1 fixtures; a state
	// written before they existed omits them, so seed empty maps rather than
	// rejecting an otherwise valid file.
	state.normalizeCollections()
	if err := state.Validate(); err != nil {
		return nil, fmt.Errorf("validate v1 state: %w", err)
	}
	return &state, nil
}

// normalizeCollections fills any nil collection with an empty map so older v1
// documents that predate a field remain loadable.
func (s *State) normalizeCollections() {
	if s.Snapshots == nil {
		s.Snapshots = make(map[string]Snapshot)
	}
	if s.SnapAttachments == nil {
		s.SnapAttachments = make(map[string]SnapshotAttachment)
	}
	if s.SnapAttachIntents == nil {
		s.SnapAttachIntents = make(map[string]SnapshotAttachIntent)
	}
	if s.SnapEpochs == nil {
		s.SnapEpochs = make(map[string]uint64)
	}
}

func EncodeV1(writer io.Writer, state *State) error {
	if err := state.Validate(); err != nil {
		return err
	}
	return encodeV1(writer, state)
}

func encodeV1(writer io.Writer, state *State) error {
	e := json.NewEncoder(writer)
	e.SetIndent("", "  ")
	return e.Encode(state)
}

// The returned flag is true once the rename made the new snapshot visible.
func writeState(directory string, state *State) (bool, error) {
	temp, err := os.CreateTemp(directory, ".state-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if err := encodeV1(temp, state); err != nil {
		return false, err
	}
	info, err := temp.Stat()
	if err != nil {
		return false, err
	}
	if info.Size() > maxStateBytes {
		return false, fmt.Errorf("v1 state exceeds %d bytes", maxStateBytes)
	}
	if err := temp.Sync(); err != nil {
		return false, err
	}
	if err := temp.Close(); err != nil {
		return false, err
	}
	if err := os.Rename(temp.Name(), filepath.Join(directory, Filename)); err != nil {
		return false, err
	}
	dir, err := os.Open(directory)
	if err != nil {
		return true, err
	}
	defer dir.Close()
	return true, dir.Sync()
}
