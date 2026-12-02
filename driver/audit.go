package driver

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"volumekite/ledger"
)

type Finding struct {
	Device string `json:"device"`
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

type Observation struct {
	Device         string    `json:"device"`
	ExpectedBytes  int64     `json:"expectedBytes"`
	Thin           bool      `json:"thin,omitempty"`
	ExpectedBlocks int64     `json:"expectedAllocatedBlocks,omitempty"`
	Present        bool      `json:"present"`
	Physical       *FileInfo `json:"physical,omitempty"`
	Stage          string    `json:"stage"`
}

type AuditReport struct {
	Version      int           `json:"version"`
	Revision     uint64        `json:"revision"`
	Observations []Observation `json:"observations"`
	Findings     []Finding     `json:"findings"`
}

type expectation struct {
	bytes          int64
	thin           bool
	allocatedBytes int64
	first          Access
	second         Access
	alternate      bool
	missing        bool
	present        bool
	stage          string
}

func Audit(directory string, state *ledger.State) (AuditReport, error) {
	report := AuditReport{
		Version: state.Version, Revision: state.Revision,
		Observations: []Observation{}, Findings: []Finding{},
	}
	physical := &Local{directory: filepath.Join(directory, DevicesDirectory)}
	entries, err := os.ReadDir(physical.directory)
	if err != nil {
		return report, err
	}
	expected := expectations(state)
	for _, id := range slices.Sorted(maps.Keys(expected)) {
		report.inspect(physical, id, expected[id])
	}
	for _, entry := range entries {
		if !ledger.ValidDeviceID(entry.Name()) {
			continue
		}
		if _, ok := expected[entry.Name()]; !ok {
			report.add(entry.Name(), "unexpected_device", "no inventory record or provisioning intent")
		}
	}
	return report, nil
}

func expectations(s *ledger.State) map[string]expectation {
	result := make(map[string]expectation, len(s.Volumes)+len(s.Reservations)+len(s.StaticIntents))
	for _, r := range s.Reservations {
		result[r.Volume] = expectation{bytes: r.Bytes, present: true, missing: true, stage: "provisioning"}
	}
	for id, pending := range s.StaticIntents {
		result[id] = expectation{bytes: pending.Spec.Bytes, present: true, missing: true, stage: "registering"}
	}
	for id, volume := range s.Volumes {
		result[id] = expectedVolume(s, volume)
	}
	return result
}

func expectedVolume(s *ledger.State, v ledger.Volume) expectation {
	a := s.Attachments[v.ID]
	old := Access{Node: a.Node, Epoch: a.Epoch}
	if a.Empty() {
		old.Epoch = s.Epochs[v.ID]
	}
	ex := expectation{
		bytes: v.Bytes, thin: v.Thin, allocatedBytes: v.AllocatedBytes,
		first: old, present: true, stage: string(v.Phase),
	}
	if intent, ok := s.AttachIntents[v.ID]; ok {
		ex.alternate = true
		ex.stage = string(intent.Action)
		ex.second = Access{Epoch: intent.Target.Epoch}
		if intent.Action == ledger.Connect {
			ex.second.Node = intent.Target.Node
			if a.Empty() {
				// An initial intent contributes the next epoch without
				// contributing a previous physical receipt.
				ex.first.Epoch = intent.Target.Epoch - 1
			}
		}
	}
	switch v.Phase {
	case ledger.Reclaiming:
		ex.alternate = true
		ex.second = Access{Epoch: old.Epoch}
		ex.missing = v.Reclaim == ledger.Delete
	case ledger.Deleted:
		ex.missing = true
		ex.present = false
	}
	return ex
}

func (r *AuditReport) inspect(d *Local, id string, ex expectation) {
	row := Observation{
		Device: id, ExpectedBytes: ex.bytes, Thin: ex.thin,
		ExpectedBlocks: ledger.AllocatedBlocks(ex.allocatedBytes), Stage: ex.stage,
	}
	defer func() {
		r.Observations = append(r.Observations, row)
	}()
	path := filepath.Join(d.directory, id)
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		if !ex.missing {
			r.add(id, "missing_device", "device is required by the ledger")
		}
		return
	} else if err != nil {
		r.add(id, "unreadable_device", err.Error())
		return
	}
	row.Present = true
	if !ex.present {
		r.add(id, "device_after_delete", "deleted inventory must no longer have a live device directory")
		return
	}
	info, err := d.inspect(id)
	if err != nil {
		r.add(id, "device_layout", err.Error())
		return
	}
	row.Physical = &info
	if info.Layout.Bytes != ex.bytes {
		r.add(id, "capacity_mismatch", fmt.Sprintf("device has %d bytes, expected %d", info.Layout.Bytes, ex.bytes))
	}
	if info.Layout.Thin != ex.thin {
		r.add(id, "provisioning_mismatch", fmt.Sprintf("device thin=%v, ledger thin=%v", info.Layout.Thin, ex.thin))
	}
	if ex.thin && int64(len(info.Allocated))*ledger.BlockSize != ex.allocatedBytes {
		r.add(id, "allocation_mismatch", fmt.Sprintf(
			"device charges %d blocks, ledger records %d bytes",
			len(info.Allocated), ex.allocatedBytes))
	}
	if info.Access != ex.first && (!ex.alternate || info.Access != ex.second) {
		r.add(id, "attachment_mismatch", fmt.Sprintf("device marker is %+v; expected ledger frontier %s", info.Access, ex.stage))
	}
}

func (r *AuditReport) add(id, kind, detail string) {
	r.Findings = append(r.Findings, Finding{Device: id, Kind: kind, Detail: detail})
}
