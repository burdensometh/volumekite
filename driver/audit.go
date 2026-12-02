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
	Device        string    `json:"device"`
	ExpectedBytes int64     `json:"expectedBytes"`
	Present       bool      `json:"present"`
	Physical      *FileInfo `json:"physical,omitempty"`
	Stage         string    `json:"stage"`
}

type AuditReport struct {
	Version      int           `json:"version"`
	Revision     uint64        `json:"revision"`
	Observations []Observation `json:"observations"`
	Findings     []Finding     `json:"findings"`
}

type expectation struct {
	bytes         int64
	first         Access
	second        Access
	alternate     bool
	missing       bool
	present       bool
	stage         string
	shared        bool
	readers       []Access
	writer        Access
	hasWriter     bool
	secondReaders []Access
	secondEpoch   uint64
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
	ex := expectation{bytes: v.Bytes, present: true, stage: string(v.Phase)}
	if v.SharedRead {
		return expectedShared(s, v, ex)
	}
	a := s.Attachments[v.ID]
	old := Access{Node: a.Node, Epoch: a.Epoch}
	if a.Empty() {
		old.Epoch = s.Epochs[v.ID]
	}
	ex.first = old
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

func expectedShared(s *ledger.State, v ledger.Volume, ex expectation) expectation {
	ex.shared = true
	ex.readers = readerAccesses(s.SharedAttachments, v.ID)
	ex.first = Access{Epoch: s.Epochs[v.ID]}
	if w := s.Attachments[v.ID]; !w.Empty() {
		ex.hasWriter = true
		ex.writer = Access{Node: w.Node, Epoch: w.Epoch}
	}
	if r, ok := s.Reclaims[v.Claim]; ok && v.Phase == ledger.Reclaiming && r.Shared {
		// Reclaim removes the readers in order; accept either the
		// committed set or a prefix of it at the same frontier.
		ex.alternate = true
		ex.secondEpoch = r.SharedEpoch
		ex.secondReaders = []Access{}
		for _, a := range r.SharedReaders {
			ex.secondReaders = append(ex.secondReaders, Access{Node: a.Node, Epoch: a.Epoch, ReadOnly: true})
		}
	}
	if intent, ok := s.AttachIntents[v.ID]; ok {
		ex.stage = string(intent.Action)
		ex.alternate = true
		ex.secondEpoch = intent.Target.Epoch
		switch intent.Action {
		case ledger.AttachShared:
			ex.secondReaders = append(slices.Clone(ex.readers), Access{Node: intent.Target.Node, Epoch: intent.Target.Epoch, ReadOnly: true})
		case ledger.DetachShared:
			ex.secondReaders = readerAccessesWithout(s.SharedAttachments, v.ID, intent.Target)
		case ledger.Disconnect:
			ex.secondReaders = []Access{}
		}
	}
	switch v.Phase {
	case ledger.Reclaiming:
		ex.missing = v.Reclaim == ledger.Delete
	case ledger.Deleted:
		ex.missing = true
		ex.present = false
	}
	return ex
}

func (r *AuditReport) inspect(d *Local, id string, ex expectation) {
	row := Observation{Device: id, ExpectedBytes: ex.bytes, Stage: ex.stage}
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
	if ex.shared {
		if ex.hasWriter {
			tombstone := Access{Epoch: ex.writer.Epoch}
			if len(info.Readers) != 0 ||
				(info.Access != ex.writer && (!ex.alternate || info.Access != tombstone)) {
				r.add(id, "attachment_mismatch", fmt.Sprintf("device marker is %+v; expected writer %+v", info.Access, ex.writer))
			}
			return
		}
		if info.Access.Node != "" {
			r.add(id, "attachment_mismatch", "shared-read device must not carry an exclusive attachment")
			return
		}
		readersOK := sameAccesses(info.Readers, ex.readers) ||
			(ex.alternate && (sameAccesses(info.Readers, ex.secondReaders) || suffixOf(info.Readers, ex.secondReaders)))
		epochOK := info.Access.Epoch == ex.first.Epoch || (ex.alternate && info.Access.Epoch == ex.secondEpoch)
		if !readersOK || !epochOK {
			r.add(id, "attachment_mismatch", fmt.Sprintf("device marker is epoch %d readers %+v; expected epoch %d readers %+v (%s)",
				info.Access.Epoch, info.Readers, ex.first.Epoch, ex.readers, ex.stage))
		}
		return
	}
	if info.Access != ex.first && (!ex.alternate || info.Access != ex.second) {
		r.add(id, "attachment_mismatch", fmt.Sprintf("device marker is %+v; expected ledger frontier %s", info.Access, ex.stage))
	}
}

func sameAccesses(got, want []Access) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func suffixOf(got, want []Access) bool {
	if len(got) > len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[len(want)-len(got)+i] {
			return false
		}
	}
	return true
}

func (r *AuditReport) add(id, kind, detail string) {
	r.Findings = append(r.Findings, Finding{Device: id, Kind: kind, Detail: detail})
}

func readerAccesses(shared map[string]ledger.Attachment, id string) []Access {
	result := []Access{}
	for _, a := range shared {
		if a.Volume == id {
			result = append(result, Access{Node: a.Node, Epoch: a.Epoch, ReadOnly: true})
		}
	}
	slices.SortFunc(result, compareAccess)
	return result
}

func readerAccessesWithout(shared map[string]ledger.Attachment, id string, gone ledger.Attachment) []Access {
	result := []Access{}
	for _, a := range shared {
		if a.Volume == id && a.AttachKey != gone.AttachKey {
			result = append(result, Access{Node: a.Node, Epoch: a.Epoch, ReadOnly: true})
		}
	}
	slices.SortFunc(result, compareAccess)
	return result
}
