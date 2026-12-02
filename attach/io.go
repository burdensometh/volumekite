package attach

import (
	"fmt"

	"volumekite/ledger"
)

const MaxTransfer = 1 << 20

func (m *Manager) Read(id string, c Credential, offset int64, length int) ([]byte, error) {
	v, a, err := m.session(id, c)
	if err != nil {
		return nil, err
	}
	if length < 0 || length > MaxTransfer || offset < 0 || offset > v.Bytes || int64(length) > v.Bytes-offset {
		return nil, fmt.Errorf("%w: read outside the volume or transfer limit", ledger.ErrInvalid)
	}
	result := make([]byte, length)
	if err := m.device.Read(v.Device, deviceAccess(a), offset, result); err != nil {
		return nil, fmt.Errorf("read volume %s: %w", id, err)
	}
	return result, nil
}

func (m *Manager) Write(id string, c Credential, offset int64, data []byte) error {
	v, a, err := m.session(id, c)
	if err != nil {
		return err
	}
	if len(data) > MaxTransfer || offset < 0 || offset > v.Bytes || int64(len(data)) > v.Bytes-offset {
		return fmt.Errorf("%w: write outside the volume or transfer limit", ledger.ErrInvalid)
	}
	if !v.Thin {
		if err := m.device.Write(v.Device, deviceAccess(a), offset, data); err != nil {
			return fmt.Errorf("write volume %s: %w", id, err)
		}
		return nil
	}
	return m.thinWrite(v, a, offset, data)
}

// thinReservation is a pool charge held while one thin write is in flight.
type thinReservation struct {
	volumeID string
	plan     ledger.AllocationPlan
}

// thinWrite orders the allocation so the pool capacity race is decided inside
// a single ledger transaction before any device mutation:
//
//  1. the ledger consults the volume's live allocated block list and funds
//     exactly the blocks this write newly touches (the loser of a concurrent
//     first-write race sees the block already funded and bills nothing; a
//     pool that cannot pay rejects the whole write with ErrExhausted),
//  2. the driver then persists data plus its bitmap under the per-device
//     lock, which makes the same block decision independently,
//  3. a driver failure refunds the reservation, so the failed write nets
//     zero pool bytes and never leaves a half-written allocation.
//
// The caller (Controller) holds the lifecycle write lock across this path,
// which is what makes the ledger decision and the driver decision one
// serialized ordering.
func (m *Manager) thinWrite(v ledger.Volume, a ledger.Attachment, offset int64, data []byte) error {
	var plan ledger.AllocationPlan
	err := m.store.Update("thin.reserve", v.ID, func(s *ledger.State) error {
		live := s.Volumes[v.ID]
		if live.ID == "" || !live.Thin || live.Phase != ledger.Allocated {
			return fmt.Errorf("%w: thin volume %q changed before its write committed", ledger.ErrConflict, v.ID)
		}
		var err error
		plan, err = s.ReserveThinWrite(v.ID, offset, int64(len(data)))
		return err
	})
	if err != nil {
		return fmt.Errorf("write volume %s: %w", v.ID, err)
	}
	if _, err := m.device.ThinWrite(v.Device, deviceAccess(a), offset, data); err != nil {
		if plan.ChargeBytes != 0 {
			if refundErr := m.refund(thinReservation{volumeID: v.ID, plan: plan}); refundErr != nil {
				return fmt.Errorf("write volume %s: %w (refund failed: %v)", v.ID, err, refundErr)
			}
		}
		return fmt.Errorf("write volume %s: %w", v.ID, err)
	}
	return nil
}

// refund returns a reservation whose physical allocation never committed.
// It tolerates an already-released charge because the failure window may
// overlap a controller restart reconciliation.
func (m *Manager) refund(r thinReservation) error {
	return m.store.Update("thin.refund", r.volumeID, func(s *ledger.State) error {
		s.RefundThinWrite(r.volumeID, r.plan)
		return nil
	})
}

// Trim deallocates whole blocks fully inside the range. Partially covered
// blocks are untouched, and only blocks this volume currently references can
// be released, so capacity backing another volume is never returned.
func (m *Manager) Trim(id string, c Credential, offset, length int64) (TrimReceipt, error) {
	v, a, err := m.session(id, c)
	if err != nil {
		return TrimReceipt{}, err
	}
	// Authorize before any range short-circuit so a stale attachment is
	// fenced even for a trim that releases nothing.
	if !c.matches(a) {
		return TrimReceipt{}, fmt.Errorf("%w: volume %q has no matching active attachment", ledger.ErrFenced, id)
	}
	if !v.Thin {
		return TrimReceipt{}, fmt.Errorf("%w: volume %q is thick-provisioned and cannot trim", ledger.ErrConflict, id)
	}
	if length < 0 || length > MaxTransfer || offset < 0 || offset > v.Bytes || length > v.Bytes-offset {
		return TrimReceipt{}, fmt.Errorf("%w: trim outside the volume or transfer limit", ledger.ErrInvalid)
	}
	result, err := m.device.Trim(v.Device, deviceAccess(a), offset, length)
	if err != nil {
		return TrimReceipt{}, fmt.Errorf("trim volume %s: %w", id, err)
	}
	released := int64(len(result.ReleasedBlocks)) * ledger.BlockSize
	if released == 0 {
		return TrimReceipt{Volume: id, Offset: offset, Length: length}, nil
	}
	err = m.store.Update("thin.trim", id, func(s *ledger.State) error {
		live := s.Volumes[id]
		if live.ID == "" || !live.Thin || live.Phase != ledger.Allocated {
			return fmt.Errorf("%w: thin volume %q changed before its trim committed", ledger.ErrConflict, id)
		}
		return s.ReleaseThinBlocks(id, result.ReleasedBlocks)
	})
	if err != nil {
		return TrimReceipt{}, fmt.Errorf("trim volume %s: %w", id, err)
	}
	return TrimReceipt{
		Volume:         id,
		Offset:         offset,
		Length:         length,
		ReleasedBlocks: int64(len(result.ReleasedBlocks)),
		ReleasedBytes:  released,
	}, nil
}

// TrimReceipt is the published result of one TRIM request.
type TrimReceipt struct {
	Volume         string `json:"volume"`
	Offset         int64  `json:"offset"`
	Length         int64  `json:"length"`
	ReleasedBlocks int64  `json:"releasedBlocks,omitempty"`
	ReleasedBytes  int64  `json:"releasedBytes,omitempty"`
}

func (m *Manager) session(id string, credential Credential) (ledger.Volume, ledger.Attachment, error) {
	var volume ledger.Volume
	var current ledger.Attachment
	err := m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		current = s.Attachments[id]
		if volume.ID == "" {
			return fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
		}
		if volume.Phase != ledger.Allocated || s.AttachIntents[id].Key != "" || !credential.matches(current) {
			return fmt.Errorf("%w: volume %q has no matching active attachment", ledger.ErrFenced, id)
		}
		return nil
	})
	return volume, current, err
}
