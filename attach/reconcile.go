package attach

import (
	"fmt"

	"volumekite/driver"
	"volumekite/ledger"
)

// ReconcileThinVolumes cross-checks every thin volume's ledger charge
// against the device's persisted allocation bitmap. It must run while the
// controller owns the workspace and before new writes are admitted.
//
// Safe crash windows leave the ledger ahead of the device (a reservation
// committed but the bitmap write never landed); those deltas are healed by
// reducing the charge to what the device physically proves. The reverse
// direction — device blocks with no pool charge — can never be produced by
// the reserve-before-write ordering, so it is returned as a hard conflict
// instead of silently inventing capacity.
func (m *Manager) ReconcileThinVolumes() (int, error) {
	type target struct {
		id     string
		blocks []int64
	}
	var targets []target
	err := m.store.Inspect(func(s *ledger.State) error {
		for id, v := range s.Volumes {
			if !v.Thin {
				continue
			}
			blocks, err := m.device.AllocatedBlocks(v.Device)
			if err != nil {
				return fmt.Errorf("inspect thin device %s: %w", id, err)
			}
			targets = append(targets, target{id: id, blocks: blocks})
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	healed := 0
	for _, item := range targets {
		var delta int64
		err := m.store.Update("thin.reconcile", item.id, func(s *ledger.State) error {
			var err error
			delta, err = s.ReconcileThinAllocation(item.id, item.blocks)
			return err
		})
		if err != nil {
			return healed, err
		}
		if delta > 0 {
			healed++
		}
	}
	return healed, nil
}

// AssertThinLayout verifies the two capacity numbers of a thin volume agree
// with its device: logical size against the layout and physical charge
// against the allocation bitmap. Fencing, deletion and reopen all call into
// this so a drifted device cannot be admitted as if nothing changed. Thick
// volumes only check the layout, preserving their original byte accounting.
func (m *Manager) AssertThinLayout(v ledger.Volume) error {
	layout, err := m.device.Describe(v.Device)
	if err != nil {
		return fmt.Errorf("describe device %s: %w", v.Device, err)
	}
	expected := driver.Layout{ID: v.Device, Bytes: v.Bytes, Thin: v.Thin}
	if layout != expected {
		return fmt.Errorf("%w: device layout no longer matches volume %q", ledger.ErrConflict, v.ID)
	}
	if !v.Thin {
		return nil
	}
	blocks, err := m.device.AllocatedBlocks(v.Device)
	if err != nil {
		return fmt.Errorf("inspect allocation of %s: %w", v.Device, err)
	}
	physical := int64(len(blocks)) * ledger.BlockSize
	if physical != v.AllocatedBytes {
		return fmt.Errorf("%w: thin volume %q charges %d bytes but its device holds %d",
			ledger.ErrConflict, v.ID, v.AllocatedBytes, physical)
	}
	return nil
}
