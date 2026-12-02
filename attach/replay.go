package attach

import (
	"errors"
	"fmt"
	"io/fs"

	"volumekite/driver"
	"volumekite/ledger"
)

func (m *Manager) repliedHandoff(active ledger.Attachment, previous Credential) (bool, error) {
	var acknowledged bool
	err := m.store.Inspect(func(s *ledger.State) error {
		change := s.AttachmentChanges[active.AttachKey]
		acknowledged = change.Action == ledger.Connect &&
			change.Previous.Matches(previous.Node, previous.Epoch, previous.Token)
		return nil
	})
	return acknowledged, err
}

func (m *Manager) repliedDetach(key string, previous Credential) (ledger.DeviceReceipt, error) {
	var receipt ledger.DeviceReceipt
	err := m.store.Inspect(func(s *ledger.State) error {
		change := s.AttachmentChanges[key]
		if change.Action != ledger.Disconnect || !change.Previous.Matches(previous.Node, previous.Epoch, previous.Token) {
			return fmt.Errorf("%w: attachment credential is not current", ledger.ErrFenced)
		}
		receipt = s.DeviceReceipts[key]
		return nil
	})
	return receipt, err
}

// ReconcileActive verifies the physical device behind a volume's committed
// attachment. A device whose directory is temporarily missing moves the
// volume into the durable recoverable-outage state; its binding, attachment
// identity and capacity charge stay untouched. Once the device returns with
// the same layout and attachment marker, a later recheck clears the outage
// and the original attachment keeps serving the same bytes.
func (m *Manager) ReconcileActive(id string) (outage bool, err error) {
	var volume ledger.Volume
	var active ledger.Attachment
	var busy bool
	err = m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		if volume.ID == "" {
			return fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
		}
		active = s.Attachments[id]
		// Pending attach transitions and in-flight reclaims own the device
		// through their own durable intent and recovery path.
		busy = s.AttachIntents[id].Key != ""
		if !busy && volume.Claim != "" {
			_, busy = s.Reclaims[volume.Claim]
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if active.Empty() || busy || volume.Phase != ledger.Allocated {
		// Only committed, steady-state attachments own a device that can go
		// into a recoverable outage.
		return false, nil
	}
	return m.reconcileActive(volume, active)
}

func (m *Manager) reconcileActive(volume ledger.Volume, active ledger.Attachment) (bool, error) {
	id := volume.ID
	layout, err := m.device.Describe(volume.Device)
	missing := errors.Is(err, fs.ErrNotExist)
	if err != nil && !missing {
		return false, fmt.Errorf("describe device %s: %w", volume.Device, err)
	}

	var alreadyOpen bool
	if err := m.store.Inspect(func(s *ledger.State) error {
		_, alreadyOpen = s.DeviceOutages[id]
		return nil
	}); err != nil {
		return false, err
	}

	if missing {
		if alreadyOpen {
			return true, nil
		}
		err := m.store.Update("outage.begin", id, func(s *ledger.State) error {
			if s.Attachments[id] != active || s.AttachIntents[id].Key != "" || s.Volumes[id] != volume {
				return fmt.Errorf("%w: attachment precondition changed for %q", ledger.ErrConflict, id)
			}
			if _, exists := s.DeviceOutages[id]; exists {
				return nil
			}
			s.DeviceOutages[id] = ledger.DeviceOutage{
				Volume:    id,
				Device:    volume.Device,
				Node:      active.Node,
				Epoch:     active.Epoch,
				AttachKey: active.AttachKey,
				Since:     m.store.Clock().UTC(),
			}
			return nil
		})
		return err == nil, err
	}

	// The device is present. A wrong layout or a marker that no longer matches
	// the committed attachment is a genuine conflict, not a transient outage:
	// keep the volume frozen rather than silently serving foreign bytes.
	if layout != (driver.Layout{ID: volume.Device, Bytes: volume.Bytes}) {
		return alreadyOpen, fmt.Errorf("%w: device layout no longer matches volume %q", ledger.ErrConflict, id)
	}
	marker, err := m.device.Marker(volume.Device)
	if err != nil {
		return alreadyOpen, fmt.Errorf("read attachment marker for %q: %w", id, err)
	}
	expected := driver.Access{Node: active.Node, Epoch: active.Epoch}
	if marker != expected {
		return alreadyOpen, fmt.Errorf("%w: device marker %+v no longer matches attachment of %q", ledger.ErrConflict, marker, id)
	}
	if !alreadyOpen {
		return false, nil
	}
	err = m.store.Update("outage.clear", id, func(s *ledger.State) error {
		outage, ok := s.DeviceOutages[id]
		if !ok {
			return nil
		}
		if s.Attachments[id] != active || outage.AttachKey != active.AttachKey ||
			outage.Device != volume.Device || s.Volumes[id] != volume {
			return fmt.Errorf("%w: outage %q no longer matches its attachment", ledger.ErrConflict, id)
		}
		delete(s.DeviceOutages, id)
		return nil
	})
	return false, err
}
