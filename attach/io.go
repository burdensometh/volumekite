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
	if a.ReadOnly {
		return fmt.Errorf("%w: volume %q has no writable attachment", ledger.ErrFenced, id)
	}
	if len(data) > MaxTransfer || offset < 0 || offset > v.Bytes || int64(len(data)) > v.Bytes-offset {
		return fmt.Errorf("%w: write outside the volume or transfer limit", ledger.ErrInvalid)
	}
	if err := m.device.Write(v.Device, deviceAccess(a), offset, data); err != nil {
		return fmt.Errorf("write volume %s: %w", id, err)
	}
	return nil
}

func (m *Manager) session(id string, credential Credential) (ledger.Volume, ledger.Attachment, error) {
	var volume ledger.Volume
	var current ledger.Attachment
	var found bool
	err := m.store.Inspect(func(s *ledger.State) error {
		volume = s.Volumes[id]
		if volume.ID == "" {
			return fmt.Errorf("%w: volume %q", ledger.ErrNotFound, id)
		}
		if volume.Phase != ledger.Allocated || s.AttachIntents[id].Key != "" {
			return fmt.Errorf("%w: volume %q has no matching active attachment", ledger.ErrFenced, id)
		}
		if credential.ReadOnly {
			for _, a := range s.SharedAttachments {
				if credential.matches(a) {
					current, found = a, true
					break
				}
			}
		} else if credential.matches(s.Attachments[id]) {
			current, found = s.Attachments[id], true
		}
		if !found {
			return fmt.Errorf("%w: volume %q has no matching active attachment", ledger.ErrFenced, id)
		}
		return nil
	})
	return volume, current, err
}
