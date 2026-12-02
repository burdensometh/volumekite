package attach

import (
	"fmt"

	"volumekite/driver"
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
	if geometry, striped := v.Geometry(); striped {
		if err := m.readStriped(id, geometry, a, offset, result); err != nil {
			return nil, err
		}
		return result, nil
	}
	if err := m.device.Read(v.Device, deviceAccess(a), offset, result); err != nil {
		return nil, fmt.Errorf("read volume %s: %w", id, err)
	}
	return result, nil
}

// readStriped walks the fixed round-robin layout so the returned bytes match a
// single contiguous device. A missing child fails the whole read; it never
// contributes zero bytes.
func (m *Manager) readStriped(id string, geometry ledger.StripeGeometry, a ledger.Attachment, offset int64, out []byte) error {
	done := int64(0)
	for done < int64(len(out)) {
		child, local := geometry.Map(offset + done)
		unitStart := ((offset + done) / geometry.Width) * geometry.Width
		n := min(geometry.Width-(offset+done-unitStart), int64(len(out))-done)
		if err := m.device.Read(geometry.Stripes[child].Device, deviceAccess(a), local, out[done:done+n]); err != nil {
			return fmt.Errorf("read volume %s stripe %d: %w", id, child, err)
		}
		done += n
	}
	return nil
}

func (m *Manager) Write(id string, c Credential, offset int64, data []byte) error {
	v, a, err := m.session(id, c)
	if err != nil {
		return err
	}
	if len(data) > MaxTransfer || offset < 0 || offset > v.Bytes || int64(len(data)) > v.Bytes-offset {
		return fmt.Errorf("%w: write outside the volume or transfer limit", ledger.ErrInvalid)
	}
	if geometry, striped := v.Geometry(); striped {
		if err := m.writeStriped(id, geometry, a, offset, data); err != nil {
			return err
		}
		return nil
	}
	if err := m.device.Write(v.Device, deviceAccess(a), offset, data); err != nil {
		return fmt.Errorf("write volume %s: %w", id, err)
	}
	return nil
}

func (m *Manager) writeStriped(id string, geometry ledger.StripeGeometry, a ledger.Attachment, offset int64, data []byte) error {
	done := int64(0)
	for done < int64(len(data)) {
		child, local := geometry.Map(offset + done)
		unitStart := ((offset + done) / geometry.Width) * geometry.Width
		n := min(geometry.Width-(offset+done-unitStart), int64(len(data))-done)
		if err := m.device.Write(geometry.Stripes[child].Device, deviceAccess(a), local, data[done:done+n]); err != nil {
			return fmt.Errorf("write volume %s stripe %d after %d bytes: %w", id, child, done, err)
		}
		done += n
	}
	return nil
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
	if err != nil {
		return volume, current, err
	}
	// A striped volume is unavailable as a whole when any child is missing or
	// changed. Fail before touching a covered range instead of reading zeros.
	if geometry, striped := volume.Geometry(); striped {
		for _, stripe := range geometry.Stripes {
			layout, err := m.device.Describe(stripe.Device)
			if err != nil {
				return volume, current, fmt.Errorf("%w: volume %q is unavailable: stripe %q: %v", ledger.ErrUnavailable, id, stripe.Device, err)
			}
			if layout != (driver.Layout{ID: stripe.Device, Bytes: stripe.Bytes}) {
				return volume, current, fmt.Errorf("%w: volume %q is unavailable: stripe %q changed", ledger.ErrUnavailable, id, stripe.Device)
			}
		}
	}
	return volume, current, nil
}
