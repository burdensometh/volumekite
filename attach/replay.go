package attach

import (
	"fmt"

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
		if (change.Action != ledger.Disconnect && change.Action != ledger.DetachShared) ||
			!change.Previous.Matches(previous.Node, previous.Epoch, previous.Token) {
			return fmt.Errorf("%w: attachment credential is not current", ledger.ErrFenced)
		}
		receipt = s.DeviceReceipts[key]
		return nil
	})
	return receipt, err
}
