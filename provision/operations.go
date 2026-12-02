package provision

import (
	"fmt"

	"volumekite/driver"
	"volumekite/ledger"
)

// OperationOutcome is the result of a versioned, idempotent Create or Delete.
// Receipt is the versioned receipt binding the original request to the
// physical result; Replayed is true when an equivalent durable receipt was
// reused and no device action was performed.
type OperationOutcome struct {
	Receipt  ledger.VersionedReceipt `json:"receipt"`
	Replayed bool                    `json:"replayed"`
}

// ApplyCreate executes a Create under its idempotency key with the versioned
// receipt contract:
//
//   - a durable receipt for the key with an equivalent request is reused and
//     the device is never called;
//   - the same key bound to a different action or parameters returns
//     ledger.ErrConflict before any device action;
//   - otherwise the device Create runs and the request/result binding is
//     committed atomically with the v1 physical receipt.
func (m *Manager) ApplyCreate(req driver.CreateRequest) (OperationOutcome, error) {
	if req.Key == "" || !ledger.ValidDeviceID(req.Layout.ID) || !ledger.ValidBytes(req.Layout.Bytes) {
		return OperationOutcome{}, fmt.Errorf("%w: invalid create operation request", ledger.ErrInvalid)
	}
	opReq := ledger.NewCreateOperationRequest(req.Key, req.Layout.ID, req.Layout.Bytes)
	bound, replayed, err := m.beginOperation(req.Key, opReq)
	if err != nil {
		return OperationOutcome{}, err
	}
	if replayed {
		return OperationOutcome{Receipt: bound, Replayed: true}, nil
	}
	physical, err := m.device.Create(req)
	if err != nil {
		return OperationOutcome{}, fmt.Errorf("create device %s: %w", req.Layout.ID, err)
	}
	return m.commitOperation(opReq, physical)
}

// ApplyDelete is the Delete counterpart of ApplyCreate.
func (m *Manager) ApplyDelete(req driver.DeleteRequest) (OperationOutcome, error) {
	if req.Key == "" || !ledger.ValidDeviceID(req.Device) {
		return OperationOutcome{}, fmt.Errorf("%w: invalid delete operation request", ledger.ErrInvalid)
	}
	opReq := ledger.NewDeleteOperationRequest(req.Key, req.Device)
	bound, replayed, err := m.beginOperation(req.Key, opReq)
	if err != nil {
		return OperationOutcome{}, err
	}
	if replayed {
		return OperationOutcome{Receipt: bound, Replayed: true}, nil
	}
	physical, err := m.device.Delete(req)
	if err != nil {
		return OperationOutcome{}, fmt.Errorf("delete device %s: %w", req.Device, err)
	}
	return m.commitOperation(opReq, physical)
}

// CreateOperation is a convenience wrapper returning just the versioned
// receipt for a Create.
func (m *Manager) CreateOperation(req driver.CreateRequest) (ledger.VersionedReceipt, error) {
	outcome, err := m.ApplyCreate(req)
	return outcome.Receipt, err
}

// DeleteOperation is a convenience wrapper returning just the versioned
// receipt for a Delete.
func (m *Manager) DeleteOperation(req driver.DeleteRequest) (ledger.VersionedReceipt, error) {
	outcome, err := m.ApplyDelete(req)
	return outcome.Receipt, err
}

func (m *Manager) beginOperation(key string, req ledger.OperationRequest) (ledger.VersionedReceipt, bool, error) {
	var bound ledger.VersionedReceipt
	var replayed bool
	err := m.store.Inspect(func(s *ledger.State) error {
		r, replay, gateErr := s.BeginOperation(key, req)
		if gateErr != nil {
			return gateErr
		}
		bound = r
		replayed = replay
		return nil
	})
	return bound, replayed, err
}

func (m *Manager) commitOperation(req ledger.OperationRequest, physical ledger.DeviceReceipt) (OperationOutcome, error) {
	kind := "operation." + lowerAction(req.Action)
	var saved ledger.VersionedReceipt
	err := m.store.Update(kind, req.Device, func(s *ledger.State) error {
		// Re-check under the write lock in case a concurrent retry committed
		// the same binding while the device call was in flight.
		if existing, replay, gateErr := s.BeginOperation(req.Key, req); gateErr != nil {
			return gateErr
		} else if replay {
			saved = existing
			return nil
		}
		if err := s.PutDeviceReceipt(physical); err != nil {
			return err
		}
		receipt := ledger.VersionedReceipt{
			Version:  ledger.VersionedReceiptVersion,
			Key:      req.Key,
			Request:  req,
			Result:   physical,
			Revision: s.Revision,
		}
		if err := s.RecordVersionedReceipt(receipt); err != nil {
			return err
		}
		saved = receipt
		return nil
	})
	if err != nil {
		return OperationOutcome{}, err
	}
	return OperationOutcome{Receipt: saved, Replayed: false}, nil
}

func lowerAction(action string) string {
	if len(action) == 0 {
		return action
	}
	// Actions are the capitalized vocabulary "Create" and "Delete".
	switch action {
	case ledger.OperationCreate:
		return "create"
	case ledger.OperationDelete:
		return "delete"
	default:
		return action
	}
}
