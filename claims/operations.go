package claims

import (
	"fmt"

	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/provision"
)

// VersionedReceipt returns the versioned request/result receipt for a
// Create or Delete key. For keys written before the upgrade it returns the
// synthesized versioned view of the legacy physical receipt.
func (c *Controller) VersionedReceipt(key string) (ledger.VersionedReceipt, error) {
	var result ledger.VersionedReceipt
	err := c.store.Inspect(func(s *ledger.State) error {
		if r, ok := s.GetVersionedReceipt(key); ok {
			result = r
			return nil
		}
		if effective, ok := s.EffectiveOperationReceipt(key); ok {
			result = effective
			return nil
		}
		return missing("versioned receipt", key)
	})
	return result, err
}

// ApplyDeviceOperation submits a versioned Create or Delete under the path
// key. Equivalent retries reuse the bound result; a different operation or
// parameters yields a conflict without any device action.
func (c *Controller) ApplyDeviceOperation(key string, req ledger.OperationRequest) (provision.OperationOutcome, error) {
	if err := req.Validate(key); err != nil {
		return provision.OperationOutcome{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	switch req.Action {
	case ledger.OperationCreate:
		return c.provision.ApplyCreate(driver.CreateRequest{
			Key:    key,
			Layout: driver.Layout{ID: req.Device, Bytes: req.Bytes},
		})
	case ledger.OperationDelete:
		return c.provision.ApplyDelete(driver.DeleteRequest{Key: key, Device: req.Device})
	default:
		return provision.OperationOutcome{}, fmt.Errorf("%w: unknown device operation %q", ledger.ErrInvalid, req.Action)
	}
}

// ApplyOperation is the operation-oriented alias for ApplyDeviceOperation.
func (c *Controller) ApplyOperation(key string, req ledger.OperationRequest) (provision.OperationOutcome, error) {
	return c.ApplyDeviceOperation(key, req)
}
