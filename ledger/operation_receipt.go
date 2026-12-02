package ledger

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
)

// VersionedReceiptVersion is the schema version of receipts that bind the
// original Create/Delete request to the physical device result. The flat
// DeviceReceipt is the preceding v1 physical receipt format.
const VersionedReceiptVersion = 2

// ReceiptVersion and ReceiptVersionV2 are aliases for the current versioned
// receipt schema version.
const (
	ReceiptVersion   = VersionedReceiptVersion
	ReceiptVersionV2 = VersionedReceiptVersion
)

// Create/Delete operation actions covered by versioned receipts. They use the
// same action vocabulary as DeviceReceipt so a binding can be compared
// directly with its physical result.
const (
	OperationCreate = "Create"
	OperationDelete = "Delete"
)

// OperationRequest is the canonical, comparable description of the original
// Create or Delete request bound to a VersionedReceipt. It mirrors the driver
// request shapes without importing the driver package, which depends on
// ledger.
type OperationRequest struct {
	Action string `json:"action"`
	Key    string `json:"key,omitempty"`
	Device string `json:"device"`
	Bytes  int64  `json:"bytes,omitempty"`
}

// NewCreateOperationRequest captures a Create request: the idempotency key,
// the target device identity and its layout capacity.
func NewCreateOperationRequest(key, device string, bytes int64) OperationRequest {
	return OperationRequest{Action: OperationCreate, Key: key, Device: device, Bytes: bytes}
}

// NewDeleteOperationRequest captures a Delete request: the idempotency key
// and the target device.
func NewDeleteOperationRequest(key, device string) OperationRequest {
	return OperationRequest{Action: OperationDelete, Key: key, Device: device}
}

// Validate checks that the request is well formed and agrees with its
// idempotency key.
func (r OperationRequest) Validate(key string) error {
	if key == "" {
		return fmt.Errorf("%w: operation key is required", ErrInvalid)
	}
	if r.Key != "" && r.Key != key {
		return fmt.Errorf("%w: request key %q disagrees with receipt key %q", ErrInvalid, r.Key, key)
	}
	if !ValidDeviceID(r.Device) {
		return fmt.Errorf("%w: operation %q has invalid device %q", ErrInvalid, r.Action, r.Device)
	}
	switch r.Action {
	case OperationCreate:
		if !ValidBytes(r.Bytes) {
			return fmt.Errorf("%w: create request for %q needs a positive byte layout", ErrInvalid, r.Device)
		}
	case OperationDelete:
		if r.Bytes != 0 {
			return fmt.Errorf("%w: delete request for %q must not carry a byte layout", ErrInvalid, r.Device)
		}
	default:
		return fmt.Errorf("%w: unknown operation action %q", ErrInvalid, r.Action)
	}
	return nil
}

// Equivalent reports whether two requests describe the same idempotent
// operation. The map key is the lookup identity and is compared separately;
// the operation action and every parameter must match.
func (r OperationRequest) Equivalent(other OperationRequest) bool {
	return r.Action == other.Action && r.Device == other.Device && r.Bytes == other.Bytes
}

// Fingerprint returns a stable digest of the operation action and parameters.
// It is intended for diagnostics and conflict messages, not for security.
func (r OperationRequest) Fingerprint() string {
	canonical := r.Action + "|" + r.Device + "|" + strconv.FormatInt(r.Bytes, 10)
	sum := sha256.Sum256([]byte("volumekite-operation-request-v1:" + canonical))
	return hex.EncodeToString(sum[:])
}

func describeRequest(r OperationRequest) string {
	if r.Action == OperationCreate {
		return fmt.Sprintf("%s device=%s bytes=%d fingerprint=%s", r.Action, r.Device, r.Bytes, r.Fingerprint()[:12])
	}
	return fmt.Sprintf("%s device=%s fingerprint=%s", r.Action, r.Device, r.Fingerprint()[:12])
}

// VersionedReceipt is a versioned receipt that binds one original Create or
// Delete request to the physical result returned by the device driver. Each
// idempotency key has at most one valid VersionedReceipt.
type VersionedReceipt struct {
	Version  int              `json:"version"`
	Key      string           `json:"key"`
	Request  OperationRequest `json:"request"`
	Result   DeviceReceipt    `json:"result"`
	Revision uint64           `json:"revision,omitempty"`
}

// OperationReceipt is the alternative, operation-oriented name for
// VersionedReceipt.
type OperationReceipt = VersionedReceipt

// VersionedRequest is an alias for the bound original request type.
type VersionedRequest = OperationRequest

// LegacyVersionedReceipt upgrades a v1 Create/Delete DeviceReceipt into the
// versioned binding form. The v1 physical receipt already carries the original
// request parameters (action, device and create bytes) and is itself the
// physical result, so the upgrade binds both without contacting the device.
func LegacyVersionedReceipt(r DeviceReceipt, revision uint64) VersionedReceipt {
	req := OperationRequest{Action: r.Action, Key: r.Key, Device: r.Device}
	if r.Action == OperationCreate {
		req.Bytes = r.Bytes
	}
	return VersionedReceipt{
		Version:  VersionedReceiptVersion,
		Key:      r.Key,
		Request:  req,
		Result:   r,
		Revision: revision,
	}
}

func isVersionedAction(action string) bool {
	return action == OperationCreate || action == OperationDelete
}

// GetVersionedReceipt returns the durable versioned receipt stored under key.
func (s *State) GetVersionedReceipt(key string) (VersionedReceipt, bool) {
	r, ok := s.VersionedReceipts[key]
	return r, ok
}

// VersionedReceipt is the getter for the versioned receipt under key.
func (s *State) VersionedReceipt(key string) (VersionedReceipt, bool) {
	return s.GetVersionedReceipt(key)
}

// EffectiveOperationReceipt returns the versioned binding for key,
// synthesizing the upgrade view of a legacy v1 Create/Delete receipt when the
// upgrade has not yet copied it into VersionedReceipts. It returns
// ok=false when no Create/Delete receipt exists for the key.
func (s *State) EffectiveOperationReceipt(key string) (VersionedReceipt, bool) {
	if r, ok := s.VersionedReceipts[key]; ok {
		return r, true
	}
	legacy, ok := s.DeviceReceipts[key]
	if !ok || !isVersionedAction(legacy.Action) {
		return VersionedReceipt{}, false
	}
	return LegacyVersionedReceipt(legacy, s.Revision), true
}

// BeginOperation is the idempotency-key gate that must run BEFORE any device
// action. It returns:
//
//   - bound, true, nil  when a completed operation is already bound to the
//     key and the request is equivalent; the caller must reuse bound.Result
//     and must not touch the device;
//   - zero, false, nil  when no receipt is bound to the key; the caller may
//     execute the operation;
//   - zero, false, ErrConflict when the key is bound to a different operation
//     or parameters; the caller must report the conflict and must not execute
//     any device action.
func (s *State) BeginOperation(key string, req OperationRequest) (VersionedReceipt, bool, error) {
	if err := req.Validate(key); err != nil {
		return VersionedReceipt{}, false, err
	}
	bound, ok := s.EffectiveOperationReceipt(key)
	if !ok {
		return VersionedReceipt{}, false, nil
	}
	if !bound.Request.Equivalent(req) {
		return VersionedReceipt{}, false, fmt.Errorf("%w: key %q is already bound to %s; refusing %s",
			ErrConflict, key, describeRequest(bound.Request), describeRequest(req))
	}
	return bound, true, nil
}

// RecordVersionedReceipt durably binds a request and its physical result under
// key. It enforces the single-valid-receipt invariant: recording the same
// binding again is accepted as idempotent, while a different request or
// result for the same key is a conflict.
func (s *State) RecordVersionedReceipt(r VersionedReceipt) error {
	if r.Version == 0 {
		r.Version = VersionedReceiptVersion
	}
	if err := r.validate(); err != nil {
		return err
	}
	if existing, ok := s.VersionedReceipts[r.Key]; ok {
		if existing.Request != r.Request || existing.Result != r.Result {
			return fmt.Errorf("%w: versioned receipt %q already binds a different request or physical result", ErrConflict, r.Key)
		}
		return nil
	}
	if legacy, ok := s.DeviceReceipts[r.Key]; ok {
		if legacy != r.Result {
			return fmt.Errorf("%w: versioned receipt %q physical result disagrees with its v1 device receipt", ErrConflict, r.Key)
		}
		if err := requestMatchesLegacy(r.Request, legacy); err != nil {
			return err
		}
	}
	s.VersionedReceipts[r.Key] = r
	return nil
}

func (r VersionedReceipt) validate() error {
	if r.Key == "" {
		return invalid("versioned receipt is missing its key")
	}
	if r.Request.Key != "" && r.Request.Key != r.Key {
		return invalid("versioned receipt %q has a request key %q", r.Key, r.Request.Key)
	}
	if err := r.Request.Validate(r.Key); err != nil {
		return err
	}
	if r.Result.Key != r.Key || r.Result.Action != r.Request.Action || r.Result.Device != r.Request.Device {
		return invalid("versioned receipt %q result does not match its bound request", r.Key)
	}
	if r.Request.Action == OperationCreate && r.Result.Bytes != r.Request.Bytes {
		return invalid("versioned create receipt %q has a byte result that disagrees with the request", r.Key)
	}
	if r.Request.Action == OperationDelete && (r.Result.Bytes != 0 || r.Result.Node != "" || r.Result.Epoch != 0) {
		return invalid("versioned delete receipt %q carries attachment fields", r.Key)
	}
	return nil
}

func requestMatchesLegacy(req OperationRequest, r DeviceReceipt) error {
	if r.Action != req.Action || r.Device != req.Device {
		return invalid("versioned request for %q disagrees with its v1 receipt", r.Key)
	}
	if req.Action == OperationCreate && r.Bytes != req.Bytes {
		return invalid("versioned create request for %q disagrees with its v1 byte layout", r.Key)
	}
	return nil
}

// NeedsReceiptUpgrade reports whether any legacy v1 Create/Delete receipt is
// not yet represented by a versioned receipt.
func (s *State) NeedsReceiptUpgrade() bool {
	for key, legacy := range s.DeviceReceipts {
		if !isVersionedAction(legacy.Action) {
			continue
		}
		if _, ok := s.VersionedReceipts[key]; !ok {
			return true
		}
	}
	return false
}

// UpgradeVersionedReceipts upgrades every legacy v1 Create/Delete
// DeviceReceipt that lacks a versioned binding. It is idempotent: repeated
// calls (including after an interrupted upgrade) add at most one versioned
// receipt per key, so every completed operation keeps exactly one valid
// receipt. It returns the number of new bindings added.
func (s *State) UpgradeVersionedReceipts() int {
	added := 0
	for key, legacy := range s.DeviceReceipts {
		if !isVersionedAction(legacy.Action) {
			continue
		}
		if _, exists := s.VersionedReceipts[key]; exists {
			continue
		}
		s.VersionedReceipts[key] = LegacyVersionedReceipt(legacy, s.Revision)
		added++
	}
	return added
}

// MigrateVersionedReceipts is the package-level entry point for the
// idempotent v1-to-versioned receipt upgrade.
func MigrateVersionedReceipts(s *State) int {
	return s.UpgradeVersionedReceipts()
}

// MigrateReceipts and UpgradeReceipts are descriptive aliases for
// UpgradeVersionedReceipts.
func (s *State) MigrateReceipts() int { return s.UpgradeVersionedReceipts() }
func (s *State) UpgradeReceipts() int { return s.UpgradeVersionedReceipts() }
