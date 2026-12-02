package ledger

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const Version = 1
const MaxDeviceBytes int64 = 1 << 40

// BlockSize is the unit of physical accounting. A thin volume reserves pool
// capacity one block at a time and only for blocks that hold written data.
const BlockSize int64 = 4096

// BlocksFor returns the number of accounting blocks covering size bytes.
func BlocksFor(size int64) int64 {
	return (size + BlockSize - 1) / BlockSize
}

// AllocatedBlocks converts a physical byte charge into whole blocks.
func AllocatedBlocks(bytes int64) int64 {
	return bytes / BlockSize
}

var (
	ErrInvalid     = errors.New("invalid")
	ErrNotFound    = errors.New("not found")
	ErrConflict    = errors.New("conflict")
	ErrUnavailable = errors.New("unavailable")
	ErrExhausted   = errors.New("exhausted")
	ErrFenced      = errors.New("fenced")
)

type ReclaimPolicy string

const (
	Delete ReclaimPolicy = "Delete"
	Retain ReclaimPolicy = "Retain"
)

type BindingMode string

const (
	Immediate       BindingMode = "Immediate"
	WaitForConsumer BindingMode = "WaitForConsumer"
)

type ClaimPhase string

const (
	Pending   ClaimPhase = "Pending"
	Reserved  ClaimPhase = "Reserved"
	Bound     ClaimPhase = "Bound"
	Releasing ClaimPhase = "Releasing"
	Released  ClaimPhase = "Released"
)

type VolumePhase string

const (
	Available  VolumePhase = "Available"
	Allocated  VolumePhase = "Bound"
	Reclaiming VolumePhase = "Reclaiming"
	Retained   VolumePhase = "Retained"
	Deleted    VolumePhase = "Deleted"
)

type Source string

const (
	Dynamic Source = "Dynamic"
	Static  Source = "Static"
)

type Node struct {
	Name string `json:"name"`
	Zone string `json:"zone"`
}

type Pool struct {
	Name  string `json:"name"`
	Zone  string `json:"zone"`
	Bytes int64  `json:"bytes"`
}

type StorageClass struct {
	Name      string        `json:"name"`
	Mode      BindingMode   `json:"mode"`
	Reclaim   ReclaimPolicy `json:"reclaim"`
	Zones     []string      `json:"zones,omitempty"`
	Provision bool          `json:"provision"`
	// Thin volumes may declare a logical size larger than their physical
	// charge; pool capacity is consumed block by block as writes arrive.
	Thin bool `json:"thin,omitempty"`
}

type ClaimSpec struct {
	Name  string `json:"name"`
	Class string `json:"class"`
	Bytes int64  `json:"bytes"`
}

type Claim struct {
	ClaimSpec
	Consumer string     `json:"consumer,omitempty"`
	Phase    ClaimPhase `json:"phase"`
	Serial   uint64     `json:"serial"`
	Revision uint64     `json:"revision"`
	Volume   string     `json:"volume,omitempty"`
	Reason   string     `json:"reason,omitempty"`
}

type StaticSpec struct {
	Name  string `json:"name"`
	Class string `json:"class"`
	Pool  string `json:"pool"`
	Bytes int64  `json:"bytes"`
}

type Volume struct {
	ID        string        `json:"id"`
	Class     string        `json:"class"`
	Pool      string        `json:"pool"`
	Zone      string        `json:"zone"`
	Bytes     int64         `json:"bytes"`
	Source    Source        `json:"source"`
	Reclaim   ReclaimPolicy `json:"reclaim"`
	Phase     VolumePhase   `json:"phase"`
	Claim     string        `json:"claim,omitempty"`
	Device    string        `json:"device"`
	CreateKey string        `json:"createKey"`
	// Thin distinguishes logically oversubscribed volumes from the original
	// thick-provisioned volumes, which keep their full-size accounting.
	Thin bool `json:"thin,omitempty"`
	// AllocatedBytes is the physical pool charge of a thin volume: the
	// blocks actually written and still referenced. It is always zero for
	// thick volumes and never exceeds Bytes rounded up to a block.
	AllocatedBytes int64 `json:"allocatedBytes,omitempty"`
	// AllocatedBlockNumbers is the sorted list of blocks behind the charge.
	// It is the ledger-side decision truth for first-write races, kept in
	// lockstep with the driver allocation bitmap.
	AllocatedBlockNumbers []int64 `json:"allocatedBlockNumbers,omitempty"`
}

// LogicalBytes is the size exposed to workloads.
func (v Volume) LogicalBytes() int64 { return v.Bytes }

// PhysicalBytes is the capacity actually charged to the backing pool.
func (v Volume) PhysicalBytes() int64 {
	if v.Thin {
		return v.AllocatedBytes
	}
	return v.Bytes
}

// MaxAllocatedBytes is the largest possible physical charge for the volume.
func (v Volume) MaxAllocatedBytes() int64 {
	return BlocksFor(v.Bytes) * BlockSize
}

type Reservation struct {
	Key           string        `json:"key"`
	Claim         string        `json:"claim"`
	ClaimRevision uint64        `json:"claimRevision"`
	Volume        string        `json:"volume"`
	Class         string        `json:"class"`
	Pool          string        `json:"pool"`
	Zone          string        `json:"zone"`
	Bytes         int64         `json:"bytes"`
	Reclaim       ReclaimPolicy `json:"reclaim"`
	// Thin reservations hold no physical capacity; the field makes the
	// reservation's accounting mode explicit across a restart.
	Thin bool `json:"thin,omitempty"`
}

type StaticIntent struct {
	Key     string        `json:"key"`
	Spec    StaticSpec    `json:"spec"`
	Zone    string        `json:"zone"`
	Reclaim ReclaimPolicy `json:"reclaim"`
	Thin    bool          `json:"thin,omitempty"`
}

type Attachment struct {
	Volume    string `json:"volume"`
	Node      string `json:"node"`
	Epoch     uint64 `json:"epoch"`
	Token     string `json:"token"`
	AttachKey string `json:"attachKey"`
}

type AttachAction string

const (
	Connect    AttachAction = "Attach"
	Disconnect AttachAction = "Detach"
)

type AttachIntent struct {
	Action   AttachAction `json:"action"`
	Key      string       `json:"key"`
	Volume   string       `json:"volume"`
	Target   Attachment   `json:"target"`
	Previous Attachment   `json:"previous"`
}

type ReclaimIntent struct {
	Claim      string        `json:"claim"`
	Volume     string        `json:"volume"`
	Policy     ReclaimPolicy `json:"policy"`
	DetachKey  string        `json:"detachKey,omitempty"`
	Attachment Attachment    `json:"attachment"`
	DeleteKey  string        `json:"deleteKey,omitempty"`
}

type DeviceReceipt struct {
	Key    string `json:"key"`
	Action string `json:"action"`
	Device string `json:"device"`
	Bytes  int64  `json:"bytes,omitempty"`
	Node   string `json:"node,omitempty"`
	Epoch  uint64 `json:"epoch,omitempty"`
}

type BindingReceipt struct {
	Claim     string `json:"claim"`
	Volume    string `json:"volume"`
	Device    string `json:"device"`
	Pool      string `json:"pool"`
	Zone      string `json:"zone"`
	Bytes     int64  `json:"bytes"`
	Source    Source `json:"source"`
	CreateKey string `json:"createKey"`
	Revision  uint64 `json:"revision"`
	Thin      bool   `json:"thin,omitempty"`
	// AllocatedBytes reports the physical charge at bind time (zero for a
	// freshly provisioned thin volume) while Bytes stays the logical size.
	AllocatedBytes int64 `json:"allocatedBytes,omitempty"`
}

type ReclaimReceipt struct {
	Claim    string        `json:"claim"`
	Volume   string        `json:"volume,omitempty"`
	Policy   ReclaimPolicy `json:"policy,omitempty"`
	Detached bool          `json:"detached"`
	Deleted  bool          `json:"deleted"`
	Revision uint64        `json:"revision"`
}

type Event struct {
	Revision uint64    `json:"revision"`
	At       time.Time `json:"at"`
	Kind     string    `json:"kind"`
	Resource string    `json:"resource"`
}

type State struct {
	Version           int                         `json:"version"`
	Revision          uint64                      `json:"revision"`
	Sequence          uint64                      `json:"sequence"`
	Nodes             map[string]Node             `json:"nodes"`
	Pools             map[string]Pool             `json:"pools"`
	Classes           map[string]StorageClass     `json:"classes"`
	Claims            map[string]Claim            `json:"claims"`
	Volumes           map[string]Volume           `json:"volumes"`
	Reservations      map[string]Reservation      `json:"reservations"`
	StaticIntents     map[string]StaticIntent     `json:"staticIntents"`
	Attachments       map[string]Attachment       `json:"attachments"`
	AttachIntents     map[string]AttachIntent     `json:"attachIntents"`
	Epochs            map[string]uint64           `json:"epochs"`
	Reclaims          map[string]ReclaimIntent    `json:"reclaims"`
	DeviceReceipts    map[string]DeviceReceipt    `json:"deviceReceipts"`
	Bindings          map[string]BindingReceipt   `json:"bindings"`
	ReleaseReceipts   map[string]ReclaimReceipt   `json:"releaseReceipts"`
	AttachmentChanges map[string]AttachmentChange `json:"attachmentChanges"`
	Events            []Event                     `json:"events"`
}

func ValidName(value string) bool {
	if len(value) == 0 || len(value) > 48 {
		return false
	}
	for i, c := range value {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			continue
		}
		if c != '-' || i == 0 || i == len(value)-1 {
			return false
		}
	}
	return true
}

func ValidateName(kind, value string) error {
	if !ValidName(value) {
		return fmt.Errorf("%w: %s %q must be 1–48 lowercase letters, digits or internal hyphens", ErrInvalid, kind, value)
	}
	return nil
}

func ValidDeviceID(id string) bool {
	prefix, value, ok := strings.Cut(id, "-")
	return ok && (prefix == "d" || prefix == "s") && ValidName(value)
}

func ValidPolicy(p ReclaimPolicy) bool {
	return p == Delete || p == Retain
}

func ValidBytes(size int64) bool {
	return size > 0 && size <= MaxDeviceBytes
}

func ValidateClass(in StorageClass) (StorageClass, error) {
	if err := ValidateName("class", in.Name); err != nil {
		return StorageClass{}, err
	}
	if in.Mode != Immediate && in.Mode != WaitForConsumer {
		return StorageClass{}, fmt.Errorf("%w: unspecified or unknown binding mode %q", ErrInvalid, in.Mode)
	}
	if !ValidPolicy(in.Reclaim) {
		return StorageClass{}, fmt.Errorf("%w: unknown reclaim policy %q", ErrInvalid, in.Reclaim)
	}
	in.Zones = slices.Clone(in.Zones)
	for _, zone := range in.Zones {
		if err := ValidateName("zone", zone); err != nil {
			return StorageClass{}, err
		}
	}
	slices.Sort(in.Zones)
	in.Zones = slices.Compact(in.Zones)
	if len(in.Zones) == 0 {
		in.Zones = nil
	}
	return in, nil
}

func ClassAllows(class StorageClass, zone string) bool {
	return len(class.Zones) == 0 || slices.Contains(class.Zones, zone)
}

func (v Volume) OccupiesPool() bool {
	return v.Phase != Deleted
}

func (a Attachment) Empty() bool {
	return a == (Attachment{})
}
