package driver

import "volumekite/ledger"

type Layout struct {
	ID    string `json:"id"`
	Bytes int64  `json:"bytes"`
	// Thin marks a logically oversubscribed device. Thin devices keep an
	// allocation bitmap and bill the pool only for written blocks.
	Thin bool `json:"thin,omitempty"`
}

type CreateRequest struct {
	Key    string
	Layout Layout
}

type Access struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
}

func (a Access) Empty() bool {
	return a == (Access{})
}

type ConnectRequest struct {
	Key      string
	Device   string
	Target   Access
	Previous Access
}

type DisconnectRequest struct {
	Key      string
	Device   string
	Previous Access
}

type DeleteRequest struct {
	Key    string
	Device string
}

// ThinWriteResult reports what a thin device write changed physically.
type ThinWriteResult struct {
	// AllocatedBlocks is the full block list the device charges afterwards.
	AllocatedBlocks []int64
	// NewBlocks are blocks this write allocated for the first time.
	NewBlocks []int64
}

// TrimResult reports blocks released by a thin device TRIM.
type TrimResult struct {
	ReleasedBlocks []int64
}

// Device owns persistent files and attachment markers. A controller admits
// only the currently committed session to Read and Write.
type Device interface {
	Create(CreateRequest) (ledger.DeviceReceipt, error)
	Describe(id string) (Layout, error)
	Connect(ConnectRequest) (ledger.DeviceReceipt, error)
	Disconnect(DisconnectRequest) (ledger.DeviceReceipt, error)
	Delete(DeleteRequest) (ledger.DeviceReceipt, error)
	Read(id string, access Access, offset int64, out []byte) error
	Write(id string, access Access, offset int64, data []byte) error
	// AllocatedBlocks returns the blocks a thin device physically charges.
	// Thick devices return nil.
	AllocatedBlocks(id string) ([]int64, error)
	// ThinWrite serializes first-write allocation for one device: it marks
	// only the blocks not already allocated, and either persists data plus
	// the bitmap together or leaves both untouched on failure.
	ThinWrite(id string, access Access, offset int64, data []byte) (ThinWriteResult, error)
	// Trim releases full blocks inside the range that this device still
	// references and punches them from the sparse data file.
	Trim(id string, access Access, offset, length int64) (TrimResult, error)
}

type Stats struct {
	Descriptions uint64 `json:"descriptions"`
	Reads        uint64 `json:"reads"`
	Writes       uint64 `json:"writes"`
	BytesRead    uint64 `json:"bytesRead"`
	BytesWritten uint64 `json:"bytesWritten"`
	ThinWrites   uint64 `json:"thinWrites"`
	Trims        uint64 `json:"trims"`
}

type FileInfo struct {
	Layout    Layout  `json:"layout"`
	Access    Access  `json:"access"`
	Allocated []int64 `json:"allocated,omitempty"`
}
