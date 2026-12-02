package driver

import "volumekite/ledger"

type Layout struct {
	ID    string `json:"id"`
	Bytes int64  `json:"bytes"`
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
}

// Compound is an optional capability for devices that back striped volumes.
// A controller falls back to single-device fencing when it is absent.
type Compound interface {
	// ConnectAll first moves the first named device, then the rest. Every
	// requested target must be reachable from the same current markers.
	ConnectAll(keys []string, devices []string, target Access, previous Access) ([]ledger.DeviceReceipt, error)
	// DisconnectAll marks every named device with a detach tombstone.
	DisconnectAll(keys []string, devices []string, previous Access) ([]ledger.DeviceReceipt, error)
	// DeleteAll removes every named device as one group.
	DeleteAll(keys []string, devices []string) ([]ledger.DeviceReceipt, error)
}

type Stats struct {
	Descriptions uint64 `json:"descriptions"`
	Reads        uint64 `json:"reads"`
	Writes       uint64 `json:"writes"`
	BytesRead    uint64 `json:"bytesRead"`
	BytesWritten uint64 `json:"bytesWritten"`
}

type FileInfo struct {
	Layout Layout `json:"layout"`
	Access Access `json:"access"`
}
