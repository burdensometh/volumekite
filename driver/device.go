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

// SnapshotRequest names one snapshot of a volume. The name is unique within
// the volume and makes create and delete idempotent.
type SnapshotRequest struct {
	Volume string
	Name   string
}

type SnapshotInfo struct {
	Volume string `json:"volume"`
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
}

type SnapshotConnectRequest struct {
	Key      string
	Volume   string
	Name     string
	Target   Access
	Previous Access
}

type SnapshotDisconnectRequest struct {
	Key      string
	Volume   string
	Name     string
	Previous Access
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
	SnapshotCreate(SnapshotRequest) (SnapshotInfo, error)
	SnapshotDelete(SnapshotRequest) (SnapshotInfo, error)
	SnapshotDescribe(volume, name string) (SnapshotInfo, error)
	SnapshotList(volume string) ([]SnapshotInfo, error)
	SnapshotConnect(SnapshotConnectRequest) error
	SnapshotDisconnect(SnapshotDisconnectRequest) error
	SnapshotRead(volume, name string, access Access, offset int64, out []byte) error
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
