package claims

import (
	"volumekite/attach"
	"volumekite/ledger"
	"volumekite/snapshot"
)

// SnapshotCreate pins the current committed bytes of a possibly attached,
// actively written volume.
func (c *Controller) SnapshotCreate(volume string, spec snapshot.CreateSpec) (ledger.Snapshot, error) {
	if err := ledger.ValidateName("snapshot", spec.Name); err != nil {
		return ledger.Snapshot{}, err
	}
	// Mutating snapshot operations take the exclusive gate so a create cannot
	// race another create of the same name into deleting a shared physical
	// snapshot. Reads only take the shared gate.
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.snapshot.Create(volume, spec)
}

func (c *Controller) SnapshotDelete(volume, name string) (ledger.Snapshot, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.snapshot.Delete(volume, name)
}

func (c *Controller) Snapshots(volume string) ([]ledger.Snapshot, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.snapshot.List(volume)
}

func (c *Controller) Snapshot(volume, name string) (SnapshotStatus, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	snap, err := c.snapshot.Get(volume, name)
	if err != nil {
		return SnapshotStatus{}, err
	}
	result := SnapshotStatus{Snapshot: snap}
	if active, ok := c.snapshot.Attachment(volume, name); ok {
		result.Active = &AttachmentStatus{
			Volume: active.Volume, Node: active.Node, Epoch: active.Epoch, AttachKey: active.AttachKey,
		}
	}
	return result, nil
}

func (c *Controller) SnapshotAttach(volume, name string, spec snapshot.ConnectSpec) (ledger.SnapshotAttachment, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.snapshot.Attach(volume, name, spec)
}

func (c *Controller) SnapshotDetach(volume, name string, credential attach.Credential) error {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.snapshot.Detach(volume, name, credential)
}

func (c *Controller) SnapshotRead(volume, name string, credential attach.Credential, offset int64, length int) ([]byte, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.snapshot.Read(volume, name, credential, offset, length)
}

// SnapshotStatus adds the active read-only attachment, if any.
type SnapshotStatus struct {
	Snapshot ledger.Snapshot   `json:"snapshot"`
	Active   *AttachmentStatus `json:"active,omitempty"`
}
