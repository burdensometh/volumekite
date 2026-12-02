package claims

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"volumekite/attach"
	"volumekite/driver"
	"volumekite/ledger"
	"volumekite/placement"
	"volumekite/provision"
)

type Options struct {
	Clock func() time.Time
	Hook  ledger.Hook
}

type Controller struct {
	gate      sync.RWMutex
	path      string
	store     *ledger.Store
	local     *driver.Local
	provision *provision.Manager
	attach    *attach.Manager
	planner   placement.Planner
}

// statePath exposes the workspace directory for quiescent physical audits.
func (c *Controller) statePath() string { return c.path }

func Open(path string, options Options) (*Controller, error) {
	store, err := ledger.Open(path, ledger.StoreOptions{Clock: options.Clock, Hook: options.Hook})
	if err != nil {
		return nil, err
	}
	local, err := driver.Open(path, options.Hook)
	if err != nil {
		store.Close()
		return nil, err
	}
	attachments := attach.New(store, local)
	c := &Controller{
		path:      path,
		store:     store,
		local:     local,
		provision: provision.New(store, local, attachments),
		attach:    attachments,
	}
	if err := c.reconcileThinOnOpen(); err != nil {
		store.Close()
		return nil, err
	}
	return c, nil
}

func (c *Controller) Close() error {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.store.Close()
}

func (c *Controller) Attach(volume string, spec attach.ConnectSpec) (ledger.Attachment, error) {
	if err := ledger.ValidateName("node", spec.Node); err != nil {
		return ledger.Attachment{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.attach.Connect(volume, spec)
}

func (c *Controller) Detach(volume string, session attach.Credential) (ledger.DeviceReceipt, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.attach.Disconnect(volume, session)
}

func (c *Controller) Read(volume string, session attach.Credential, offset int64, length int) ([]byte, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.attach.Read(volume, session, offset, length)
}

func (c *Controller) Write(volume string, session attach.Credential, offset int64, data []byte) error {
	// Thin writes mutate pool accounting, so unlike thick passthrough I/O
	// they take the lifecycle gate: planning the new blocks and reserving
	// their pool capacity form one serialized decision.
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.attach.Write(volume, session, offset, data)
}

func (c *Controller) Trim(volume string, session attach.Credential, offset, length int64) (attach.TrimReceipt, error) {
	c.gate.RLock()
	defer c.gate.RUnlock()
	return c.attach.Trim(volume, session, offset, length)
}

// reconcileThinOnOpen makes the ledger physical charges match the device
// allocation bitmaps before the controller admits any workload. It only
// shrinks charges for blocks a device cannot prove, which is the safe side
// of every reserve-before-write crash window.
func (c *Controller) reconcileThinOnOpen() error {
	_, err := c.attach.ReconcileThinVolumes()
	return err
}

func (c *Controller) RegisterStatic(spec ledger.StaticSpec) (ledger.Volume, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	return c.provision.Register(spec)
}

func (c *Controller) Release(name string) (ledger.ReclaimReceipt, error) {
	c.gate.Lock()
	defer c.gate.Unlock()
	claim, err := c.Claim(name)
	if err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	if claim.Phase == ledger.Released || claim.Phase == ledger.Releasing {
		return c.provision.CompleteRelease(name)
	}
	if claim.Phase == ledger.Reserved {
		if err := c.provision.Complete(name); err != nil {
			return ledger.ReclaimReceipt{}, err
		}
		claim, err = c.Claim(name)
		if err != nil {
			return ledger.ReclaimReceipt{}, err
		}
	}
	if claim.Volume != "" {
		if _, err := c.attach.Complete(claim.Volume); err != nil && !errors.Is(err, ledger.ErrNotFound) {
			return ledger.ReclaimReceipt{}, err
		}
	}
	if err := c.provision.BeginRelease(name); err != nil {
		return ledger.ReclaimReceipt{}, err
	}
	return c.provision.CompleteRelease(name)
}

func missing(kind, id string) error {
	return fmt.Errorf("%w: %s %q", ledger.ErrNotFound, kind, id)
}

func conflict(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ledger.ErrConflict, fmt.Sprintf(format, args...))
}
