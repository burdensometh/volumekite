package claims

import (
	"fmt"
	"reflect"

	"volumekite/ledger"
)

func (c *Controller) PutNode(node ledger.Node) (ledger.Node, error) {
	if err := ledger.ValidateName("node", node.Name); err != nil {
		return ledger.Node{}, err
	}
	if err := ledger.ValidateName("zone", node.Zone); err != nil {
		return ledger.Node{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	var old ledger.Node
	if err := c.store.Inspect(func(s *ledger.State) error {
		old = s.Nodes[node.Name]
		return nil
	}); err != nil {
		return ledger.Node{}, err
	}
	if old.Name != "" {
		if old != node {
			return ledger.Node{}, conflict("node %q already exists in zone %q", node.Name, old.Zone)
		}
		return old, nil
	}
	err := c.store.Update("node.create", node.Name, func(s *ledger.State) error {
		s.Nodes[node.Name] = node
		return nil
	})
	return node, err
}

func (c *Controller) PutPool(pool ledger.Pool) (ledger.Pool, error) {
	if err := ledger.ValidateName("pool", pool.Name); err != nil {
		return ledger.Pool{}, err
	}
	if err := ledger.ValidateName("zone", pool.Zone); err != nil {
		return ledger.Pool{}, err
	}
	if pool.Bytes <= 0 {
		return ledger.Pool{}, fmt.Errorf("%w: pool bytes must be positive", ledger.ErrInvalid)
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	var old ledger.Pool
	if err := c.store.Inspect(func(s *ledger.State) error {
		old = s.Pools[pool.Name]
		return nil
	}); err != nil {
		return ledger.Pool{}, err
	}
	if old.Name != "" {
		if old != pool {
			return ledger.Pool{}, conflict("pool %q already exists with another configuration", pool.Name)
		}
		return old, nil
	}
	err := c.store.Update("pool.create", pool.Name, func(s *ledger.State) error {
		s.Pools[pool.Name] = pool
		return nil
	})
	return pool, err
}

func (c *Controller) PutClass(spec ledger.StorageClass) (ledger.StorageClass, error) {
	class, err := ledger.ValidateClass(spec)
	if err != nil {
		return ledger.StorageClass{}, err
	}
	c.gate.Lock()
	defer c.gate.Unlock()
	var old ledger.StorageClass
	if err := c.store.Inspect(func(s *ledger.State) error {
		old = s.Classes[class.Name]
		return nil
	}); err != nil {
		return ledger.StorageClass{}, err
	}
	if old.Name != "" {
		if !reflect.DeepEqual(old, class) {
			return ledger.StorageClass{}, conflict("class %q already exists with another configuration", class.Name)
		}
		return class, nil
	}
	err = c.store.Update("class.create", class.Name, func(s *ledger.State) error {
		s.Classes[class.Name] = class
		return nil
	})
	return class, err
}
