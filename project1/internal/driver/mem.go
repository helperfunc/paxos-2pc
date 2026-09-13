package driver

import (
	"fmt"

	"paxosbank/internal/msg"
	"paxosbank/internal/node"
	"paxosbank/internal/transport"
)

// MemCluster runs the five replicas inside the driver process on an in-memory
// transport. It is used by the integration tests so that the whole system can
// be exercised under "go test -race" without opening any sockets.
type MemCluster struct {
	net   *transport.Mem
	nodes map[string]*node.Node
	order []string
	inbox *inboxRef
}

// NewMemCluster builds and starts an in-process cluster.
func NewMemCluster(cfg node.Config, ids []string) *MemCluster {
	c := &MemCluster{
		net:   transport.NewMem(),
		nodes: make(map[string]*node.Node),
		order: append([]string(nil), ids...),
		inbox: &inboxRef{},
	}
	c.net.Register(msg.ClientID, c.inbox)
	for _, id := range ids {
		nc := cfg
		nc.ID = id
		nc.Peers = append([]string(nil), ids...)
		n := node.New(nc)
		n.SetTransport(c.net.For(id))
		c.net.Register(id, transport.InboxFunc(n.Deliver))
		c.nodes[id] = n
	}
	for _, id := range ids {
		c.nodes[id].Start()
	}
	return c
}

func (c *MemCluster) get(id string) (*node.Node, error) {
	n, ok := c.nodes[id]
	if !ok {
		return nil, fmt.Errorf("unknown node %q", id)
	}
	return n, nil
}

// Nodes implements Cluster.
func (c *MemCluster) Nodes() []string { return append([]string(nil), c.order...) }

// Net returns the in-process network, so that a test can install a delivery
// hook and hold messages back.
func (c *MemCluster) Net() *transport.Mem { return c.net }

// SetLive implements Cluster.
func (c *MemCluster) SetLive(id string, live bool) error {
	n, err := c.get(id)
	if err != nil {
		return err
	}
	n.SetLive(live)
	return nil
}

// BeginSet implements Cluster.
func (c *MemCluster) BeginSet(id string, set int) error {
	n, err := c.get(id)
	if err != nil {
		return err
	}
	n.BeginSet(set)
	return nil
}

// Status implements Cluster.
func (c *MemCluster) Status(id string) (msg.NodeStatus, error) {
	n, err := c.get(id)
	if err != nil {
		return msg.NodeStatus{}, err
	}
	return n.Status(), nil
}

// DB implements Cluster.
func (c *MemCluster) DB(id string) (map[string]int, error) {
	n, err := c.get(id)
	if err != nil {
		return nil, err
	}
	return n.DB(), nil
}

// Log implements Cluster.
func (c *MemCluster) Log(id string) ([]msg.LogLine, error) {
	n, err := c.get(id)
	if err != nil {
		return nil, err
	}
	return n.Log(), nil
}

// SeqStatus implements Cluster.
func (c *MemCluster) SeqStatus(id string, seq int) (string, error) {
	n, err := c.get(id)
	if err != nil {
		return "", err
	}
	return n.SeqStatus(seq), nil
}

// Views implements Cluster.
func (c *MemCluster) Views(id string) ([]msg.ViewRecord, error) {
	n, err := c.get(id)
	if err != nil {
		return nil, err
	}
	return n.Views(), nil
}

// Checkpoints implements Cluster.
func (c *MemCluster) Checkpoints(id string) ([]msg.CheckpointRecord, error) {
	n, err := c.get(id)
	if err != nil {
		return nil, err
	}
	return n.Checkpoints(), nil
}

// Send implements Cluster.
func (c *MemCluster) Send(id string, e msg.Envelope) { c.net.Send(id, e) }

// Close implements Cluster.
func (c *MemCluster) Close() error {
	for _, id := range c.order {
		c.nodes[id].Stop()
	}
	return c.net.Close()
}

func (c *MemCluster) setInbox(in transport.Inbox) { c.inbox.set(in) }
