package driver

import (
	"fmt"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/node"
	"paxosbank/internal/transport"
)

// ProcOptions configures a cluster of child node processes.
type ProcOptions struct {
	Exe        string            // the bank binary; defaults to os.Executable()
	NodeAddrs  map[string]string // node id -> "127.0.0.1:900x"
	ClientAddr string            // where replies are delivered
	Verbose    bool
	Stderr     *os.File
	// CheckpointPeriod, when non-zero, is passed to every replica as
	// --checkpoint-period.
	CheckpointPeriod int
}

// ProcCluster runs each replica as its own OS process and talks to them with
// net/rpc over TCP, which is how the system is meant to be deployed.
type ProcCluster struct {
	opts  ProcOptions
	order []string

	cmds  map[string]*exec.Cmd
	ctrl  map[string]*rpc.Client
	tr    *transport.RPC
	ln    net.Listener
	inbox *inboxRef

	mu     sync.Mutex
	closed bool
}

// NewProcCluster starts the node processes and waits for them to come up.
func NewProcCluster(opts ProcOptions) (*ProcCluster, error) {
	if opts.Exe == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		opts.Exe = exe
	}
	if opts.Stderr == nil {
		opts.Stderr = os.Stderr
	}
	ids := make([]string, 0, len(opts.NodeAddrs))
	for id := range opts.NodeAddrs {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	peerList := make([]string, 0, len(ids))
	for _, id := range ids {
		peerList = append(peerList, id+"="+opts.NodeAddrs[id])
	}
	peers := strings.Join(peerList, ",")

	c := &ProcCluster{
		opts:  opts,
		order: ids,
		cmds:  make(map[string]*exec.Cmd),
		ctrl:  make(map[string]*rpc.Client),
		inbox: &inboxRef{},
	}

	// The client endpoint that receives REPLY messages.
	ln, err := transport.Serve(opts.ClientAddr, map[string]any{
		"Net": transport.NewDeliverService(c.inbox),
	})
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("listen on client address %s: %w", opts.ClientAddr, err)
	}
	c.ln = ln

	addrs := make(map[string]string, len(ids)+1)
	for _, id := range ids {
		addrs[id] = opts.NodeAddrs[id]
	}
	addrs[msg.ClientID] = opts.ClientAddr
	c.tr = transport.NewRPC(msg.ClientID, addrs)

	for _, id := range ids {
		args := []string{"node",
			"--id", id,
			"--listen", opts.NodeAddrs[id],
			"--peers", peers,
			"--client", opts.ClientAddr,
		}
		if opts.Verbose {
			args = append(args, "--verbose")
		}
		if opts.CheckpointPeriod != 0 {
			args = append(args, "--checkpoint-period", strconv.Itoa(opts.CheckpointPeriod))
		}
		cmd := exec.Command(opts.Exe, args...)
		cmd.Stdout = opts.Stderr
		cmd.Stderr = opts.Stderr
		if err := cmd.Start(); err != nil {
			c.Close()
			return nil, fmt.Errorf("start %s: %w", id, err)
		}
		c.cmds[id] = cmd
	}

	for _, id := range ids {
		cl, err := dialRetry(opts.NodeAddrs[id], 10*time.Second)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("connect to %s: %w", id, err)
		}
		c.ctrl[id] = cl
	}
	return c, nil
}

func dialRetry(addr string, limit time.Duration) (*rpc.Client, error) {
	deadline := time.Now().Add(limit)
	var last error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			return rpc.NewClient(conn), nil
		}
		last = err
		time.Sleep(50 * time.Millisecond)
	}
	return nil, last
}

func (c *ProcCluster) call(id, method string, args, reply any) error {
	cl, ok := c.ctrl[id]
	if !ok {
		return fmt.Errorf("unknown node %q", id)
	}
	return cl.Call(method, args, reply)
}

// Nodes implements Cluster.
func (c *ProcCluster) Nodes() []string { return append([]string(nil), c.order...) }

// SetLive implements Cluster.
func (c *ProcCluster) SetLive(id string, live bool) error {
	return c.call(id, "Ctrl.SetLive", node.SetLiveArgs{Live: live}, &node.Empty{})
}

// BeginSet implements Cluster.
func (c *ProcCluster) BeginSet(id string, set int) error {
	return c.call(id, "Ctrl.BeginSet", node.SetArgs{Set: set}, &node.Empty{})
}

// Status implements Cluster.
func (c *ProcCluster) Status(id string) (msg.NodeStatus, error) {
	var r node.StatusReply
	err := c.call(id, "Ctrl.Status", node.Empty{}, &r)
	return r.S, err
}

// DB implements Cluster.
func (c *ProcCluster) DB(id string) (map[string]int, error) {
	var r node.DBReply
	err := c.call(id, "Ctrl.DB", node.Empty{}, &r)
	return r.DB, err
}

// Log implements Cluster.
func (c *ProcCluster) Log(id string) ([]msg.LogLine, error) {
	var r node.LogReply
	err := c.call(id, "Ctrl.Log", node.Empty{}, &r)
	return r.Lines, err
}

// SeqStatus implements Cluster.
func (c *ProcCluster) SeqStatus(id string, seq int) (string, error) {
	var r node.SeqStatusReply
	err := c.call(id, "Ctrl.SeqStatus", node.SeqArgs{Seq: seq}, &r)
	return r.Status, err
}

// Views implements Cluster.
func (c *ProcCluster) Views(id string) ([]msg.ViewRecord, error) {
	var r node.ViewsReply
	err := c.call(id, "Ctrl.Views", node.Empty{}, &r)
	return r.Views, err
}

// Checkpoints implements Cluster.
func (c *ProcCluster) Checkpoints(id string) ([]msg.CheckpointRecord, error) {
	var r node.CheckpointsReply
	err := c.call(id, "Ctrl.Checkpoints", node.Empty{}, &r)
	return r.Checkpoints, err
}

// Send implements Cluster.
func (c *ProcCluster) Send(id string, e msg.Envelope) {
	if c.tr != nil {
		c.tr.Send(id, e)
	}
}

// Close stops every child process and releases the sockets.
func (c *ProcCluster) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	for _, cl := range c.ctrl {
		cl.Close()
	}
	for _, cmd := range c.cmds {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	for _, cmd := range c.cmds {
		_ = cmd.Wait()
	}
	if c.tr != nil {
		_ = c.tr.Close()
	}
	if c.ln != nil {
		_ = c.ln.Close()
	}
	return nil
}

func (c *ProcCluster) setInbox(in transport.Inbox) { c.inbox.set(in) }
