package driver

import (
	"fmt"
	"io"
	"net/rpc"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"pbftbank/internal/msg"
	"pbftbank/internal/node"
	"pbftbank/internal/transport"
)

// Cluster is the set of seven replicas the driver talks to.
type Cluster interface {
	// Control sends one administrative request to a replica.
	Control(id string, req msg.ControlReq) (msg.ControlResp, error)
	// ClientTransport is the endpoint the client hub uses.
	ClientTransport() transport.Transport
	// Close tears the cluster down.
	Close()
}

// DefaultAddrs returns the loopback addresses of the seven replicas.
func DefaultAddrs() map[string]string {
	m := map[string]string{}
	for i, id := range msg.NodeIDs() {
		m[id] = fmt.Sprintf("127.0.0.1:%d", 9101+i)
	}
	return m
}

// ClientAddr is the address the client hub listens on.
const ClientAddr = "127.0.0.1:9100"

// ---------------------------------------------------------------------------
// In-process cluster
// ---------------------------------------------------------------------------

// MemCluster runs the seven replicas as goroutines over an in-process network.
// The integration tests use it; it exercises exactly the same replica code as
// the process deployment.
type MemCluster struct {
	net    *transport.Network
	nodes  map[string]*node.Node
	client transport.Transport
}

// NewMemCluster builds an in-process cluster.
func NewMemCluster(verbose bool) *MemCluster {
	net := transport.NewNetwork()
	c := &MemCluster{net: net, nodes: map[string]*node.Node{}}
	for _, id := range msg.NodeIDs() {
		c.nodes[id] = node.New(id, net.Endpoint(id), verbose)
	}
	c.client = net.Endpoint(msg.ClientEndpoint)
	return c
}

// Control implements Cluster.
func (c *MemCluster) Control(id string, req msg.ControlReq) (msg.ControlResp, error) {
	n, ok := c.nodes[id]
	if !ok {
		return msg.ControlResp{}, fmt.Errorf("unknown node %s", id)
	}
	return n.Control(req), nil
}

// ClientTransport implements Cluster.
func (c *MemCluster) ClientTransport() transport.Transport { return c.client }

// Close implements Cluster.
func (c *MemCluster) Close() {
	// Stop protocol timers before removing their transport. Otherwise a
	// pending state transfer keeps retrying against the closed network.
	for _, n := range c.nodes {
		n.Control(msg.ControlReq{Op: msg.OpShutdown})
	}
	c.net.Close()
}

// ---------------------------------------------------------------------------
// Process cluster
// ---------------------------------------------------------------------------

// ProcCluster runs each replica as its own operating system process, which is
// the deployment the assignment asks for: no shared memory, all communication
// over TCP.
type ProcCluster struct {
	cmds   []*exec.Cmd
	alive  []io.Closer // write ends of the pipes that tell the replicas we are still here
	ctrl   map[string]*rpc.Client
	client *transport.RPCTransport
	closed sync.Once
}

// StartProcCluster spawns the seven replica processes and waits until each of
// them answers on its control port.
func StartProcCluster(exe string, verbose bool) (*ProcCluster, error) {
	addrs := DefaultAddrs()
	peers := map[string]string{}
	for k, v := range addrs {
		peers[k] = v
	}
	clientTr, err := transport.NewRPC(msg.ClientEndpoint, ClientAddr, peers, nil)
	if err != nil {
		return nil, fmt.Errorf("client endpoint on %s: %w (another run may still be going, "+
			"or an earlier one left its replicas behind: stop every 'pbftbank node' process and try again)",
			ClientAddr, err)
	}
	c := &ProcCluster{ctrl: map[string]*rpc.Client{}, client: clientTr}
	var peerList []string
	for _, id := range msg.NodeIDs() {
		peerList = append(peerList, id+"="+addrs[id])
	}
	for _, id := range msg.NodeIDs() {
		args := []string{"node", "--id", id, "--listen", addrs[id],
			"--peers", strings.Join(peerList, ","), "--client", ClientAddr,
			"--exit-with-parent"}
		if verbose {
			args = append(args, "--verbose")
		}
		cmd := exec.Command(exe, args...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		// The replica watches this pipe and leaves when it closes, which
		// happens as soon as this process is gone however it died. Replicas
		// that outlive their driver would hold 9101-9107 and break every later
		// run with a bind error that says nothing about the original crash.
		alive, err := cmd.StdinPipe()
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("pipe for %s: %w", id, err)
		}
		if err := cmd.Start(); err != nil {
			_ = alive.Close()
			c.Close()
			return nil, fmt.Errorf("starting %s: %w", id, err)
		}
		c.cmds = append(c.cmds, cmd)
		c.alive = append(c.alive, alive)
	}
	deadline := time.Now().Add(20 * time.Second)
	for _, id := range msg.NodeIDs() {
		for {
			cl, err := transport.Dial(addrs[id], 500*time.Millisecond)
			if err == nil {
				// The port answers a little before the replica behind it
				// exists; a blank Node field means it is not there yet.
				var resp msg.ControlResp
				if err := cl.Call("Peer.Control", &msg.ControlReq{Op: msg.OpPrintDB}, &resp); err == nil && resp.Node == id {
					c.ctrl[id] = cl
					break
				}
				_ = cl.Close()
			}
			if time.Now().After(deadline) {
				c.Close()
				return nil, fmt.Errorf("replica %s did not come up on %s "+
					"(its own error, if any, was printed above)", id, addrs[id])
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return c, nil
}

// Control implements Cluster.
func (c *ProcCluster) Control(id string, req msg.ControlReq) (msg.ControlResp, error) {
	cl, ok := c.ctrl[id]
	if !ok {
		return msg.ControlResp{}, fmt.Errorf("no control channel to %s", id)
	}
	var resp msg.ControlResp
	if err := cl.Call("Peer.Control", &req, &resp); err != nil {
		return msg.ControlResp{}, fmt.Errorf("%s on %s: %w", req.Op, id, err)
	}
	return resp, nil
}

// ClientTransport implements Cluster.
func (c *ProcCluster) ClientTransport() transport.Transport { return c.client }

// Close implements Cluster. 'pbftbank run' closes the cluster from its signal
// handler, from its panic handler and on the way out of the normal path, so
// this can be entered more than once and from more than one goroutine.
func (c *ProcCluster) Close() {
	c.closed.Do(func() {
		for _, cl := range c.ctrl {
			_ = cl.Close()
		}
		// Closing the write ends asks the replicas to leave on their own; the
		// kill below is the backstop for one that is wedged.
		for _, a := range c.alive {
			_ = a.Close()
		}
		c.alive = nil
		for _, cmd := range c.cmds {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}
		if c.client != nil {
			c.client.Close()
		}
	})
}
