package driver

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"shardbank/internal/msg"
)

// BasePort is the first TCP port used by node n1; node ni listens on
// BasePort+i-1.  The client listens on ClientPort.
const (
	BasePort   = 9201
	ClientPort = 9200
	Host       = "127.0.0.1"
)

// Addrs builds the endpoint directory for a deployment of n nodes.
func Addrs(nodes int) map[string]string {
	m := make(map[string]string, nodes+1)
	for i := 1; i <= nodes; i++ {
		m[msg.NodeID(i)] = fmt.Sprintf("%s:%d", Host, BasePort+i-1)
	}
	m["client"] = fmt.Sprintf("%s:%d", Host, ClientPort)
	return m
}

// Fleet supervises the node processes started by the driver.  Kill may be
// called from the signal handler and from the driver's deferred cleanup at the
// same time, so the process list is mutex-guarded.
type Fleet struct {
	mu      sync.Mutex
	procs   []*exec.Cmd
	verbose bool
}

// SpawnOptions describe the fleet of replica processes the driver starts.
type SpawnOptions struct {
	Exe        string
	DataDir    string
	Clusters   int
	PerCluster int
	Items      int
	Verbose    bool
	Durable    bool
	Resume     bool

	// Decision is the --decision-retry value passed to every replica: the
	// period of the two-phase commit termination protocol.
	Decision time.Duration
}

// Spawn starts one process per node.  Node processes are children of the
// driver and are killed when it exits.
func Spawn(o SpawnOptions) (*Fleet, error) {
	exe, dataDir := o.Exe, o.DataDir
	clusters, perCluster, items, verbose := o.Clusters, o.PerCluster, o.Items, o.Verbose
	total := clusters * perCluster
	addrs := Addrs(total)
	var peers []string
	for i := 1; i <= total; i++ {
		id := msg.NodeID(i)
		peers = append(peers, id+"="+addrs[id])
	}
	f := &Fleet{verbose: verbose}
	for i := 1; i <= total; i++ {
		id := msg.NodeID(i)
		args := []string{
			"node",
			"--id", id,
			"--clusters", itoa(clusters),
			"--per-cluster", itoa(perCluster),
			"--items", itoa(items),
			"--listen", addrs[id],
			"--peers", strings.Join(peers, ","),
			"--client", addrs["client"],
			"--data", dataDir,
		}
		if o.Decision > 0 {
			args = append(args, "--decision-retry", o.Decision.String())
		}
		if verbose {
			args = append(args, "--verbose")
		}
		if o.Resume {
			args = append(args, "--resume")
		} else if o.Durable {
			args = append(args, "--durable")
		}
		c := exec.Command(exe, args...)
		c.Stdout = os.Stdout
		c.Stderr = os.Stderr
		if err := c.Start(); err != nil {
			f.Kill()
			return nil, fmt.Errorf("driver: starting %s: %w", id, err)
		}
		f.procs = append(f.procs, c)
	}
	return f, nil
}

// Kill terminates every node process.  It is idempotent and safe to call
// concurrently.
func (f *Fleet) Kill() {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.procs {
		if c.Process != nil {
			_ = c.Process.Kill()
		}
	}
	for _, c := range f.procs {
		_ = c.Wait()
	}
	f.procs = nil
	time.Sleep(50 * time.Millisecond)
}

func itoa(v int) string { return fmt.Sprintf("%d", v) }
