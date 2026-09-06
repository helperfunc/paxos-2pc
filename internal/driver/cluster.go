// Package driver orchestrates a run: it owns the replicas (either as child
// processes or, for the tests, in-process), hosts the ten clients, reads the
// CSV test file and executes the sets, and implements the PrintLog / PrintDB /
// PrintStatus / PrintView functions plus the interactive prompt.
package driver

import (
	"sync"

	"paxosbank/internal/msg"
	"paxosbank/internal/transport"
)

// Cluster is the driver's handle on the five replicas. It has two
// implementations: ProcCluster (five child processes talking gob-over-TCP) and
// MemCluster (five replicas inside this process, used by the tests).
type Cluster interface {
	// Nodes lists the replica ids in order.
	Nodes() []string
	// SetLive connects or disconnects a replica.
	SetLive(id string, live bool) error
	// BeginSet tells a replica which test set is starting.
	BeginSet(id string, set int) error
	// Status returns a replica snapshot.
	Status(id string) (msg.NodeStatus, error)
	// DB returns a replica's datastore.
	DB(id string) (map[string]int, error)
	// Log returns a replica's Paxos log.
	Log(id string) ([]msg.LogLine, error)
	// SeqStatus returns a replica's A/C/E/X label for one sequence number.
	SeqStatus(id string, seq int) (string, error)
	// Views returns the new-view messages a replica sent or accepted.
	Views(id string) ([]msg.ViewRecord, error)
	// Checkpoints returns the checkpoints a replica has recorded.
	Checkpoints(id string) ([]msg.CheckpointRecord, error)
	// Send delivers a client message to a replica.
	Send(id string, e msg.Envelope)
	// Close shuts the cluster down.
	Close() error
}

// inboxRef is a late-bound transport.Inbox: the cluster is built before the
// client set exists, so replies are routed through this indirection.
type inboxRef struct {
	mu sync.RWMutex
	in transport.Inbox
}

func (r *inboxRef) set(in transport.Inbox) {
	r.mu.Lock()
	r.in = in
	r.mu.Unlock()
}

// Deliver implements transport.Inbox.
func (r *inboxRef) Deliver(e msg.Envelope) {
	r.mu.RLock()
	in := r.in
	r.mu.RUnlock()
	if in != nil {
		in.Deliver(e)
	}
}
