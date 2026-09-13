package node

import "paxosbank/internal/msg"

// Ctrl is the out-of-band control plane of a replica, exposed over net/rpc
// under the name "Ctrl". Control calls always work, even while the replica is
// disconnected, because the driver must be able to inspect a failed node.
type Ctrl struct {
	n        *Node
	shutdown func()
}

// NewCtrl wraps n. shutdown, if non-nil, is invoked by the Shutdown call.
func NewCtrl(n *Node, shutdown func()) *Ctrl { return &Ctrl{n: n, shutdown: shutdown} }

// Empty is the placeholder argument/reply type for control calls that need
// neither.
type Empty struct{}

// SetLiveArgs is the argument of SetLive.
type SetLiveArgs struct{ Live bool }

// SeqArgs is the argument of SeqStatus.
type SeqArgs struct{ Seq int }

// SetArgs is the argument of BeginSet.
type SetArgs struct{ Set int }

// StatusReply carries a replica snapshot.
type StatusReply struct{ S msg.NodeStatus }

// DBReply carries the datastore.
type DBReply struct{ DB map[string]int }

// LogReply carries the Paxos log.
type LogReply struct{ Lines []msg.LogLine }

// SeqStatusReply carries one A/C/E/X label.
type SeqStatusReply struct{ Status string }

// ViewsReply carries the recorded new-view messages.
type ViewsReply struct{ Views []msg.ViewRecord }

// CheckpointsReply carries the checkpoints a replica has recorded.
type CheckpointsReply struct{ Checkpoints []msg.CheckpointRecord }

// SetLive connects or disconnects the replica.
func (c *Ctrl) SetLive(a SetLiveArgs, _ *Empty) error { c.n.SetLive(a.Live); return nil }

// BeginSet tags subsequent new-view records with a test-set number.
func (c *Ctrl) BeginSet(a SetArgs, _ *Empty) error { c.n.BeginSet(a.Set); return nil }

// Status returns a snapshot of the replica.
func (c *Ctrl) Status(_ Empty, r *StatusReply) error { r.S = c.n.Status(); return nil }

// DB returns the datastore (PrintDB).
func (c *Ctrl) DB(_ Empty, r *DBReply) error { r.DB = c.n.DB(); return nil }

// Log returns the Paxos log (PrintLog).
func (c *Ctrl) Log(_ Empty, r *LogReply) error { r.Lines = c.n.Log(); return nil }

// SeqStatus returns the status of one sequence number (PrintStatus).
func (c *Ctrl) SeqStatus(a SeqArgs, r *SeqStatusReply) error {
	r.Status = c.n.SeqStatus(a.Seq)
	return nil
}

// Views returns the recorded new-view messages (PrintView).
func (c *Ctrl) Views(_ Empty, r *ViewsReply) error { r.Views = c.n.Views(); return nil }

// Checkpoints returns the checkpoints the replica has recorded
// (PrintCheckpoints).
func (c *Ctrl) Checkpoints(_ Empty, r *CheckpointsReply) error {
	r.Checkpoints = c.n.Checkpoints()
	return nil
}

// Shutdown terminates the replica process.
func (c *Ctrl) Shutdown(_ Empty, _ *Empty) error {
	if c.shutdown != nil {
		go c.shutdown()
	}
	return nil
}
