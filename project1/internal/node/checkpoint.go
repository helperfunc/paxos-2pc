package node

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"paxosbank/internal/msg"
)

// This file implements the spec's first bonus part: checkpointing.
//
// Every CheckpointPeriod executed requests the leader takes the sequence
// number n of the last request reflected in its state, hashes that state, and
// sends <CHECKPOINT, n, d> to every replica. A replica that has executed n
// checks the digest against its own; one that is behind fetches the state
// itself with STATE-REQUEST / STATE-RESPONSE instead of replaying the log.
// Installing a checkpoint at n lets a replica throw away everything at or
// below n: log entries, the accept/commit bookkeeping that goes with them, and
// the new-view, prepare and promise material for those sequence numbers.

// stateDigest is the SHA-256 of a canonical encoding of the replicated state:
// every key of the datastore with its balance in key order, followed by the
// per-client last-reply table (timestamp and result) in client order. Two
// replicas that have executed the same prefix of the log encode the same bytes
// and so produce the same digest.
func (n *Node) stateDigest() string {
	var b strings.Builder
	keys := make([]string, 0, len(n.balances))
	for k := range n.balances {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString("bal ")
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Itoa(n.balances[k]))
		b.WriteByte('\n')
	}
	cls := make([]string, 0, len(n.lastRep))
	for c := range n.lastRep {
		cls = append(cls, c)
	}
	sort.Strings(cls)
	for _, c := range cls {
		r := n.lastRep[c]
		fmt.Fprintf(&b, "rep %s=%d:%s\n", c, r.TS, r.Result)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

// replyRecords flattens the last-reply table for a state transfer.
func (n *Node) replyRecords() []msg.ReplyRecord {
	out := make([]msg.ReplyRecord, 0, len(n.lastRep))
	for c, r := range n.lastRep {
		out = append(out, msg.ReplyRecord{Client: c, TS: r.TS, Result: r.Result, Ballot: r.Ballot})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Client < out[j].Client })
	return out
}

// Checkpoints returns the checkpoints this replica has recorded, oldest first.
// Only the last one is protocol state - the spec has a node discard every
// earlier checkpoint - but the whole list is kept, compactly, so that
// PrintCheckpoints can show how the run progressed.
func (n *Node) Checkpoints() []msg.CheckpointRecord {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]msg.CheckpointRecord(nil), n.chkHistory...)
}

// maybeCheckpoint is called by the leader after every execution: once its
// execution point has advanced a whole period past the last checkpoint it
// publishes a new one.
func (n *Node) maybeCheckpoint() {
	p := n.cfg.CheckpointPeriod
	if !n.isLeader || p <= 0 || n.lastExec-n.chkSeq < p {
		return
	}
	seq, d := n.lastExec, n.stateDigest()
	n.vlog("CHECKPOINT %d %s", seq, msg.ShortDigest(d))
	n.broadcast(msg.Envelope{Kind: msg.KCheckpoint, Seq: seq, Digest: d})
	n.installCheckpoint(seq, d, "made")
}

// installCheckpoint records a checkpoint at seq and discards everything it
// makes redundant.
func (n *Node) installCheckpoint(seq int, digest, how string) {
	if seq <= n.chkSeq {
		return
	}
	n.chkSeq, n.chkDigest = seq, digest
	n.chkHistory = append(n.chkHistory, msg.CheckpointRecord{
		Seq: seq, Digest: digest, Set: n.curSet, How: how,
	})
	for s := range n.log {
		if s <= seq {
			delete(n.log, s)
		}
	}
	for i := range n.views {
		n.views[i].Entries = entriesAbove(n.views[i].Entries, seq)
	}
	for id, a := range n.acks {
		a.entries = entriesAbove(a.entries, seq)
		n.acks[id] = a
	}
	n.bufPrepare = nil
	if n.maxSeq < seq {
		n.maxSeq = seq
	}
	if n.nextSeq <= seq {
		n.nextSeq = seq + 1
	}
}

// entriesAbove copies the entries above seq. It allocates rather than
// filtering in place, because the same slice may still be on its way to a peer
// inside an envelope.
func entriesAbove(in []msg.LogEntry, seq int) []msg.LogEntry {
	var out []msg.LogEntry
	for _, e := range in {
		if e.Seq > seq {
			out = append(out, e)
		}
	}
	return out
}

func (n *Node) onCheckpoint(e msg.Envelope, now time.Time) {
	if e.Seq <= n.chkSeq {
		return
	}
	switch {
	case e.Seq == n.lastExec:
		if d := n.stateDigest(); d != e.Digest {
			log.Printf("[%s] checkpoint %d: my digest %s does not match %s from %s; "+
				"requesting a state transfer",
				n.id, e.Seq, msg.ShortDigest(d), msg.ShortDigest(e.Digest), e.From)
			n.requestState(e.Seq, e.From, now)
			return
		}
		n.installCheckpoint(e.Seq, e.Digest, "verified")
	case e.Seq < n.lastExec:
		// We are past the checkpoint, so we cannot recompute the state as it
		// was at e.Seq and cannot check the digest; the instances it covers are
		// executed, so the checkpoint is safe to install anyway.
		n.installCheckpoint(e.Seq, e.Digest, "adopted")
	default:
		// Behind the checkpoint: fetch the state instead of the log.
		n.requestState(e.Seq, e.From, now)
	}
}

// requestState asks for the state up to seq. It goes to the node that told us
// about the checkpoint if we know one, and to everybody otherwise, because any
// node that has executed seq can answer.
//
// Asking for a sequence number we have executed ourselves means we are
// repairing state that failed its digest check, so the answer is installed
// even though it does not move the execution point forward.
func (n *Node) requestState(seq int, from string, now time.Time) {
	if seq <= n.lastExec {
		n.stateRepair = true
	}
	if seq > n.wantState {
		n.wantState = seq
	}
	n.lastStateReq = now
	e := msg.Envelope{Kind: msg.KStateReq, Seq: seq}
	if from != "" && from != n.id {
		n.send(from, e)
		return
	}
	n.broadcast(e)
}

// retryState re-sends an outstanding state request on the catch-up tick, so
// that a state transfer still completes if the node it asked has died.
func (n *Node) retryState(now time.Time) {
	if n.wantState <= n.lastExec {
		n.wantState = 0
		return
	}
	n.lastStateReq = now
	n.broadcast(msg.Envelope{Kind: msg.KStateReq, Seq: n.wantState})
}

func (n *Node) onStateReq(e msg.Envelope) {
	if n.lastExec < e.Seq || n.lastExec == 0 {
		return // we do not have the state that was asked for
	}
	bal := make(map[string]int, len(n.balances))
	for k, v := range n.balances {
		bal[k] = v
	}
	n.send(e.From, msg.Envelope{
		Kind: msg.KStateResp, Ballot: n.view, Seq: n.lastExec,
		Digest: n.stateDigest(), Balances: bal, Replies: n.replyRecords(),
	})
}

func (n *Node) onStateResp(e msg.Envelope, now time.Time) {
	n.adoptView(e.Ballot)
	if e.Seq < n.lastExec || (e.Seq == n.lastExec && !n.stateRepair) {
		return
	}
	n.balances = make(map[string]int, len(e.Balances))
	for k, v := range e.Balances {
		n.balances[k] = v
	}
	n.lastRep = make(map[string]msg.Envelope, len(e.Replies))
	for _, r := range e.Replies {
		n.lastRep[r.Client] = msg.Envelope{
			Kind: msg.KReply, From: n.id, Ballot: r.Ballot,
			TS: r.TS, Client: r.Client, Result: r.Result,
		}
	}
	n.lastExec = e.Seq
	// Anything we were waiting for that the transferred reply table already
	// answers is done.
	for k, p := range n.pending {
		if last, ok := n.lastRep[p.req.Client]; ok && p.req.TS <= last.TS {
			delete(n.pending, k)
		}
	}
	n.vlog("installed state up to seq %d from %s", e.Seq, e.From)
	n.installCheckpoint(e.Seq, e.Digest, "state transfer")
	n.wantState = 0
	n.stateRepair = false
	n.tryExecute()
	n.updateTimer(now)
}
