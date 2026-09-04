package node

import (
	"time"

	"shardbank/internal/msg"
)

// coordState is the coordinator cluster's view of one cross-shard transaction.
type coordState struct {
	txn         msg.Txn
	seq         int  // sequence number of the P entry; the C/A entry reuses it
	part        int  // participant cluster
	prepared    bool // participant voted yes
	partAborted bool // participant voted no
	ownDone     bool // our own P entry has executed
	ownOK       bool // ... and the debit actually happened
	proposed    bool // the second-round entry has been proposed
	decided     bool
	decision    msg.Phase
	acked       bool
	deadline    time.Time // waiting for PREPARED
	lastSend    time.Time
	sends       int
}

// sendDecision broadcasts the 2PC outcome to the participant cluster.  It is
// repeated until an acknowledgment arrives.
func (c *coordState) sendDecision(n *Node, now time.Time) {
	k := msg.TPCCommit
	if c.decision != msg.Cmt {
		k = msg.TPCAbort
	}
	c.lastSend = now
	c.sends++
	n.vlog("2pc decision %v for %s to c%d", k, c.txn.ID, c.part)
	n.broadcastCluster(c.part, &msg.Message{Kind: k, Txn: c.txn, Seq: c.seq})
}

// partState is the participant cluster's view of one cross-shard transaction.
type partState struct {
	txn       msg.Txn
	seq       int
	prepared  bool // our P entry executed (the credit was applied)
	voted     bool
	voteAbort bool
	proposed  bool // the second-round entry has been proposed
	decided   bool
	pending   msg.Kind  // decision that arrived before our prepare executed
	inquire   bool      // in-doubt after a leader change
	nextAsk   time.Time // next inquiry
	giveUp    time.Time // abort unilaterally after this
}

// startCross runs the coordinator side of a cross-shard transfer: check the
// lock and the balance, lock the sender, replicate a P entry and ask the
// participant cluster to prepare.
func (n *Node) startCross(t msg.Txn, rc int) {
	if n.locked(t.Sender) {
		n.vlog("skip %s: sender locked", t.ID)
		n.done[t.ID] = result{status: msg.StatusAborted, reason: msg.ReasonLocked}
		n.reply(t, msg.StatusAborted, msg.ReasonLocked, 0)
		return
	}
	bal, ok := n.db.Get(t.Sender)
	if !ok || bal < t.Amount {
		n.done[t.ID] = result{status: msg.StatusFailed}
		n.reply(t, msg.StatusFailed, "", 0)
		return
	}
	n.lock(t.Sender, t.ID)
	seq := n.nextSeq
	n.nextSeq++
	n.live[t.ID] = true
	n.coords[t.ID] = &coordState{
		txn:      t,
		seq:      seq,
		part:     rc,
		deadline: time.Now().Add(n.tm.Prepared),
	}
	n.propose(msg.Entry{Seq: seq, Phase: msg.Prep, Txn: t})
	n.broadcastCluster(rc, &msg.Message{Kind: msg.TPCPrepare, Txn: t})
}

// onTwoPC handles every cross-cluster message.  Cross-cluster traffic is
// addressed to the whole remote cluster because the sender cannot know which
// replica is currently the leader there; a replica that is not the leader
// forwards to the leader it knows, or triggers an election.
func (n *Node) onTwoPC(m *msg.Message) {
	t := m.Txn
	switch m.Kind {
	case msg.TPCPrepare:
		if !n.leaderOrDefer(m) {
			return
		}
		n.onPrepareRequest(t)
	case msg.TPCPrepared:
		if c := n.coords[t.ID]; c != nil {
			c.prepared = true
			n.tickCoordinators(time.Now())
		}
	case msg.TPCAbortVote:
		if c := n.coords[t.ID]; c != nil {
			c.partAborted = true
			n.tickCoordinators(time.Now())
		}
	case msg.TPCCommit, msg.TPCAbort:
		if !n.leaderOrDefer(m) {
			return
		}
		n.onDecision(m)
	case msg.TPCAck:
		if c := n.coords[t.ID]; c != nil {
			c.acked = true
		}
	case msg.TPCInquire:
		n.onInquire(m)
	case msg.TPCOutcome:
		p := n.parts[t.ID]
		if p == nil || p.decided || p.proposed || !n.isLeader {
			return
		}
		ph := msg.Abrt
		if m.Outcome == "C" {
			ph = msg.Cmt
		}
		p.proposed = true
		p.inquire = false
		n.propose(msg.Entry{Seq: p.seq, Phase: ph, Second: true, Txn: t})
	}
}

// leaderOrDefer reports whether this replica may act on a cross-cluster
// message.  Otherwise it forwards or buffers it.
func (n *Node) leaderOrDefer(m *msg.Message) bool {
	if n.isLeader {
		return true
	}
	if n.leader != "" && n.leader != n.id && time.Since(n.lastLeader) <= n.tm.Election {
		c := *m
		n.send(n.leader, &c)
		return false
	}
	n.buffer(m)
	return false
}

// onPrepareRequest is the participant leader's reaction to PREPARE: lock the
// receiver and replicate a P record, or replicate an abort record when the
// receiver is already locked.
func (n *Node) onPrepareRequest(t msg.Txn) {
	if p := n.parts[t.ID]; p != nil {
		// Duplicate PREPARE: repeat whatever vote we already made.
		sc := n.cfg.ClusterOf(t.Sender)
		switch {
		case p.voteAbort:
			n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAbortVote, Txn: t})
		case p.prepared:
			n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCPrepared, Txn: t})
		}
		return
	}
	seq := n.nextSeq
	n.nextSeq++
	p := &partState{txn: t, seq: seq}
	n.parts[t.ID] = p
	if n.locked(t.Receiver) {
		p.voteAbort = true
		n.vlog("participant abort %s: receiver locked", t.ID)
		n.propose(msg.Entry{Seq: seq, Phase: msg.Abrt, AbortVote: true, Txn: t})
		return
	}
	n.lock(t.Receiver, t.ID)
	n.propose(msg.Entry{Seq: seq, Phase: msg.Prep, Txn: t})
}

// onDecision is the participant leader's reaction to the 2PC outcome.
func (n *Node) onDecision(m *msg.Message) {
	t := m.Txn
	n.vlog("2pc decision %v received for %s", m.Kind, t.ID)
	sc := n.cfg.ClusterOf(t.Sender)
	p := n.parts[t.ID]
	if p == nil {
		if _, ok := n.done[t.ID]; ok {
			n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAck, Txn: t})
			return
		}
		// We never saw the prepare: there is nothing to commit or undo.
		n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAck, Txn: t, Outcome: "unknown"})
		return
	}
	if p.decided || p.voteAbort {
		n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAck, Txn: t})
		return
	}
	ph := msg.Abrt
	if m.Kind == msg.TPCCommit {
		ph = msg.Cmt
	}
	if !p.prepared {
		p.pending = m.Kind // our own prepare entry has not executed yet
		return
	}
	if p.proposed {
		return
	}
	p.proposed = true
	p.inquire = false
	n.propose(msg.Entry{Seq: p.seq, Phase: ph, Second: true, Txn: t})
}

// onInquire answers a participant that lost its coordinator mid-transaction.
func (n *Node) onInquire(m *msg.Message) {
	t := m.Txn
	r, ok := n.done[t.ID]
	if !ok {
		return
	}
	out := "A"
	if r.status == msg.StatusSuccess {
		out = "C"
	}
	n.send(m.From, &msg.Message{Kind: msg.TPCOutcome, Txn: t, Outcome: out})
}

// tickCoordinators applies the coordinator's decision rules and re-sends the
// outcome until the participant acknowledges it.
func (n *Node) tickCoordinators(now time.Time) {
	for _, c := range n.coords {
		if !c.proposed {
			switch {
			case c.prepared && c.ownDone && c.ownOK:
				c.proposed = true
				n.propose(msg.Entry{Seq: c.seq, Phase: msg.Cmt, Second: true, Txn: c.txn})
			case c.partAborted, c.ownDone && !c.ownOK, now.After(c.deadline):
				c.proposed = true
				n.vlog("coordinator abort %s (partAbort=%v ownOK=%v timeout=%v)",
					c.txn.ID, c.partAborted, c.ownOK, now.After(c.deadline))
				n.propose(msg.Entry{Seq: c.seq, Phase: msg.Abrt, Second: true, Txn: c.txn})
			}
			continue
		}
		if c.decided && !c.acked && c.sends < 20 && now.Sub(c.lastSend) >= n.tm.Resend {
			c.sendDecision(n, now)
		}
	}
}

// tickParticipants drives deferred decisions and in-doubt resolution.
func (n *Node) tickParticipants(now time.Time) {
	if !n.isLeader {
		return
	}
	for _, p := range n.parts {
		if p.decided || p.proposed {
			continue
		}
		if p.pending != msg.Unknown && p.prepared {
			ph := msg.Abrt
			if p.pending == msg.TPCCommit {
				ph = msg.Cmt
			}
			p.proposed = true
			n.propose(msg.Entry{Seq: p.seq, Phase: ph, Second: true, Txn: p.txn})
			continue
		}
		if !p.inquire {
			continue
		}
		if now.After(p.giveUp) {
			// The coordinator cluster never answered.  Abort unilaterally so
			// the locks and the WAL entry are not held forever.
			p.proposed = true
			p.inquire = false
			n.vlog("participant giving up on %s, aborting", p.txn.ID)
			n.propose(msg.Entry{Seq: p.seq, Phase: msg.Abrt, Second: true, Txn: p.txn})
			continue
		}
		if now.After(p.nextAsk) {
			p.nextAsk = now.Add(n.tm.Resend)
			n.broadcastCluster(n.cfg.ClusterOf(p.txn.Sender),
				&msg.Message{Kind: msg.TPCInquire, Txn: p.txn})
		}
	}
}

// recoverInDoubt rebuilds the 2PC state a freshly elected leader inherits.
// A prepare entry with no matching commit or abort entry means the previous
// leader died mid-transaction.  As coordinator we may safely abort (a commit
// decision would have left a committed C entry in the log we just merged); as
// participant we must ask the coordinator cluster what happened.
func (n *Node) recoverInDoubt() {
	now := time.Now()
	for seq, e := range n.seqLog {
		if !e.Committed || e.Phase != msg.Prep {
			continue
		}
		if ca, ok := n.caLog[seq]; ok && ca.Committed {
			continue
		}
		t := e.Txn
		if _, fin := n.done[t.ID]; fin {
			continue
		}
		sc := n.cfg.ClusterOf(t.Sender)
		rc := n.cfg.ClusterOf(t.Receiver)
		if sc == n.cl {
			if n.coords[t.ID] == nil {
				n.vlog("in-doubt coordinator entry seq=%d txn=%s", seq, t.ID)
				n.coords[t.ID] = &coordState{txn: t, seq: seq, part: rc, deadline: now}
			}
			continue
		}
		if rc == n.cl && n.parts[t.ID] == nil {
			n.vlog("in-doubt participant entry seq=%d txn=%s", seq, t.ID)
			n.parts[t.ID] = &partState{
				txn:      t,
				seq:      seq,
				prepared: seq <= n.lastExec,
				inquire:  true,
				giveUp:   now.Add(n.tm.InquireWait),
			}
		}
	}
}
