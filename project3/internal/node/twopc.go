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
//
// A participant that has voted PREPARED is *in doubt* until it learns the
// outcome, and it never resolves that doubt by itself: the coordinator may
// already have committed.  nextAsk drives the termination protocol instead --
// while in doubt the leader asks the coordinator cluster for the decision every
// Timers.Decision, and the locks the prepare round took stay held.  That is the
// blocking behaviour two-phase commit requires.
type partState struct {
	txn       msg.Txn
	seq       int
	prepared  bool // our P entry executed (the credit was applied)
	voted     bool
	voteAbort bool
	proposed  bool // the second-round entry has been proposed
	decided   bool
	pending   msg.Kind  // decision that arrived before our prepare executed
	nextAsk   time.Time // next DECISION-REQUEST; zero while we are not in doubt
}

// askDecision sends one round of the termination protocol.  It goes to every
// node of the coordinator cluster, not just its leader: the cluster may have
// none, and any node that knows the outcome can answer.
func (p *partState) askDecision(n *Node, now time.Time) {
	p.nextAsk = now.Add(n.tm.Decision)
	n.vlog("2pc decision request for %s to c%d", p.txn.ID, n.cfg.ClusterOf(p.txn.Sender))
	n.broadcastCluster(n.cfg.ClusterOf(p.txn.Sender),
		&msg.Message{Kind: msg.TPCDecisionReq, Txn: p.txn, Seq: p.seq})
}

// inDoubtParticipant reports whether this replica holds a transaction it has
// prepared as a participant and has not yet been told the outcome of.  Its
// locks cannot be released until a leader of this cluster runs the termination
// protocol, so the cluster needs one even when no client is asking for
// anything.
func (n *Node) inDoubtParticipant() bool {
	for _, p := range n.parts {
		if p.prepared && !p.decided && !p.proposed {
			return true
		}
	}
	return false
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
	// An eventual-consistency transfer is answered here, once the coordinator's
	// prepare entry has been accepted; the two-phase commit runs behind the
	// reply exactly as the intra-shard consensus does.
	n.replyAccepted(t)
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
		if !n.leaderOrDefer(m) {
			return
		}
		if c := n.coords[t.ID]; c != nil {
			c.prepared = true
			n.tickCoordinators(time.Now())
		}
	case msg.TPCAbortVote:
		if !n.leaderOrDefer(m) {
			return
		}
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
	case msg.TPCDecisionReq:
		n.onDecisionRequest(m)
	case msg.TPCDecision:
		p := n.parts[t.ID]
		if p == nil || p.decided || p.proposed || !p.prepared || !n.isLeader {
			return
		}
		ph := msg.Abrt
		if m.Outcome == "C" {
			ph = msg.Cmt
		}
		n.vlog("2pc decision %s learned for %s", m.Outcome, t.ID)
		p.proposed = true
		p.nextAsk = time.Time{}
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
		case p.voteAbort && p.voted:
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
	if p.decided {
		n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAck, Txn: t})
		return
	}
	if p.voteAbort {
		return // the standalone abort still needs its own acceptance quorum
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
	p.nextAsk = time.Time{}
	n.propose(msg.Entry{Seq: p.seq, Phase: ph, Second: true, Txn: t})
}

// onDecisionRequest is the coordinator cluster's side of the termination
// protocol.  Every node of the cluster receives the request, because the
// participant cannot know which of them leads -- or whether any of them does.
//
//   - A node that already knows the decision answers it, leader or not.  That
//     is what lets a participant finish the moment a single coordinator replica
//     comes back, with no election at all.
//   - A node that has a P entry but no decision treats the request as a pending
//     client request: the leader resolves the in-doubt entry, and a cluster
//     with no leader starts its election timer, so an inquiry alone can wake a
//     recovered coordinator cluster that has had no client request since.
//   - A node that has never heard of the transaction stays silent.  Answering
//     "abort" here would be wrong: it may simply be a replica that missed the
//     prepare round, while a majority of its cluster committed the C entry.
func (n *Node) onDecisionRequest(m *msg.Message) {
	t := m.Txn
	if out, ok := n.decisionFor(t.ID); ok {
		n.send(m.From, &msg.Message{Kind: msg.TPCDecision, Txn: t, Outcome: out})
		return
	}
	if n.prepEntry(t.ID) == nil && n.coords[t.ID] == nil {
		return
	}
	if !n.leaderOrDefer(m) {
		return
	}
	n.resolveInDoubt(t)
}

// decisionFor reports a consensus-backed final outcome. A local admission
// refusal in the reply cache is not a 2PC decision and cannot authorize undo.
func (n *Node) decisionFor(id string) (string, bool) {
	for _, e := range n.caLog {
		if e.Committed && e.Txn.ID == id {
			if e.Phase == msg.Cmt {
				return "C", true
			}
			return "A", true
		}
	}
	return "", false
}

// prepEntry finds the committed prepare entry of a transaction.
func (n *Node) prepEntry(id string) *msg.Entry {
	for _, e := range n.seqLog {
		if e.Committed && e.Phase == msg.Prep && e.Txn.ID == id {
			return e
		}
	}
	return nil
}

// resolveInDoubt is the coordinator leader's reaction to a decision request for
// a transaction it has a prepare entry for but no decision.  If it never built
// coordinator state for the entry -- it inherited it from a dead leader -- it
// adopts it now with an expired deadline, so the rule in tickCoordinators
// decides ABORT immediately.
//
// Deciding ABORT for such an entry is safe.  A 2PC COMMIT is only ever sent
// after the C entry has been committed by a majority of this cluster, and any
// entry a majority committed appears in the promise quorum a new leader merges
// its log from.  So a leader that finds no C entry can be certain none was
// committed, and therefore that no COMMIT was ever sent: nobody can have been
// told that the transaction committed.
func (n *Node) resolveInDoubt(t msg.Txn) {
	c := n.coords[t.ID]
	if c == nil {
		e := n.prepEntry(t.ID)
		if e == nil {
			return
		}
		n.vlog("adopting in-doubt coordinator entry seq=%d txn=%s", e.Seq, t.ID)
		c = &coordState{
			txn:      t,
			seq:      e.Seq,
			part:     n.cfg.ClusterOf(t.Receiver),
			deadline: time.Now(),
		}
		n.coords[t.ID] = c
	}
	if c.decided {
		c.sendDecision(n, time.Now())
		return
	}
	n.tickCoordinators(time.Now())
}

// tickCoordinators applies the coordinator's decision rules and re-sends the
// outcome until the participant acknowledges it.
func (n *Node) tickCoordinators(now time.Time) {
	if !n.canPropose() {
		return
	}
	for _, c := range n.coords {
		if n.storageErr != nil {
			return
		}
		if c.decided {
			if !c.acked && now.Sub(c.lastSend) >= n.tm.Resend {
				c.sendDecision(n, now)
			}
			continue
		}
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
	}
}

// tickParticipants drives deferred decisions and the termination protocol.
//
// The protocol runs for as long as the participant is in doubt: it never gives
// up and never decides on its own, so a coordinator cluster that stays without
// a majority for the rest of the test set leaves the participant holding its
// locks -- the blocking two-phase commit is famous for.  The traffic is bounded
// at one round per Timers.Decision per in-doubt transaction, and the flush that
// starts the next set clears everything.
func (n *Node) tickParticipants(now time.Time) {
	if !n.isLeader {
		return
	}
	for _, p := range n.parts {
		if n.storageErr != nil {
			return
		}
		if p.decided || p.proposed || !p.prepared {
			continue
		}
		if p.pending != msg.Unknown {
			ph := msg.Abrt
			if p.pending == msg.TPCCommit {
				ph = msg.Cmt
			}
			p.proposed = true
			p.nextAsk = time.Time{}
			n.propose(msg.Entry{Seq: p.seq, Phase: ph, Second: true, Txn: p.txn})
			continue
		}
		if !p.nextAsk.IsZero() && now.After(p.nextAsk) {
			p.askDecision(n, now)
		}
	}
}

// recoverInDoubt rebuilds the 2PC state a freshly elected leader inherits.
// A prepare entry with no matching commit or abort entry means the previous
// leader died mid-transaction.  As coordinator we may safely abort (see
// resolveInDoubt for why); as participant we take over the termination protocol
// and ask the coordinator cluster at once, without waiting out a period.
func (n *Node) recoverInDoubt() {
	now := time.Now()
	for seq, e := range n.seqLog {
		if !e.Committed || e.Phase != msg.Prep {
			continue
		}
		ca, hasCA := n.caLog[seq]
		if hasCA && ca.Committed {
			// A follower that executed the outcome previously did not own the
			// coordinator's resend timer. Take it over after election.
			if n.cfg.ClusterOf(e.Txn.Sender) == n.cl {
				c := n.coords[e.Txn.ID]
				if c == nil {
					c = &coordState{txn: e.Txn, seq: seq, part: n.cfg.ClusterOf(e.Txn.Receiver)}
					n.coords[e.Txn.ID] = c
				}
				c.proposed, c.decided, c.decision = true, true, ca.Phase
			}
			continue
		}
		t := e.Txn
		if _, fin := n.done[t.ID]; fin {
			continue
		}
		sc := n.cfg.ClusterOf(t.Sender)
		rc := n.cfg.ClusterOf(t.Receiver)
		if sc == n.cl {
			c := n.coords[t.ID]
			if c == nil {
				n.vlog("in-doubt coordinator entry seq=%d txn=%s", seq, t.ID)
				c = &coordState{txn: t, seq: seq, part: rc}
				n.coords[t.ID] = c
			}
			if hasCA {
				// A previous view already decided this transaction and its
				// decision entry is still undecided.  checkPromises has just
				// re-proposed it under our ballot, so it will commit on its
				// own; proposing a different value at the same key would be
				// exactly the Paxos violation the promise quorum rules out.
				c.proposed = true
				c.decision = ca.Phase
				continue
			}
			// A PREPARED vote is sent once, to the leader that asked for it.
			// This view will never see the one the previous view was waiting
			// for, so the deadline is re-armed to now and the rule in
			// tickCoordinators decides on the next tick: commit if the vote is
			// already in and our own prepare succeeded, abort otherwise.
			c.deadline = now
			continue
		}
		if rc == n.cl {
			p := n.parts[t.ID]
			if p == nil {
				n.vlog("in-doubt participant entry seq=%d txn=%s", seq, t.ID)
				p = &partState{txn: t, seq: seq, prepared: seq <= n.lastExec}
				n.parts[t.ID] = p
			}
			if hasCA {
				p.proposed = true // as above: the decision is already in the log
				p.nextAsk = time.Time{}
				continue
			}
			// We took over an in-doubt transaction, either as a state we
			// carried as a follower or as one reconstructed from the log.
			// Either way we are in doubt from this instant, so ask straight
			// away rather than waiting out a full retry period first.
			if p.prepared && !p.decided && !p.proposed && p.pending == msg.Unknown {
				p.askDecision(n, now)
			}
		}
	}
}
