package node

import (
	"fmt"
	"time"

	"shardbank/internal/msg"
)

// ------------------------------------------------------------ lock table --

func (n *Node) locked(id int) bool { _, ok := n.locks[id]; return ok }

func (n *Node) lock(id int, txn string) {
	if id > 0 && n.owns(id) {
		n.locks[id] = txn
		n.vlog("lock %d by %s", id, txn)
	}
}

func (n *Node) release(txn string) {
	for id, holder := range n.locks {
		if holder == txn {
			delete(n.locks, id)
			n.vlog("unlock %d by %s", id, txn)
		}
	}
}

// ------------------------------------------------------- client interface --

// reply answers the client.  reason is empty unless it refines an aborted
// status; the client uses it to decide whether re-submitting is worth while.
func (n *Node) reply(t msg.Txn, status, reason string, bal int64) {
	if t.Client == "" {
		return
	}
	n.send(t.Client, &msg.Message{
		Kind:    msg.Reply,
		Txn:     t,
		Status:  status,
		Reason:  reason,
		Balance: bal,
		Leader:  n.leader,
		Ballot:  n.ballot,
	})
}

func (n *Node) finish(t msg.Txn, status, reason string, bal int64) {
	n.done[t.ID] = result{status: status, reason: reason, balance: bal}
	delete(n.live, t.ID)
	if n.isLeader {
		n.reply(t, status, reason, bal)
	}
}

// onRequest is the client entry point.  A replica that is not the leader
// forwards to the leader it knows, or triggers an election when there is none.
func (n *Node) onRequest(m *msg.Message) {
	t := m.Txn
	if r, ok := n.done[t.ID]; ok {
		n.reply(t, r.status, r.reason, r.balance) // exactly-once: replay the cached reply
		return
	}
	// An eventual read is answered by whichever replica the client
	// happened to pick, out of that replica's own executed state.  It never
	// goes to the leader, never waits for the log to drain and never waits for
	// a lock, which is precisely what makes it cheap -- and possibly stale.
	if t.Stale() {
		n.replicaRead(t)
		return
	}
	if !n.isLeader {
		if n.leader != "" && n.leader != n.id && time.Since(n.lastLeader) <= n.tm.Election {
			c := *m
			n.send(n.leader, &c)
			n.reply(t, msg.StatusNotLeader, "", 0)
			return
		}
		n.buffer(m)
		return
	}
	if n.live[t.ID] {
		return // already in flight; the reply will follow
	}
	if t.ReadOnly {
		if n.cfg.ClusterOf(t.Sender) != n.cl {
			n.reply(t, msg.StatusNotLeader, "", 0)
			return
		}
		n.startRead(t)
		return
	}
	sc := n.cfg.ClusterOf(t.Sender)
	rc := n.cfg.ClusterOf(t.Receiver)
	if sc != n.cl {
		n.reply(t, msg.StatusNotLeader, "", 0)
		return
	}
	if sc == rc {
		n.startIntra(t)
		return
	}
	n.startCross(t, rc)
}

// startIntra runs the single-cluster path: check the lock table, skip the
// transaction if either record is locked, otherwise lock both and replicate.
func (n *Node) startIntra(t msg.Txn) {
	if n.locked(t.Sender) || n.locked(t.Receiver) {
		n.vlog("skip %s: locked", t.ID)
		n.done[t.ID] = result{status: msg.StatusAborted, reason: msg.ReasonLocked}
		n.reply(t, msg.StatusAborted, msg.ReasonLocked, 0)
		return
	}
	n.lock(t.Sender, t.ID)
	n.lock(t.Receiver, t.ID)
	seq := n.nextSeq
	n.nextSeq++
	n.live[t.ID] = true
	n.propose(msg.Entry{Seq: seq, Phase: msg.Intra, Txn: t})
	n.replyAccepted(t)
}

// replyAccepted answers an eventual-consistency write the moment its entry has
// been appended and its ACCEPT broadcast.  Consensus and execution carry on
// behind the reply; the real outcome lands in the reply cache, where a later
// read -- or the driver's end-of-set report -- picks it up.  Nothing is written
// to that cache here, so the final status still overwrites this one.
func (n *Node) replyAccepted(t msg.Txn) {
	if msg.NormLevel(t.Level) != msg.Eventual {
		return
	}
	n.vlog("accepted %s without waiting for consensus", t.ID)
	n.reply(t, msg.StatusAccepted, "", 0)
}

// --------------------------------------------------------------- read-only --

// replicaRead serves an eventual read from the finalized version. The WAL
// identifies tentative P-phase changes, which must not leak if 2PC aborts.
func (n *Node) replicaRead(t msg.Txn) {
	v, ok := n.db.Get(t.Sender)
	for _, undo := range n.wal {
		v -= undo[t.Sender]
	}
	st := msg.StatusReadOK
	if !ok {
		st = msg.StatusNotLeader // this replica does not hold the item
	}
	n.done[t.ID] = result{status: st, balance: v}
	n.reply(t, st, "", v)
}

func (n *Node) startRead(t msg.Txn) {
	if !n.canPropose() {
		return
	}
	for _, r := range n.reads {
		if r.txn.ID == t.ID {
			return
		}
	}
	n.readProbe++
	r := &pendingRead{txn: t, waitSeq: n.nextSeq - 1,
		deadline: time.Now().Add(n.tm.ReadWait), probeID: n.readProbe,
		ballot: n.ballot, votes: map[string]bool{n.id: true}}
	n.reads = append(n.reads, r)
	n.sendReadProbe(r, time.Now())
	n.tickReads(time.Now())
}

func (n *Node) sendReadProbe(r *pendingRead, now time.Time) {
	r.lastProbe = now
	n.broadcast(&msg.Message{Kind: msg.Heartbeat, Ballot: r.ballot,
		CommitUpto: n.lastExec, ReqID: r.probeID})
}

// Reads use a fresh quorum round, without assigning a log sequence. Neither
// timeout nor cached heartbeat traffic can waive the leadership, execution or
// lock conditions. Sequential reads deliberately use this stronger path too.
func (n *Node) tickReads(now time.Time) {
	if !n.canPropose() {
		n.reads = nil
		return
	}
	keep := n.reads[:0]
	for _, r := range n.reads {
		if r.ballot != n.ballot {
			continue
		}
		held := len(r.votes) >= n.quor
		drained := n.lastExec >= r.waitSeq && !n.locked(r.txn.Sender)
		if !held || !drained {
			if now.Before(r.deadline) {
				if !held && now.Sub(r.lastProbe) >= n.tm.Heartbeat {
					n.sendReadProbe(r, now)
				}
				keep = append(keep, r)
			}
			continue
		}
		v, ok := n.db.Get(r.txn.Sender)
		st := msg.StatusReadOK
		if !ok {
			st = msg.StatusNotLeader
		}
		n.done[r.txn.ID] = result{status: st, balance: v}
		n.reply(r.txn, st, "", v)
	}
	n.reads = keep
}

// ----------------------------------------------------------- execution ----

// execSeq executes a sequenced entry (no-op, intra-shard transfer, cross-shard
// prepare, or a participant's standalone abort vote).
func (n *Node) execSeq(e *msg.Entry) error {
	if n.storageErr != nil {
		return n.storageErr
	}
	t := e.Txn
	if n.executedTxn[t.ID] && e.Phase != msg.Noop {
		return nil
	}
	if e.Phase != msg.Noop {
		delete(n.done, t.ID) // local admission refusals are not chosen outcomes
	}
	switch e.Phase {
	case msg.Noop:
		return nil
	case msg.Intra:
		bal, ok := n.db.Get(t.Sender)
		status := msg.StatusFailed
		if ok && bal >= t.Amount {
			deltas := map[int]int64{t.Sender: -t.Amount}
			deltas[t.Receiver] += t.Amount
			if err := n.db.Apply(deltas); err != nil {
				return err
			}
			status = msg.StatusSuccess
		}
		n.executedTxn[t.ID] = true
		n.release(t.ID)
		n.finish(t, status, "", 0)
	case msg.Prep:
		if _, applied := n.prep[t.ID]; applied {
			return nil
		}
		if err := n.execPrepare(e); err != nil {
			return err
		}
		n.executedTxn[t.ID] = true
	case msg.Abrt:
		// Standalone participant abort vote: nothing to undo, the record was
		// never touched.  The leader reports the vote to the coordinator.
		if e.AbortVote {
			n.executedTxn[t.ID] = true
			p := n.parts[t.ID]
			if p == nil {
				p = &partState{txn: t, seq: e.Seq}
				n.parts[t.ID] = p
			}
			p.voted = true
			p.voteAbort = true
			p.decided = true
			n.done[t.ID] = result{status: msg.StatusAborted, reason: msg.ReasonLocked}
			if n.isLeader {
				n.broadcastCluster(n.cfg.ClusterOf(t.Sender),
					&msg.Message{Kind: msg.TPCAbortVote, Txn: t})
			}
		}
	}
	return nil
}

// execPrepare applies the prepare phase of a cross-shard transaction: the
// coordinator cluster debits the sender, the participant cluster credits the
// receiver, both record an undo entry in the WAL and keep their locks.
func (n *Node) execPrepare(e *msg.Entry) error {
	if n.storageErr != nil {
		return n.storageErr
	}
	n.trackMissingDecision(e.Seq)
	t := e.Txn
	sc := n.cfg.ClusterOf(t.Sender)
	rc := n.cfg.ClusterOf(t.Receiver)
	switch {
	case sc == n.cl: // coordinator side
		n.lock(t.Sender, t.ID)
		bal, ok := n.db.Get(t.Sender)
		if ok && bal >= t.Amount {
			if err := n.db.Apply(map[int]int64{t.Sender: -t.Amount}); err != nil {
				return err
			}
			n.wal[t.ID] = map[int]int64{t.Sender: -t.Amount}
			n.prep[t.ID] = true
		} else {
			n.prep[t.ID] = false
		}
		if n.isLeader {
			c := n.coords[t.ID]
			if c == nil {
				// A new leader inherited an in-doubt prepare entry.
				c = &coordState{txn: t, seq: e.Seq, part: rc, deadline: time.Now()}
				n.coords[t.ID] = c
			}
			c.ownDone = true
			c.ownOK = n.prep[t.ID]
		}
	case rc == n.cl: // participant side
		n.lock(t.Receiver, t.ID)
		if err := n.db.Apply(map[int]int64{t.Receiver: t.Amount}); err != nil {
			return err
		}
		n.wal[t.ID] = map[int]int64{t.Receiver: t.Amount}
		n.prep[t.ID] = true
		p := n.parts[t.ID]
		if p == nil {
			p = &partState{txn: t, seq: e.Seq}
			n.parts[t.ID] = p
		}
		p.prepared = true
		if n.isLeader {
			p.voted = true
			n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCPrepared, Txn: t})
			// From the moment the vote is out we are in doubt: only the
			// coordinator may decide this transaction now.  Arm the
			// termination protocol, which stays silent as long as the
			// decision arrives within one period -- the ordinary case.
			if !p.decided && !p.proposed && p.pending == msg.Unknown {
				p.nextAsk = time.Now().Add(n.tm.Decision)
			}
		}
	}
	return nil
}

// execCA executes the second consensus round of a cross-shard transaction.
func (n *Node) execCA(e *msg.Entry) error {
	if n.storageErr != nil {
		return n.storageErr
	}
	t := e.Txn
	sc := n.cfg.ClusterOf(t.Sender)
	rc := n.cfg.ClusterOf(t.Receiver)
	commit := e.Phase == msg.Cmt
	if commit {
		// P already wrote the balances. Check that storage remains readable
		// before discarding the undo state and publishing the final outcome.
		item := t.Receiver
		if sc == n.cl {
			item = t.Sender
		}
		if _, found, err := n.db.Read(item); err != nil {
			return err
		} else if !found {
			return fmt.Errorf("prepared item %d is missing from database", item)
		}
	} else {
		// Undo whatever the prepare phase applied, then release the locks.
		if u, ok := n.wal[t.ID]; ok {
			neg := make(map[int]int64, len(u))
			for id, d := range u {
				neg[id] = -d
			}
			if err := n.db.Apply(neg); err != nil {
				return err
			}
		}
	}
	delete(n.caUndec, e.Seq)
	delete(n.wal, t.ID)
	n.release(t.ID)

	status := msg.StatusSuccess
	reason := ""
	if !commit {
		status = msg.StatusAborted
		if c := n.coords[t.ID]; c != nil && c.partAborted {
			// The participant refused because the receiver was locked by
			// another in-flight transaction; the transfer is worth retrying.
			reason = msg.ReasonLocked
		}
		if ok, seen := n.prep[t.ID]; seen && !ok && sc == n.cl {
			status = msg.StatusFailed // the sender did not have the funds
			reason = ""
		}
	}
	delete(n.prep, t.ID)

	if sc == n.cl { // coordinator
		if c := n.coords[t.ID]; c != nil {
			c.proposed = true
			c.decided = true
			c.decision = e.Phase
		}
		n.finish(t, status, reason, 0)
		if n.isLeader {
			c := n.coords[t.ID]
			if c == nil {
				c = &coordState{txn: t, seq: e.Seq, part: rc}
				n.coords[t.ID] = c
			}
			c.decided = true
			c.proposed = true
			c.decision = e.Phase
			if commit || !c.partAborted {
				c.sendDecision(n, time.Now())
			} else {
				c.acked = true
			}
		}
		return nil
	}
	if rc == n.cl { // participant
		p := n.parts[t.ID]
		if p == nil {
			p = &partState{txn: t, seq: e.Seq}
			n.parts[t.ID] = p
		}
		p.decided = true
		n.done[t.ID] = result{status: status, reason: reason}
		if n.isLeader {
			n.broadcastCluster(sc, &msg.Message{Kind: msg.TPCAck, Txn: t, Outcome: e.Phase.String()})
		}
	}
	return nil
}
