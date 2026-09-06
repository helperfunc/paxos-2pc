package node

import (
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
	// A sequential or eventual read is answered by whichever replica the client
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

// replicaRead answers a sequential or eventual read from this replica's own
// state.  Whatever it has executed is a prefix of the cluster's single total
// order, so the answer can be behind the leader's but never disagrees with it
// about the order things happened in.
//
// A locked record is read as it stands.  The lock means a prepare entry has
// committed and executed here and its decision has not, so the value on show is
// the prepared one -- already part of the agreed prefix, not a half-written
// state.
func (n *Node) replicaRead(t msg.Txn) {
	v, ok := n.db.Get(t.Sender)
	st := msg.StatusReadOK
	if !ok {
		st = msg.StatusNotLeader // this replica does not hold the item
	}
	n.done[t.ID] = result{status: st, balance: v}
	n.reply(t, st, "", v)
}

func (n *Node) startRead(t msg.Txn) {
	n.reads = append(n.reads, &pendingRead{
		txn:      t,
		waitSeq:  n.nextSeq - 1,
		deadline: time.Now().Add(n.tm.ReadWait),
	})
	n.tickReads(time.Now())
}

// tickReads answers the read-only requests the leader serves itself.  Two
// things have to be true of every one of them first:
//
//   - the log has drained past every transaction accepted before the read
//     arrived, so the read cannot miss a transfer the client was already told
//     about;
//   - and the record is unlocked, so the read does not observe a half-finished
//     two-phase commit.
//
// That is the whole of the specification's read, and it is what a request that
// named no consistency level gets: the leader answers from its own committed
// state, without consensus.
//
// A request that explicitly asks for linearizable adds the part the
// specification leaves out, and it is not free.  A leader that has been
// partitioned away still believes it leads, and answering out of its own
// database would let a client read a value a newer leader has already changed.
// So such a read is served only while the lease holds: a majority of the
// cluster has recognised this ballot within the last *heartbeat* period,
// through a PROMISE, an ACCEPTED or a HEARTBEAT-ACK.  One heartbeat is a safe
// window because an election only starts after a full election timeout of
// silence from the leader (300 ms against 60 ms), so no rival can have been
// elected inside it.  If the window has lapsed the read sends one heartbeat
// round of its own and waits for the answers -- the "quick round trip", well
// under a millisecond on loopback.
//
// A leader that still cannot confirm itself by the deadline answers nothing.
// Guessing would break the very promise the level makes, and staying silent is
// what a partitioned leader looks like from outside anyway: the client's
// timeout moves it on to another replica, and the reply is not cached, so the
// leader can serve the same read the moment it recovers its majority.
func (n *Node) tickReads(now time.Time) {
	if len(n.reads) == 0 {
		return
	}
	lease, leaseKnown := false, false
	keep := n.reads[:0]
	probe := false
	for _, r := range n.reads {
		// Only an explicitly linearizable read pays for the lease check, so
		// the lease itself is not even computed until one asks for it.
		held := true
		if r.txn.Leased() {
			if !leaseKnown {
				lease, leaseKnown = n.leaseOK(now), true
			}
			held = lease
			if !held && !r.probed {
				r.probed = true
				probe = true
			}
		}
		drained := n.lastExec >= r.waitSeq && !n.locked(r.txn.Sender)
		if (!drained || !held) && now.Before(r.deadline) {
			keep = append(keep, r)
			continue
		}
		if !held {
			n.vlog("read of %d dropped: cannot confirm leadership", r.txn.Sender)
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
	if probe {
		n.probeLease(now)
	}
}

// ----------------------------------------------------------- execution ----

// execSeq executes a sequenced entry (no-op, intra-shard transfer, cross-shard
// prepare, or a participant's standalone abort vote).
func (n *Node) execSeq(e *msg.Entry) {
	t := e.Txn
	switch e.Phase {
	case msg.Noop:
		return
	case msg.Intra:
		bal, ok := n.db.Get(t.Sender)
		status := msg.StatusFailed
		if ok && bal >= t.Amount {
			_ = n.db.Apply(map[int]int64{t.Sender: -t.Amount, t.Receiver: t.Amount})
			status = msg.StatusSuccess
		}
		n.release(t.ID)
		n.finish(t, status, "", 0)
	case msg.Prep:
		n.execPrepare(e)
	case msg.Abrt:
		// Standalone participant abort vote: nothing to undo, the record was
		// never touched.  The leader reports the vote to the coordinator.
		if e.AbortVote {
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
}

// execPrepare applies the prepare phase of a cross-shard transaction: the
// coordinator cluster debits the sender, the participant cluster credits the
// receiver, both record an undo entry in the WAL and keep their locks.
func (n *Node) execPrepare(e *msg.Entry) {
	t := e.Txn
	sc := n.cfg.ClusterOf(t.Sender)
	rc := n.cfg.ClusterOf(t.Receiver)
	switch {
	case sc == n.cl: // coordinator side
		n.lock(t.Sender, t.ID)
		bal, ok := n.db.Get(t.Sender)
		if ok && bal >= t.Amount {
			_ = n.db.Apply(map[int]int64{t.Sender: -t.Amount})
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
		_ = n.db.Apply(map[int]int64{t.Receiver: t.Amount})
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
}

// execCA executes the second consensus round of a cross-shard transaction.
func (n *Node) execCA(e *msg.Entry) {
	t := e.Txn
	sc := n.cfg.ClusterOf(t.Sender)
	rc := n.cfg.ClusterOf(t.Receiver)
	commit := e.Phase == msg.Cmt
	if !commit {
		// Undo whatever the prepare phase applied, then release the locks.
		if u, ok := n.wal[t.ID]; ok {
			neg := make(map[int]int64, len(u))
			for id, d := range u {
				neg[id] = -d
			}
			_ = n.db.Apply(neg)
		}
	}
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
			c.decision = e.Phase
			if commit || !c.partAborted {
				c.sendDecision(n, time.Now())
			} else {
				c.acked = true
			}
		}
		return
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
}
