package node

import (
	"fmt"
	"sort"
	"time"

	"shardbank/internal/msg"
)

// ------------------------------------------------------------- leadership --

// startElection begins phase 1 of Multi-Paxos with a fresh ballot.
func (n *Node) startElection() {
	now := time.Now()
	quiet := n.tm.ElectDelay
	if quiet <= 0 {
		quiet = n.tm.Tick
	}
	if !n.lastPrepare.IsZero() && now.Sub(n.lastPrepare) < quiet {
		n.electAt = n.lastPrepare.Add(quiet)
		return
	}
	r := n.promised.Round
	if n.ballot.Round > r {
		r = n.ballot.Round
	}
	b := msg.Ballot{Round: r + 1, Node: n.idx}
	n.promised = b
	n.candidate = true
	n.isLeader = false
	n.leader = ""
	n.lastLeader = now
	n.promises = map[string][]msg.Entry{n.id: n.snapshotEntries()}
	n.vlog("election: ballot=(%d,%d)", b.Round, b.Node)
	n.broadcast(&msg.Message{Kind: msg.Prepare, Ballot: b, CommitUpto: n.lastExec})
	n.checkPromises(b)
}

func (n *Node) snapshotEntries() []msg.Entry {
	out := make([]msg.Entry, 0, len(n.seqLog)+len(n.caLog))
	for _, e := range n.seqLog {
		out = append(out, *e)
	}
	for _, e := range n.caLog {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return out[i].Second != out[j].Second && !out[i].Second
	})
	return out
}

func (n *Node) onPrepare(m *msg.Message) {
	now := time.Now()
	n.lastPrepare = now
	if !n.promised.Less(m.Ballot) && !n.promised.Zero() {
		return // we already promised an equal or higher ballot
	}
	if !n.leaderTimerExpired(now) {
		if n.pendingPrepare == nil || n.pendingPrepare.Ballot.Less(m.Ballot) {
			c := *m
			n.pendingPrepare = &c
		}
		return
	}
	if n.pendingPrepare != nil && m.Ballot.Less(n.pendingPrepare.Ballot) {
		m = n.pendingPrepare
	}
	n.pendingPrepare = nil
	n.promisePrepare(m, now)
}

func (n *Node) leaderTimerExpired(now time.Time) bool {
	return n.lastLeader.IsZero() || now.Sub(n.lastLeader) >= n.tm.Election
}

func (n *Node) promisePrepare(m *msg.Message, now time.Time) {
	n.promised = m.Ballot
	n.candidate = false
	n.isLeader = false
	n.leader = m.From
	n.lastLeader = now
	n.send(m.From, &msg.Message{
		Kind:       msg.Promise,
		Ballot:     m.Ballot,
		Entries:    n.snapshotEntries(),
		CommitUpto: n.lastExec,
	})
}

func (n *Node) onPromise(m *msg.Message) {
	if !n.candidate || m.Ballot != n.promised {
		return
	}
	if n.promises == nil {
		n.promises = map[string][]msg.Entry{}
	}
	n.promises[m.From] = m.Entries
	n.checkPromises(m.Ballot)
}

// checkPromises turns a quorum of promises into a NEW-VIEW.
func (n *Node) checkPromises(b msg.Ballot) {
	if !n.candidate || len(n.promises) < n.quor {
		return
	}
	n.candidate = false
	n.ballot = b
	n.isLeader = true
	n.leader = n.id
	n.lastLeader = time.Now()

	// Merge: for every (seq, round) keep the value accepted under the highest
	// ballot seen by the promise quorum.
	seqBest := map[int]msg.Entry{}
	caBest := map[int]msg.Entry{}
	commitSeq := map[int]bool{}
	commitCA := map[int]bool{}
	maxSeq := 0
	for _, entries := range n.promises {
		for _, e := range entries {
			dst, seen := seqBest, commitSeq
			if e.Second {
				dst, seen = caBest, commitCA
			}
			if cur, ok := dst[e.Seq]; !ok || cur.Ballot.Less(e.Ballot) {
				dst[e.Seq] = e
			}
			if e.Committed {
				seen[e.Seq] = true
			}
			if !e.Second && e.Seq > maxSeq {
				maxSeq = e.Seq
			}
		}
	}
	// Fill the gaps with no-ops so execution can never stall.
	var noops []int
	for s := 1; s <= maxSeq; s++ {
		if _, ok := seqBest[s]; !ok {
			seqBest[s] = msg.Entry{Seq: s, Phase: msg.Noop}
			noops = append(noops, s)
		}
	}
	n.seqLog = map[int]*msg.Entry{}
	n.caLog = map[int]*msg.Entry{}
	n.caUndec = map[int]time.Time{}
	n.votes = map[msg.Key]map[string]bool{}
	n.sent = map[msg.Key]time.Time{}
	entries := make([]msg.Entry, 0, len(seqBest)+len(caBest))
	for s, e := range seqBest {
		e.Ballot = b
		e.Committed = e.Committed || commitSeq[s]
		c := e
		n.seqLog[s] = &c
		entries = append(entries, c)
	}
	for s, e := range caBest {
		// A second-round entry without its prepare entry can never execute;
		// drop it (no locks or WAL records can exist for it either).
		if p, ok := seqBest[s]; !ok || p.Phase != msg.Prep {
			continue
		}
		e.Ballot = b
		e.Committed = e.Committed || commitCA[s]
		c := e
		n.caLog[s] = &c
		entries = append(entries, c)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Seq != entries[j].Seq {
			return entries[i].Seq < entries[j].Seq
		}
		return !entries[i].Second && entries[j].Second
	})
	n.maxSeq = maxSeq
	n.nextSeq = maxSeq + 1
	n.promises = nil
	n.rebuildPendingRequests()

	n.recordView(n.id, b, entries, noops, n.lastExec)
	n.broadcast(&msg.Message{Kind: msg.NewView, Ballot: b, Entries: entries, CommitUpto: n.lastExec})
	n.vlog("new-view: ballot=(%d,%d) entries=%d noops=%d", b.Round, b.Node, len(entries), len(noops))

	// Re-propose everything that is not yet decided under the new ballot.
	for _, e := range entries {
		if e.Committed {
			continue
		}
		k := msg.Key{Seq: e.Seq, Phase: e.Phase, Second: e.Second}
		n.votes[k] = map[string]bool{n.id: true}
		n.sent[k] = time.Now()
		c := e
		n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: b, Seq: e.Seq, Phase: e.Phase, Second: e.Second, Txn: e.Txn, Entries: []msg.Entry{c}})
		n.checkAcceptQuorum(k)
		if n.storageErr != nil {
			return
		}
	}
	n.advance()
	n.applyRecoveredDecisions()
	if n.storageErr != nil {
		return
	}
	n.recoverInDoubt()
	n.replayPending()
}

func (n *Node) recordView(leader string, b msg.Ballot, entries []msg.Entry, noops []int, commitUpto int) {
	rec := msg.NewViewRecord{
		Node:       n.id,
		Cluster:    n.cl,
		Ballot:     b,
		Leader:     leader,
		Entries:    len(entries),
		Noops:      noops,
		At:         time.Now().UnixNano(),
		Log:        append([]msg.Entry(nil), entries...),
		CommitUpto: commitUpto,
	}
	for _, e := range entries {
		rec.Seqs = append(rec.Seqs, e.Seq)
		rec.Phases = append(rec.Phases, e.Phase.String())
	}
	n.views = append(n.views, rec)
}

func (n *Node) onNewView(m *msg.Message) {
	if m.Ballot.Less(n.promised) {
		return
	}
	n.promised = m.Ballot
	n.ballot = m.Ballot
	n.candidate = false
	n.isLeader = false
	n.leader = m.From
	n.lastLeader = time.Now()

	n.seqLog = map[int]*msg.Entry{}
	n.caLog = map[int]*msg.Entry{}
	n.caUndec = map[int]time.Time{}
	n.maxSeq = 0
	var noops []int
	for i := range m.Entries {
		e := m.Entries[i]
		if e.Phase == msg.Noop {
			noops = append(noops, e.Seq)
		}
		n.storeEntry(&e)
		n.send(m.From, &msg.Message{Kind: msg.Accepted, Ballot: m.Ballot,
			Seq: e.Seq, Phase: e.Phase, Second: e.Second, Txn: e.Txn})
	}
	n.recordView(m.From, m.Ballot, m.Entries, noops, m.CommitUpto)
	n.rebuildPendingRequests()
	n.advance()
	n.applyRecoveredDecisions()
}

func (n *Node) onHeartbeat(m *msg.Message) {
	if m.Ballot.Less(n.promised) {
		return
	}
	n.promised = m.Ballot
	n.ballot = m.Ballot
	n.leader = m.From
	n.candidate = false
	n.isLeader = m.From == n.id
	n.lastLeader = time.Now()
	// The echoed request ID binds this acknowledgement to a fresh read probe.
	// A delayed response cannot authorize a different read.
	n.send(m.From, &msg.Message{Kind: msg.HeartbeatAck, Ballot: m.Ballot, ReqID: m.ReqID})
	n.syncIfBehind(m.CommitUpto)
}

// onHeartbeatAck counts only replies to this read's own quorum probe. Delayed
// heartbeats from before the read cannot establish current leadership.
func (n *Node) onHeartbeatAck(m *msg.Message) {
	if !n.canPropose() || m.Ballot != n.ballot || m.ReqID == 0 {
		return
	}
	peer := false
	for _, p := range n.peers {
		peer = peer || p == m.From
	}
	if !peer {
		return
	}
	for _, r := range n.reads {
		if r.probeID == m.ReqID && r.ballot == m.Ballot {
			r.votes[m.From] = true
		}
	}
	n.tickReads(time.Now())
}

// ------------------------------------------------------------ replication --

func (n *Node) storeEntry(e *msg.Entry) {
	c := *e
	if e.Second {
		n.caLog[e.Seq] = &c
		// A second round does not advance the prepare sequence. Track both
		// accepted decisions and executed prepares with no decision yet.
		if c.Committed {
			delete(n.caUndec, e.Seq)
		} else if _, ok := n.caUndec[e.Seq]; !ok {
			n.caUndec[e.Seq] = time.Now()
		}
		return
	}
	n.seqLog[e.Seq] = &c
	if e.Seq > n.maxSeq {
		n.maxSeq = e.Seq
	}
}

// propose assigns the entry to the current ballot and drives phase 2.
func (n *Node) propose(e msg.Entry) {
	if !n.canPropose() {
		return
	}
	e.Ballot = n.ballot
	n.storeEntry(&e)
	k := msg.Key{Seq: e.Seq, Phase: e.Phase, Second: e.Second}
	n.votes[k] = map[string]bool{n.id: true}
	n.sent[k] = time.Now()
	n.vlog("propose seq=%d phase=%v second=%v txn=%s", e.Seq, e.Phase, e.Second, e.Txn.ID)
	n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: n.ballot, Seq: e.Seq, Phase: e.Phase, Second: e.Second, Txn: e.Txn, Entries: []msg.Entry{e}})
	n.checkAcceptQuorum(k)
}

func (n *Node) onAccept(m *msg.Message) {
	if m.Ballot.Less(n.promised) {
		return
	}
	if n.promised.Less(m.Ballot) {
		n.promised = m.Ballot
	}
	n.ballot = m.Ballot
	n.leader = m.From
	n.lastLeader = time.Now()
	n.candidate = false
	if m.From != n.id {
		n.isLeader = false
	}
	for i := range m.Entries {
		e := m.Entries[i]
		cur := n.lookup(e.Seq, e.Second)
		if cur != nil && cur.Committed {
			continue
		}
		n.storeEntry(&e)
	}
	n.send(m.From, &msg.Message{Kind: msg.Accepted, Ballot: m.Ballot, Seq: m.Seq, Phase: m.Phase, Second: m.Second, Txn: m.Txn})
}

func (n *Node) lookup(seq int, second bool) *msg.Entry {
	if second {
		return n.caLog[seq]
	}
	return n.seqLog[seq]
}

func (n *Node) onAccepted(m *msg.Message) {
	if !n.isLeader || m.Ballot != n.ballot {
		return
	}
	k := msg.Key{Seq: m.Seq, Phase: m.Phase, Second: m.Second}
	v := n.votes[k]
	if v == nil {
		return
	}
	v[m.From] = true
	n.checkAcceptQuorum(k)
}

func (n *Node) checkAcceptQuorum(k msg.Key) {
	if !n.canPropose() || len(n.votes[k]) < n.quor {
		return
	}
	e := n.lookup(k.Seq, k.Second)
	if e == nil || e.Committed || e.Ballot != n.ballot || e.Phase != k.Phase {
		return
	}
	e.Committed = true
	n.vlog("commit seq=%d phase=%v second=%v", k.Seq, k.Phase, k.Second)
	delete(n.votes, k)
	delete(n.sent, k)
	if k.Second {
		delete(n.caUndec, k.Seq)
	}
	c := *e
	n.broadcast(&msg.Message{Kind: msg.Commit, Ballot: n.ballot, Seq: k.Seq, Phase: k.Phase, Second: k.Second, Txn: c.Txn, Entries: []msg.Entry{c}, CommitUpto: n.lastExec})
	n.commitEntry(&c)
}

// Only the elected owner of the ballot can create or finish proposals.
func (n *Node) canPropose() bool {
	return n.storageErr == nil && n.isLeader && n.ballot.Node == n.idx && n.ballot == n.promised
}

// A recovered C/A can follow a P that this replica executed before the view
// change. It therefore cannot rely on advance executing that P again.
func (n *Node) applyRecoveredDecisions() {
	seqs := make([]int, 0, len(n.caLog))
	for seq, e := range n.caLog {
		if e.Committed && seq <= n.lastExec && !n.caDone[seq] {
			seqs = append(seqs, seq)
		}
	}
	sort.Ints(seqs)
	for _, seq := range seqs {
		n.commitEntry(n.caLog[seq])
	}
}

// Reconstruct in-flight transactions and locks from the elected log. A retry
// of an inherited request must not be assigned another sequence number.
func (n *Node) rebuildPendingRequests() {
	n.live = map[string]bool{}
	n.locks = map[int]string{}
	for id, deltas := range n.wal {
		for item := range deltas {
			n.lock(item, id)
		}
	}
	for seq := 1; seq <= n.maxSeq; seq++ {
		e := n.seqLog[seq]
		if e == nil || e.Phase == msg.Noop {
			continue
		}
		if n.executedTxn[e.Txn.ID] && (e.Phase != msg.Prep || n.caDone[seq]) {
			continue
		}
		if !n.executedTxn[e.Txn.ID] {
			// A local skip/insufficient-funds response is not a chosen log
			// execution and cannot suppress the value this view selected.
			delete(n.done, e.Txn.ID)
		}
		if seq <= n.lastExec && e.Phase != msg.Prep {
			continue
		}
		if n.cfg.ClusterOf(e.Txn.Sender) == n.cl {
			n.live[e.Txn.ID] = true
		}
		if e.Phase == msg.Intra || e.Phase == msg.Prep {
			n.lock(e.Txn.Sender, e.Txn.ID)
			n.lock(e.Txn.Receiver, e.Txn.ID)
		}
		ca := n.caLog[seq]
		if e.Phase == msg.Prep && seq <= n.lastExec {
			n.trackMissingDecision(seq)
		}
		if e.Phase == msg.Prep && n.cfg.ClusterOf(e.Txn.Sender) == n.cl {
			c := n.coords[e.Txn.ID]
			if c == nil {
				c = &coordState{txn: e.Txn, seq: seq, part: n.cfg.ClusterOf(e.Txn.Receiver), deadline: time.Now()}
				n.coords[e.Txn.ID] = c
			}
			c.seq, c.proposed = seq, ca != nil
			c.ownDone = seq <= n.lastExec
			c.ownOK = n.prep[e.Txn.ID]
		}
		if n.cfg.ClusterOf(e.Txn.Receiver) == n.cl &&
			(e.Phase == msg.Prep || e.AbortVote) {
			p := n.parts[e.Txn.ID]
			if p == nil {
				p = &partState{txn: e.Txn, seq: seq}
				n.parts[e.Txn.ID] = p
			}
			p.seq, p.proposed = seq, ca != nil
			p.voteAbort = e.AbortVote
			p.prepared = e.Phase == msg.Prep && seq <= n.lastExec
		}
	}
	for id, c := range n.coords {
		e := n.seqLog[c.seq]
		if e == nil || e.Phase != msg.Prep || e.Txn.ID != id {
			delete(n.coords, id)
		}
	}
	for id, p := range n.parts {
		e := n.seqLog[p.seq]
		if e == nil || e.Txn.ID != id {
			delete(n.parts, id)
		}
	}
}

func (n *Node) onCommit(m *msg.Message) {
	if m.Ballot.Less(n.promised) {
		return
	}
	if n.promised.Less(m.Ballot) {
		n.promised = m.Ballot
		n.ballot = m.Ballot
	}
	n.leader = m.From
	n.isLeader = m.From == n.id && m.Ballot.Node == n.idx
	n.candidate = false
	n.lastLeader = time.Now()
	for i := range m.Entries {
		e := m.Entries[i]
		e.Committed = true
		n.storeEntry(&e)
		n.commitEntry(&e)
		if n.storageErr != nil {
			return
		}
	}
	n.syncIfBehind(m.CommitUpto)
}

// commitEntry runs the execution rules for a newly decided entry.
func (n *Node) commitEntry(e *msg.Entry) {
	if n.storageErr != nil {
		return
	}
	if e.Second {
		if e.Seq <= n.lastExec && !n.caDone[e.Seq] {
			if err := n.execCA(e); err != nil {
				n.storageFault(fmt.Errorf("finalize seq=%d phase=%s txn=%s: %w", e.Seq, e.Phase, e.Txn.ID, err))
				return
			}
			n.caDone[e.Seq] = true
		}
		return
	}
	n.advance()
}

// advance executes every sequenced entry that is decided and whose
// predecessors have all executed, plus any second-round entry that was waiting
// for its prepare entry.
func (n *Node) advance() {
	for n.storageErr == nil {
		e, ok := n.seqLog[n.lastExec+1]
		if !ok || !e.Committed {
			return
		}
		if err := n.execSeq(e); err != nil {
			n.storageFault(fmt.Errorf("execute seq=%d phase=%s txn=%s: %w", e.Seq, e.Phase, e.Txn.ID, err))
			return
		}
		n.lastExec++
		if ca, ok := n.caLog[n.lastExec]; ok && ca.Committed && !n.caDone[n.lastExec] {
			n.commitEntry(ca)
		}
	}
}

func (n *Node) retransmit(now time.Time) {
	for k, t := range n.sent {
		if now.Sub(t) < n.tm.Retransmit {
			continue
		}
		e := n.lookup(k.Seq, k.Second)
		if e == nil || e.Committed {
			delete(n.sent, k)
			continue
		}
		n.sent[k] = now
		c := *e
		n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: n.ballot, Seq: k.Seq, Phase: k.Phase, Second: k.Second, Txn: c.Txn, Entries: []msg.Entry{c}})
	}
}

// --------------------------------------------------------------- catch-up --

// requestSync asks the leader (or, if none is known, the whole cluster) for
// the entries this node is missing.  It is the recovery path for R(ni).
func (n *Node) requestSync() {
	n.lastSync = time.Now()
	m := &msg.Message{Kind: msg.Sync, Seq: n.lastExec, Ballot: n.promised}
	if n.leader != "" && n.leader != n.id {
		n.send(n.leader, m)
		return
	}
	n.broadcast(m)
}

// syncIfBehind reacts to a commit point the leader advertised in a HEARTBEAT
// or a COMMIT.
//
// The comparison is against lastExec, the entries this replica has actually
// executed, and not against maxSeq, the entries it has merely heard of.  A
// follower that accepted an entry and then lost its COMMIT has the entry in
// its log, so its maxSeq already equals the leader's commit point: measured
// that way it looks up to date while it is in fact holding an undecided entry,
// executing nothing and keeping every lock the entry would have released.
// Measured by what it executed it is one entry behind, which is the truth.
//
// A leader never advertises a commit point it reached after the COMMIT that
// carried the log there -- it broadcasts the COMMIT before executing, and the
// transport keeps the order of one directed pair -- so a replica that is
// missing nothing never asks.  While it is behind it asks at most once per
// heartbeat period, so a lost COMMIT costs one SYNC, not a stream of them.
func (n *Node) syncIfBehind(commitUpto int) {
	if commitUpto <= n.lastExec || n.isLeader {
		return
	}
	if time.Since(n.lastSync) < n.tm.Heartbeat {
		return
	}
	n.requestSync()
}

// trackMissingDecision also covers loss of the entire C/A round: there need
// not be an accepted decision in caLog to leave an executed P unresolved.
func (n *Node) trackMissingDecision(seq int) {
	if n.caDone[seq] {
		return
	}
	if ca := n.caLog[seq]; ca != nil && ca.Committed {
		return
	}
	if _, tracked := n.caUndec[seq]; !tracked {
		n.caUndec[seq] = time.Now()
	}
}

// syncMissingDecisions repairs a missing second round without advancing the
// first-round commit point. After an unresolved P or accepted C/A has stalled
// for Retransmit, ask the leader for committed entries, at most once per
// heartbeat period. A response without a decision leaves the request pending;
// it never authorizes a local abort or releases the WAL/lock.
func (n *Node) syncMissingDecisions(now time.Time) {
	if n.leader == "" || n.leader == n.id {
		return
	}
	for seq, since := range n.caUndec {
		if seq > n.lastExec || now.Sub(since) < n.tm.Retransmit {
			continue
		}
		if now.Sub(n.lastSync) < n.tm.Heartbeat {
			return
		}
		n.requestSync()
		return
	}
}

func (n *Node) onSync(m *msg.Message) {
	if !n.isLeader {
		return
	}
	entries := n.snapshotEntries()
	out := entries[:0]
	for _, e := range entries {
		if e.Committed {
			out = append(out, e)
		}
	}
	n.send(m.From, &msg.Message{
		Kind:       msg.SyncRep,
		Ballot:     n.ballot,
		Entries:    out,
		CommitUpto: n.lastExec,
	})
}

func (n *Node) onSyncRep(m *msg.Message) {
	if m.Ballot.Less(n.promised) {
		return
	}
	n.promised = m.Ballot
	n.ballot = m.Ballot
	n.leader = m.From
	n.lastLeader = time.Now()
	n.isLeader = false
	n.candidate = false
	for i := range m.Entries {
		e := m.Entries[i]
		if cur := n.lookup(e.Seq, e.Second); cur != nil && cur.Committed {
			continue
		}
		e.Committed = true
		n.storeEntry(&e)
	}
	n.advance()
	n.applyRecoveredDecisions()
	n.vlog("sync complete: lastExec=%d maxSeq=%d", n.lastExec, n.maxSeq)
}
