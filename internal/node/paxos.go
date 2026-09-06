package node

import (
	"sort"
	"time"

	"shardbank/internal/msg"
)

// ------------------------------------------------------------- leadership --

// startElection begins phase 1 of Multi-Paxos with a fresh ballot.
func (n *Node) startElection() {
	r := n.promised.Round
	if n.ballot.Round > r {
		r = n.ballot.Round
	}
	b := msg.Ballot{Round: r + 1, Node: n.idx}
	n.promised = b
	n.candidate = true
	n.isLeader = false
	n.leader = ""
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
	if !n.promised.Less(m.Ballot) && !n.promised.Zero() {
		return // we already promised an equal or higher ballot
	}
	n.promised = m.Ballot
	n.candidate = false
	n.isLeader = false
	n.leader = m.From
	n.lastLeader = time.Now()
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
	n.noteAck(m.From)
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

	n.recordView(n.id, b, entries, noops)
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
		n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: b, Seq: e.Seq, Phase: e.Phase, Second: e.Second, Entries: []msg.Entry{c}})
		n.checkAcceptQuorum(k)
	}
	n.advance()
	n.recoverInDoubt()
	n.replayPending()
}

func (n *Node) recordView(leader string, b msg.Ballot, entries []msg.Entry, noops []int) {
	rec := msg.NewViewRecord{
		Node:    n.id,
		Cluster: n.cl,
		Ballot:  b,
		Leader:  leader,
		Entries: len(entries),
		Noops:   noops,
		At:      time.Now().UnixNano(),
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
	}
	n.recordView(m.From, m.Ballot, m.Entries, noops)
	n.advance()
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
	// Answering says "I have promised nothing above your ballot", which is the
	// half of the leader's lease it cannot see for itself.
	n.send(m.From, &msg.Message{Kind: msg.HeartbeatAck, Ballot: m.Ballot})
	n.syncIfBehind(m.CommitUpto)
}

// onHeartbeatAck refreshes the lease entry for one peer.
func (n *Node) onHeartbeatAck(m *msg.Message) {
	if !n.isLeader || m.Ballot != n.ballot {
		return
	}
	n.noteAck(m.From)
}

// noteAck records that a peer has just recognised our ballot.
func (n *Node) noteAck(from string) {
	if from == "" || from == n.id {
		return
	}
	if n.acks == nil {
		n.acks = map[string]time.Time{}
	}
	n.acks[from] = time.Now()
}

// leaseOK reports whether a majority of this cluster has recognised our ballot
// within the last heartbeat period, counting ourselves.  Any message a follower
// only sends while it has promised nothing higher counts: a PROMISE, an
// ACCEPTED for the current ballot, or a HEARTBEAT-ACK.  Under load the pipeline
// keeps the entries fresh on its own and the check is free; when a cluster is
// idle it is the heartbeat that refreshes them.
func (n *Node) leaseOK(now time.Time) bool {
	if !n.isLeader {
		return false
	}
	live := 1 // ourselves
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		if at, ok := n.acks[p]; ok && now.Sub(at) <= n.tm.Heartbeat {
			live++
		}
	}
	return live >= n.quor
}

// probeLease sends an out-of-turn heartbeat round so that a leader which has
// not heard from a majority recently can confirm its leadership now instead of
// waiting for the next scheduled beat.
func (n *Node) probeLease(now time.Time) {
	n.lastBeat = now
	n.broadcast(&msg.Message{Kind: msg.Heartbeat, Ballot: n.ballot, CommitUpto: n.lastExec})
}

// ------------------------------------------------------------ replication --

func (n *Node) storeEntry(e *msg.Entry) {
	c := *e
	if e.Second {
		n.caLog[e.Seq] = &c
		// A second-round entry reuses the sequence number of its prepare
		// entry, so it moves no commit point: the only way to notice that its
		// COMMIT went missing is to remember since when we have been holding
		// it undecided.  See syncMissingDecisions.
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
	e.Ballot = n.ballot
	n.storeEntry(&e)
	k := msg.Key{Seq: e.Seq, Phase: e.Phase, Second: e.Second}
	n.votes[k] = map[string]bool{n.id: true}
	n.sent[k] = time.Now()
	n.vlog("propose seq=%d phase=%v second=%v txn=%s", e.Seq, e.Phase, e.Second, e.Txn.ID)
	n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: n.ballot, Seq: e.Seq, Phase: e.Phase, Second: e.Second, Entries: []msg.Entry{e}})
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
	n.send(m.From, &msg.Message{Kind: msg.Accepted, Ballot: m.Ballot, Seq: m.Seq, Phase: m.Phase, Second: m.Second})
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
	n.noteAck(m.From)
	k := msg.Key{Seq: m.Seq, Phase: m.Phase, Second: m.Second}
	v := n.votes[k]
	if v == nil {
		return
	}
	v[m.From] = true
	n.checkAcceptQuorum(k)
}

func (n *Node) checkAcceptQuorum(k msg.Key) {
	if len(n.votes[k]) < n.quor {
		return
	}
	e := n.lookup(k.Seq, k.Second)
	if e == nil || e.Committed {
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
	n.broadcast(&msg.Message{Kind: msg.Commit, Ballot: n.ballot, Seq: k.Seq, Phase: k.Phase, Second: k.Second, Entries: []msg.Entry{c}, CommitUpto: n.lastExec})
	n.commitEntry(&c)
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
	n.lastLeader = time.Now()
	for i := range m.Entries {
		e := m.Entries[i]
		e.Committed = true
		n.storeEntry(&e)
		n.commitEntry(&e)
	}
	n.syncIfBehind(m.CommitUpto)
}

// commitEntry runs the execution rules for a newly decided entry.
func (n *Node) commitEntry(e *msg.Entry) {
	if e.Second {
		if e.Seq <= n.lastExec && !n.caDone[e.Seq] {
			n.caDone[e.Seq] = true
			n.execCA(e)
		}
		return
	}
	n.advance()
}

// advance executes every sequenced entry that is decided and whose
// predecessors have all executed, plus any second-round entry that was waiting
// for its prepare entry.
func (n *Node) advance() {
	for {
		e, ok := n.seqLog[n.lastExec+1]
		if !ok || !e.Committed {
			return
		}
		n.lastExec++
		n.execSeq(e)
		if ca, ok := n.caLog[n.lastExec]; ok && ca.Committed && !n.caDone[n.lastExec] {
			n.caDone[n.lastExec] = true
			n.execCA(ca)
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
		n.broadcast(&msg.Message{Kind: msg.Accept, Ballot: n.ballot, Seq: k.Seq, Phase: k.Phase, Second: k.Second, Entries: []msg.Entry{c}})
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

// syncMissingDecisions is the same repair for the second round of a
// cross-shard transaction.  A C/A entry shares the sequence number of its
// prepare entry, so it never moves the commit point and syncIfBehind cannot
// see it: a follower that loses its COMMIT would credit or debit nothing back
// and hold the record's lock for the rest of the set.
//
// The leader retransmits an ACCEPT it has not committed every Retransmit
// period; a follower that has held an accepted decision entry for that long
// without being told the outcome asks for it, at the same one-per-heartbeat
// rate.  In a healthy pipeline a decision entry is undecided for microseconds,
// so nothing is sent.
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
	for seq, ca := range n.caLog {
		if ca.Committed && seq <= n.lastExec && !n.caDone[seq] {
			n.caDone[seq] = true
			n.execCA(ca)
		}
	}
	n.vlog("sync complete: lastExec=%d maxSeq=%d", n.lastExec, n.maxSeq)
}
