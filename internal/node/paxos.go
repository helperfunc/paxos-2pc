package node

import (
	"sort"
	"time"

	"paxosbank/internal/msg"
)

// promiseGrace is how long a candidate waits for extra promises after the
// f+1-th one arrives. Collecting more of the AcceptLogs before building the
// new-view means fewer sequence numbers are filled with no-ops, so fewer
// already-accepted requests have to be re-proposed under a new sequence
// number. It is a recovery optimisation, not a safety requirement.
const promiseGrace = 60 * time.Millisecond

// Deliver is the single entry point for inbound protocol messages. It is
// called from transport goroutines.
func (n *Node) Deliver(e msg.Envelope) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.live {
		return // disconnected: drop every inbound message
	}
	now := time.Now()
	n.vlog("recv %s  [%s]", e, n.describe())
	switch e.Kind {
	case msg.KRequest:
		n.onRequest(e, now)
	case msg.KPrepare:
		n.onPrepare(e, now)
	case msg.KAck:
		n.onAck(e, now)
	case msg.KNewView:
		n.onNewView(e, now)
	case msg.KAccept:
		n.onAccept(e, now)
	case msg.KAccepted:
		n.onAccepted(e)
	case msg.KNack:
		n.onNack(e)
	case msg.KCommit:
		n.onCommit(e, now)
	case msg.KSync:
		n.onSync(e)
	case msg.KSyncResp:
		n.onSyncResp(e, now)
	case msg.KCheckpoint:
		n.onCheckpoint(e, now)
	case msg.KStateReq:
		n.onStateReq(e)
	case msg.KStateResp:
		n.onStateResp(e, now)
	}
}

// ------------------------------------------------------------- client requests

func (n *Node) onRequest(e msg.Envelope, now time.Time) {
	req := e.Req
	if req.NoOp || req.Client == "" {
		return
	}
	// Exactly-once semantics: a request whose timestamp is not newer than the
	// last reply we sent this client is answered from the reply table and is
	// never executed again. The answer is the reply of that very request, so a
	// client asking about a request it gave up on learns its real outcome.
	if rep, send, decided := n.answer(req); decided {
		if send {
			n.send(msg.ClientID, rep)
		}
		return
	}
	if req.Txn.Op == msg.OpBalance {
		n.answerBalance(req)
		return
	}
	n.noteRequest(req, now)
	switch {
	case n.isLeader:
		if n.seqOf(req.Key()) == 0 {
			n.propose(req)
		}
	case n.leader != "" && n.leader != n.id:
		// Not the leader: relay to the leader and let our own election timer
		// run, so that a dead leader is eventually replaced.
		n.send(n.leader, msg.Envelope{Kind: msg.KRequest, Req: req})
		if e.From == msg.ClientID {
			// The client addressed us directly, so its hint is stale. Redirect
			// it with our current view so its next request goes straight to
			// the leader instead of taking this extra hop. A relay from a peer
			// is not redirected: the client never addressed us.
			n.send(msg.ClientID, msg.Envelope{
				Kind: msg.KNack, High: n.view, Client: req.Client,
			})
		}
	}
}

// noteRequest records a request the replica is waiting to execute. Arrivals
// and retransmissions do not restart the request already being timed.
func (n *Node) noteRequest(req msg.Request, now time.Time) {
	if req.NoOp || req.Client == "" {
		return
	}
	if last, ok := n.lastRep[req.Client]; ok && req.TS <= last.TS {
		return
	}
	if _, ok := n.pending[req.Key()]; !ok {
		n.arrivalCnt++
		n.pending[req.Key()] = &pendingReq{req: req, arrival: n.arrivalCnt}
	}
	n.updateTimer(now)
}

func (n *Node) pendingSorted() []msg.Request {
	ps := make([]*pendingReq, 0, len(n.pending))
	for _, p := range n.pending {
		ps = append(ps, p)
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i].arrival < ps[j].arrival })
	out := make([]msg.Request, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.req)
	}
	return out
}

// relayPending re-sends everything we are still waiting on to the current
// leader. It runs on every catch-up tick, so a request whose relay was lost -
// or that was outstanding across a view change - always reaches the new leader.
func (n *Node) relayPending() {
	if n.isLeader || n.leader == "" || n.leader == n.id || len(n.pending) == 0 {
		return
	}
	for _, r := range n.pendingSorted() {
		n.send(n.leader, msg.Envelope{Kind: msg.KRequest, Req: r})
	}
}

func (n *Node) proposePending() {
	for _, r := range n.pendingSorted() {
		if last, ok := n.lastRep[r.Client]; ok && r.TS <= last.TS {
			delete(n.pending, r.Key())
			continue
		}
		if n.seqOf(r.Key()) > 0 {
			continue
		}
		n.propose(r)
	}
	// Pruning a superseded request may have completed the timer's owner.
	n.updateTimer(time.Now())
}

// propose assigns the next sequence number to req and broadcasts ACCEPT. The
// leader does this without waiting for earlier instances, i.e. out of order.
func (n *Node) propose(req msg.Request) {
	seq := n.nextSeq
	n.nextSeq++
	if seq > n.maxSeq {
		n.maxSeq = seq
	}
	inst := &Instance{
		Seq: seq, AcceptB: n.view, Req: req, Accepted: true,
		votes: map[string]bool{n.id: true},
	}
	n.log[seq] = inst
	n.vlog("propose seq=%d %s", seq, req)
	n.broadcast(msg.Envelope{Kind: msg.KAccept, Ballot: n.view, Seq: seq, Req: req})
	n.checkCommit(inst)
}

// ------------------------------------------------------------ leader election

// defending reports whether the replica is still willing to protect the
// current leader, i.e. it has work outstanding and its election timer has not
// expired yet. An idle replica never defends, which is what keeps a fresh
// election from deadlocking when nobody's timer is running.
func (n *Node) defending() bool { return len(n.pending) > 0 && !n.stalled }

func (n *Node) onTimerExpired(now time.Time) {
	n.stalled = true
	promised := n.flushPrepares()
	n.attempts++
	n.deadline = now.Add(n.electionTimeout())
	if promised || n.isLeader || len(n.pending) == 0 {
		return
	}
	if now.Sub(n.lastPrepare) < n.cfg.PrepareQuiet {
		return // someone else is already trying; give them a chance
	}
	n.startElection(now)
}

func (n *Node) startElection(now time.Time) {
	round := n.promised.Round
	if n.view.Round > round {
		round = n.view.Round
	}
	for _, inst := range n.log {
		if inst.AcceptB.Round > round {
			round = inst.AcceptB.Round
		}
	}
	b := msg.Ballot{Round: round + 1, Node: n.idx}
	n.promised = b
	n.electing = true
	n.electB = b
	n.electStart = now
	n.electDeadline = time.Time{}
	n.isLeader = false
	if n.leader == n.id {
		n.leader = ""
	}
	n.acks = map[string]ackInfo{n.id: {entries: n.acceptLog(), chk: n.chkSeq}}
	n.vlog("PREPARE %s", b)
	n.broadcast(msg.Envelope{Kind: msg.KPrepare, Ballot: b})
}

func (n *Node) onPrepare(e msg.Envelope, now time.Time) {
	n.lastPrepare = now
	if e.Ballot.Cmp(n.promised) <= 0 {
		n.send(e.From, msg.Envelope{Kind: msg.KNack, Ballot: e.Ballot, High: n.promised})
		return
	}
	if n.defending() {
		// Timer still running: log the prepare and answer the highest one once
		// the timer expires.
		n.bufPrepare = append(n.bufPrepare, e)
		return
	}
	n.promiseTo(e.Ballot, e.From)
}

// flushPrepares answers the highest buffered prepare, if any is still useful.
func (n *Node) flushPrepares() bool {
	if len(n.bufPrepare) == 0 {
		return false
	}
	var best *msg.Envelope
	for i := range n.bufPrepare {
		e := n.bufPrepare[i]
		if e.Ballot.Cmp(n.promised) <= 0 {
			continue
		}
		if best == nil || e.Ballot.Cmp(best.Ballot) > 0 {
			best = &n.bufPrepare[i]
		}
	}
	if best == nil {
		n.bufPrepare = nil
		return false
	}
	b, to := best.Ballot, best.From
	n.bufPrepare = nil
	n.promiseTo(b, to)
	return true
}

func (n *Node) promiseTo(b msg.Ballot, to string) {
	n.promised = b
	n.electing = false
	n.electDeadline = time.Time{}
	n.isLeader = false
	if n.leader == n.id {
		n.leader = ""
	}
	n.vlog("ACK %s -> %s", b, to)
	n.send(to, msg.Envelope{
		Kind: msg.KAck, Ballot: b, Entries: n.acceptLog(), ChkSeq: n.chkSeq,
	})
}

func (n *Node) onAck(e msg.Envelope, now time.Time) {
	if !n.electing || e.Ballot.Cmp(n.electB) != 0 {
		return
	}
	n.acks[e.From] = ackInfo{entries: e.Entries, chk: e.ChkSeq}
	if len(n.acks) < n.quorum {
		return
	}
	if len(n.acks) == len(n.all) {
		n.becomeLeader()
		return
	}
	if n.electDeadline.IsZero() {
		n.electDeadline = now.Add(promiseGrace)
	}
}

// becomeLeader turns the promise quorum into a new-view message: for every
// sequence number from 1 to the highest one seen in the quorum it picks the
// value accepted under the highest ballot, and inserts a no-op where nobody in
// the quorum has a value.
func (n *Node) becomeLeader() {
	n.electing = false
	n.electDeadline = time.Time{}
	n.isLeader = true
	n.view = n.electB
	if n.electB.Cmp(n.promised) > 0 {
		n.promised = n.electB
	}
	n.leader = n.id
	n.attempts = 0
	n.stalled = false

	// The new view starts above the highest checkpoint in the promise quorum:
	// everything at or below it is already reflected in the state, and no node
	// still keeps accept entries for it (spec bonus 1).
	chkHigh, chkFrom := n.chkSeq, ""
	for id, a := range n.acks {
		if a.chk > chkHigh {
			chkHigh, chkFrom = a.chk, id
		}
	}
	best := make(map[int]msg.LogEntry)
	maxS := n.lastExec
	if chkHigh > maxS {
		maxS = chkHigh
	}
	for _, a := range n.acks {
		for _, en := range a.entries {
			if en.Seq <= chkHigh {
				continue
			}
			if cur, ok := best[en.Seq]; !ok || en.Ballot.Cmp(cur.Ballot) > 0 {
				best[en.Seq] = en
			}
			if en.Seq > maxS {
				maxS = en.Seq
			}
		}
	}
	entries := make([]msg.LogEntry, 0, maxS-chkHigh)
	for s := chkHigh + 1; s <= maxS; s++ {
		req := msg.Request{NoOp: true}
		if en, ok := best[s]; ok {
			req = en.Req
		}
		entries = append(entries, msg.LogEntry{Ballot: n.view, Seq: s, Req: req})
	}
	n.views = append(n.views, msg.ViewRecord{
		Set: n.curSet, Ballot: n.view, Entries: entries, Origin: "sent", ChkSeq: chkHigh,
	})
	n.vlog("NEW-VIEW %s with %d entries above checkpoint %d", n.view, len(entries), chkHigh)
	n.broadcast(msg.Envelope{
		Kind: msg.KNewView, Ballot: n.view, Entries: entries, ChkSeq: chkHigh,
	})

	now := time.Now()
	for _, en := range entries {
		if inst := n.adopt(n.view, en.Seq, en.Req); inst != nil {
			inst.votes = map[string]bool{n.id: true}
		}
		n.noteRequest(en.Req, now)
	}
	n.nextSeq = maxS + 1
	if chkHigh > n.lastExec {
		// We are behind the checkpoint the quorum agreed on and cannot
		// execute up to it from our own log; fetch the state.
		n.requestState(chkHigh, chkFrom, now)
	}
	n.tryExecute()
	n.proposePending()
	n.lastRetx = time.Time{}
}

func (n *Node) onNewView(e msg.Envelope, now time.Time) {
	if e.Ballot.Cmp(n.promised) < 0 {
		return
	}
	n.promised = e.Ballot
	n.view = e.Ballot
	n.leader = e.Ballot.LeaderID()
	n.isLeader = false
	n.electing = false
	n.electDeadline = time.Time{}
	n.attempts = 0
	n.stalled = false
	n.views = append(n.views, msg.ViewRecord{
		Set: n.curSet, Ballot: e.Ballot, Entries: e.Entries, Origin: "received",
		ChkSeq: e.ChkSeq,
	})
	if e.ChkSeq > n.lastExec {
		// The new view starts above a checkpoint we do not have: the spec's
		// "it may be missing some request message or a checkpoint" case. Fetch
		// the state from the new leader.
		n.requestState(e.ChkSeq, e.From, now)
	}
	// Send an accepted message for every entry, even entries we had already
	// accepted in an earlier view.
	for _, en := range e.Entries {
		if en.Seq <= n.chkSeq {
			continue // our own checkpoint already covers it
		}
		n.adopt(e.Ballot, en.Seq, en.Req)
		n.noteRequest(en.Req, now)
		n.send(e.From, msg.Envelope{Kind: msg.KAccepted, Ballot: e.Ballot, Seq: en.Seq, Req: en.Req})
	}
	n.tryExecute()
	n.relayPending()
	n.updateTimer(now)
}

// ----------------------------------------------------------- normal operation

func (n *Node) onAccept(e msg.Envelope, now time.Time) {
	if e.Ballot.Cmp(n.promised) < 0 {
		// Stale leader: tell it about the higher ballot so it steps down.
		n.send(e.From, msg.Envelope{Kind: msg.KNack, Ballot: e.Ballot, High: n.promised})
		return
	}
	n.adoptView(e.Ballot)
	if e.Seq <= n.chkSeq {
		return // a checkpoint already covers this sequence number
	}
	n.adopt(e.Ballot, e.Seq, e.Req)
	n.noteRequest(e.Req, now)
	n.send(e.From, msg.Envelope{Kind: msg.KAccepted, Ballot: e.Ballot, Seq: e.Seq, Req: e.Req})
	n.maybeSync(now)
}

func (n *Node) onAccepted(e msg.Envelope) {
	if !n.isLeader || e.Ballot.Cmp(n.view) != 0 {
		return
	}
	inst := n.log[e.Seq]
	if inst == nil {
		return
	}
	if inst.votes == nil {
		inst.votes = make(map[string]bool)
	}
	inst.votes[n.id] = true
	inst.votes[e.From] = true
	n.checkCommit(inst)
}

func (n *Node) checkCommit(inst *Instance) {
	if inst.Committed || len(inst.votes) < n.quorum {
		return
	}
	inst.Committed = true
	n.vlog("COMMIT seq=%d %s", inst.Seq, inst.Req)
	n.broadcast(msg.Envelope{Kind: msg.KCommit, Ballot: n.view, Seq: inst.Seq, Req: inst.Req})
	n.tryExecute()
}

func (n *Node) onCommit(e msg.Envelope, now time.Time) {
	if e.Ballot.Cmp(n.promised) < 0 {
		return
	}
	n.adoptView(e.Ballot)
	n.commitValue(e.Ballot, e.Seq, e.Req)
	n.noteRequest(e.Req, now)
	n.tryExecute()
	n.maybeSync(now)
}

func (n *Node) onNack(e msg.Envelope) {
	if e.High.Cmp(n.promised) <= 0 {
		return
	}
	n.promised = e.High
	n.isLeader = false
	n.electing = false
	n.electDeadline = time.Time{}
	if n.leader == n.id {
		n.leader = ""
	}
}

// adoptView follows a leader whose ballot is at least as high as ours. It
// never promotes this replica to leader: only becomeLeader does that, so a
// reconnected ex-leader stays a backup.
func (n *Node) adoptView(b msg.Ballot) {
	if b.Cmp(n.promised) > 0 {
		n.promised = b
	}
	if b.Cmp(n.view) < 0 {
		return
	}
	if b.Cmp(n.view) > 0 {
		n.view = b
		n.electing = false
		n.electDeadline = time.Time{}
		n.attempts = 0
		n.stalled = false
	}
	if b.LeaderID() != n.id {
		changed := n.leader != b.LeaderID()
		n.leader = b.LeaderID()
		n.isLeader = false
		if changed {
			// We have just learned who leads this view. Hand it everything we
			// are still waiting on straight away instead of on the next
			// catch-up tick, so a request we picked up before we were
			// disconnected reaches the new leader while it can still be
			// proposed.
			n.relayPending()
		}
	} else if !n.isLeader {
		n.leader = "" // we are not really the leader of this ballot any more
	}
}

// adopt records an accepted value at seq. A committed value is never
// overwritten.
func (n *Node) adopt(b msg.Ballot, seq int, req msg.Request) *Instance {
	if seq <= n.chkSeq {
		return nil // discarded by a checkpoint; never resurrect it
	}
	inst := n.log[seq]
	if inst == nil {
		inst = &Instance{Seq: seq, votes: make(map[string]bool)}
		n.log[seq] = inst
	}
	if seq > n.maxSeq {
		n.maxSeq = seq
	}
	if inst.Committed {
		return inst
	}
	if !inst.Accepted || b.Cmp(inst.AcceptB) >= 0 {
		if inst.Accepted && b.Cmp(inst.AcceptB) > 0 {
			inst.votes = make(map[string]bool)
		}
		inst.AcceptB = b
		inst.Req = req
		inst.Accepted = true
	}
	return inst
}

func (n *Node) commitValue(b msg.Ballot, seq int, req msg.Request) {
	if seq <= n.chkSeq {
		return // discarded by a checkpoint; it is already in the state
	}
	inst := n.log[seq]
	if inst == nil {
		inst = &Instance{Seq: seq, votes: make(map[string]bool)}
		n.log[seq] = inst
	}
	if seq > n.maxSeq {
		n.maxSeq = seq
	}
	if inst.Committed {
		return
	}
	inst.AcceptB = b
	inst.Req = req
	inst.Accepted = true
	inst.Committed = true
}

// tryExecute applies committed instances in sequence order; an instance is
// only executed once every lower sequence number has been executed.
func (n *Node) tryExecute() {
	for {
		inst := n.log[n.lastExec+1]
		if inst == nil || !inst.Committed {
			break
		}
		if !inst.Executed {
			n.execute(inst)
		}
		n.lastExec++
	}
	n.maybeCheckpoint()
	n.updateTimer(time.Now())
}

func (n *Node) execute(inst *Instance) {
	inst.Executed = true
	r := inst.Req
	if r.NoOp {
		inst.Result = msg.ResultNoOp
		return
	}
	// The client's acknowledged floor moves here, at a point of the log every
	// replica agrees on, and never when a request merely arrives.
	n.noteAck(r.Client, r.Ack)
	if last, ok := n.lastRep[r.Client]; ok && r.TS <= last.TS {
		// Already decided for this client: do not apply the transfer a
		// second time.
		delete(n.pending, r.Key())
		if prev, ok := n.replyFor(r.Client, r.TS); ok {
			// The same request committed at two sequence numbers; the reply
			// table already holds the outcome of the first one.
			inst.Result = prev.Result
			return
		}
		if r.TS < n.floor[r.Client] {
			// A copy of a request whose outcome the client has already
			// acknowledged.
			inst.Result = msg.ResultDuplicate
			return
		}
		// The client gave up on this request and moved on, and the newer
		// request committed first, so this one can never take effect. Tell
		// the client, so that no request ends without an outcome. The reply
		// table is left alone: it must keep the newest reply, and answer
		// derives superseded for this timestamp if the client asks again.
		inst.Result = msg.ResultSuperseded
		n.vlog("execute seq=%d %s -> %s", inst.Seq, r, msg.ResultSuperseded)
		if n.isLeader {
			n.send(msg.ClientID, msg.Envelope{
				Kind: msg.KReply, From: n.id, Ballot: n.view,
				TS: r.TS, Client: r.Client, Result: msg.ResultSuperseded,
			})
		}
		return
	}
	res := msg.ResultFailed
	if r.Txn.Op != msg.OpTransfer {
		res = n.applySmallBank(r.Txn)
	} else if n.balances[r.Txn.From] >= r.Txn.Amt {
		n.balances[r.Txn.From] -= r.Txn.Amt
		n.balances[r.Txn.To] += r.Txn.Amt
		res = msg.ResultSuccess
	}
	inst.Result = res
	rep := msg.Envelope{
		Kind: msg.KReply, From: n.id, Ballot: n.view,
		TS: r.TS, Client: r.Client, Result: res,
	}
	n.recordReply(rep)
	delete(n.pending, r.Key())
	n.vlog("execute seq=%d %s -> %s", inst.Seq, r, res)
	if n.isLeader {
		n.send(msg.ClientID, rep)
	}
}

// retransmit re-sends ACCEPT for instances that are not committed yet and
// COMMIT for instances that are committed but not executed everywhere. This is
// what lets an instance accepted by a minority complete once enough replicas
// reconnect.
func (n *Node) retransmit() {
	for s := n.lastExec + 1; s <= n.maxSeq; s++ {
		inst := n.log[s]
		if inst == nil {
			continue
		}
		if inst.Committed {
			n.broadcast(msg.Envelope{Kind: msg.KCommit, Ballot: n.view, Seq: s, Req: inst.Req})
		} else {
			n.broadcast(msg.Envelope{Kind: msg.KAccept, Ballot: n.view, Seq: s, Req: inst.Req})
		}
	}
}

// ------------------------------------------------------------------- catch-up

// sendSync asks every peer for committed instances at or above our first
// missing sequence number. Peers stay silent when they have nothing to add, so
// a converged system generates no catch-up traffic at all.
func (n *Node) sendSync() {
	if !n.live {
		return
	}
	n.broadcast(msg.Envelope{Kind: msg.KSync, FromSeq: n.lastExec + 1})
}

func (n *Node) maybeSync(now time.Time) {
	if n.maxSeq > n.lastExec+1 && now.Sub(n.lastSync) >= 100*time.Millisecond {
		n.lastSync = now
		n.sendSync()
	}
}

const syncBatch = 200

func (n *Node) onSync(e msg.Envelope) {
	from := e.FromSeq
	if from < 1 {
		from = 1
	}
	if from > n.lastExec {
		return
	}
	if from <= n.chkSeq {
		// What it is asking for has been checkpointed away. Offer it the
		// checkpoint instead, so that it fetches the state rather than the
		// log (spec bonus 1).
		n.send(e.From, msg.Envelope{
			Kind: msg.KCheckpoint, Seq: n.chkSeq, Digest: n.chkDigest,
		})
		return
	}
	entries := make([]msg.LogEntry, 0, syncBatch)
	for s := from; s <= n.lastExec && len(entries) < syncBatch; s++ {
		inst := n.log[s]
		if inst == nil || !inst.Committed {
			continue
		}
		entries = append(entries, msg.LogEntry{Ballot: inst.AcceptB, Seq: s, Req: inst.Req})
	}
	if len(entries) == 0 {
		return
	}
	n.send(e.From, msg.Envelope{Kind: msg.KSyncResp, Ballot: n.view, Entries: entries})
}

func (n *Node) onSyncResp(e msg.Envelope, now time.Time) {
	n.adoptView(e.Ballot)
	for _, en := range e.Entries {
		n.commitValue(en.Ballot, en.Seq, en.Req)
		n.noteRequest(en.Req, now)
	}
	n.tryExecute()
}
