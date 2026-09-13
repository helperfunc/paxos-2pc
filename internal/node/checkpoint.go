package node

import (
	"fmt"
	"sort"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

// Checkpointing, PBFT style and decentralised: after executing every
// checkpoint-period'th request a replica multicasts a signed CHECKPOINT(n, d,
// i), where d digests its state -- the ten balances plus the per-client
// last-reply table -- at execution point n. No leader is involved and no replica
// asks anybody's permission.
//
// The mechanism does two jobs, and the project asks for the second one only.
//
//   - Garbage collection is *not* done. The specification is explicit that the
//     data of completed consensus instances must be kept, so PrintLog and
//     PrintStatus still answer for sequence numbers below the checkpoint. What a
//     stable checkpoint buys here is the *boundary*: min-s in a VIEW-CHANGE,
//     which is what lets the P set be truncated to the entries above it and the
//     new view's O set start above it rather than at 1.
//
//   - Restoring replicas that fell behind is the job that changes what the test
//     file produces. A replica that a Byzantine leader keeps in the dark, or one
//     that simply missed a run of pre-prepares, sees the others' checkpoints and
//     fetches the state behind one of them.
//
// Both stability and state recovery require 2f+1 matching CHECKPOINTs from
// distinct authenticated replicas, as in the stable-checkpoint proof in PBFT
// sections 4.3-4.4. A lagging replica obtains that proof from individual
// checkpoints or a validated VIEW-CHANGE/NEW-VIEW certificate before fetching
// state. Installation also requires the proof and a matching state digest.
// Fewer checkpoint messages do not authorize installing a peer's state.

// snapshot is the state a replica checkpointed at one sequence number. Copies
// are kept for every checkpoint, not just the latest, because a peer that is
// catching up may ask for an older one -- and because nothing is discarded.
type snapshot struct {
	state msg.State
	dig   string
}

// checkpointState is the replica's whole checkpointing sub-state.
type checkpointState struct {
	period int
	// own[n] is this replica's own checkpoint at n, msgs[n][i] every
	// CHECKPOINT for n it has accepted, and snaps[n] the state behind its own.
	own   map[int]*msg.Checkpoint
	msgs  map[int]map[string]*msg.Checkpoint
	snaps map[int]*snapshot
	// The latest stable checkpoint: 2f+1 matching CHECKPOINTs.
	stableSeq  int
	stableDig  string
	stableCert []*msg.Checkpoint
	// Every transfer attempt expires; losing a request or response cannot
	// suppress recovery permanently. Attempts also remember donors already
	// contacted so newly received votes can add donors without a request storm.
	fetching  map[int]*stateTransfer
	transfers []string
}

type stateTransfer struct {
	digest string
	donors map[string]bool
	timer  *time.Timer
}

func newCheckpointState(period int) *checkpointState {
	return &checkpointState{
		period:   period,
		own:      map[int]*msg.Checkpoint{},
		msgs:     map[int]map[string]*msg.Checkpoint{},
		snaps:    map[int]*snapshot{},
		fetching: map[int]*stateTransfer{},
	}
}

// checkpointingLocked reports whether checkpointing was switched on for this
// set. It is off unless --checkpoint-period installed a period, and the
// view-change events say nothing about min-s while it is: without checkpointing
// min-s is 0 in every VIEW-CHANGE of every set, and a bonus feature must not
// add a column to the output of a plain run.
func (n *Node) checkpointingLocked() bool {
	return n.chk != nil && n.chk.period > 0
}

// ---------------------------------------------------------------------------
// Producing checkpoints
// ---------------------------------------------------------------------------

// stateLocked renders the replica's current state in the canonical form the
// checkpoint digest is taken over.
func (n *Node) stateLocked() msg.State {
	return stateFromTables(n.balances, n.lastTS, n.lastReply)
}

func stateFromTables(balances map[string]int, lastTS map[string]int64, lastReply map[string]execResult) msg.State {
	// Every key in the datastore, sorted, not just the ten CSV clients: a
	// SmallBank run (smallbank.go) puts its accounts in the same store, and a
	// checkpoint has to cover the whole state or a replica that installs one
	// would silently lose the accounts it did not mention.
	keys := make([]string, 0, len(balances))
	for k := range balances {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	st := msg.State{Clients: keys}
	for _, k := range keys {
		st.Balances = append(st.Balances, balances[k])
	}
	clients := make([]string, 0, len(lastTS))
	for client := range lastTS {
		clients = append(clients, client)
	}
	sort.Strings(clients)
	for _, c := range clients {
		ts := lastTS[c]
		r := lastReply[c]
		st.Replies = append(st.Replies, msg.ClientState{
			Client: c, Timestamp: ts, Result: r.result, Balance: r.balance,
		})
	}
	return st
}

// maybeCheckpointLocked emits a CHECKPOINT if the replica has just executed a
// sequence number on the period boundary. It is called from the execution loop,
// so a replica that catches up across several instances checkpoints at every
// boundary it crosses.
func (n *Node) maybeCheckpointLocked() {
	c := n.chk
	if c == nil || c.period <= 0 || n.lastExec <= 0 {
		return
	}
	if n.lastExec%c.period != 0 {
		return
	}
	if _, done := c.own[n.lastExec]; done {
		return
	}
	st := n.stateLocked()
	d := st.Digest()
	c.snaps[n.lastExec] = &snapshot{state: st, dig: d}
	cp := &msg.Checkpoint{Epoch: n.setEpoch, Seq: n.lastExec, Digest: d, From: n.id}
	cp.Sig = n.sign(cp)
	c.own[n.lastExec] = cp
	n.stats.CheckpointsSent++
	n.event("CHECKPOINT seq=%d digest=%s", cp.Seq, msg.Short(d))
	// A replica's own checkpoint counts towards its own certificate.
	n.recordCheckpointLocked(cp)
	n.broadcast(&msg.Envelope{Kind: msg.KindCheckpoint, From: n.id, Checkpoint: cp})
	n.reviewCheckpointLocked(cp.Seq)
}

// ---------------------------------------------------------------------------
// Consuming checkpoints
// ---------------------------------------------------------------------------

func (n *Node) handleCheckpoint(cp *msg.Checkpoint) {
	if cp == nil || n.chk == nil || n.chk.period <= 0 {
		return
	}
	if cp.Seq <= 0 || cp.Digest == "" || !msg.IsReplica(cp.From) {
		n.stats.Rejected++
		return
	}
	if cp.Epoch != n.setEpoch {
		n.stats.ForeignEpoch++
		return
	}
	if !keys.Verify(cp, cp.Sig) {
		n.badSig("CHECKPOINT")
		return
	}
	n.recordCheckpointLocked(cp)
	n.reviewCheckpointLocked(cp.Seq)
}

func (n *Node) recordCheckpointLocked(cp *msg.Checkpoint) {
	if cp == nil || !msg.IsReplica(cp.From) || cp.Epoch != n.setEpoch || cp.Seq <= 0 || cp.Digest == "" {
		return
	}
	m, ok := n.chk.msgs[cp.Seq]
	if !ok {
		m = map[string]*msg.Checkpoint{}
		n.chk.msgs[cp.Seq] = m
	}
	m[cp.From] = cp
}

// matchingCheckpointsLocked returns the CHECKPOINTs for seq that carry the most
// popular digest, sorted by sender.
func (n *Node) matchingCheckpointsLocked(seq int) (string, []*msg.Checkpoint) {
	byDigest := map[string][]*msg.Checkpoint{}
	for _, cp := range n.chk.msgs[seq] {
		byDigest[cp.Digest] = append(byDigest[cp.Digest], cp)
	}
	best, bestDig := 0, ""
	for d, cps := range byDigest {
		if len(cps) > best || (len(cps) == best && d < bestDig) {
			best, bestDig = len(cps), d
		}
	}
	if bestDig == "" {
		return "", nil
	}
	cps := byDigest[bestDig]
	sort.Slice(cps, func(i, j int) bool { return cps[i].From < cps[j].From })
	return bestDig, cps
}

// reviewCheckpointLocked acts on whatever the replica now knows about seq: it
// records a newly stable checkpoint, and it starts a state transfer if that
// certificate proves a checkpoint above this replica's execution point.
func (n *Node) reviewCheckpointLocked(seq int) {
	dig, cps := n.matchingCheckpointsLocked(seq)
	if dig == "" {
		return
	}
	if len(cps) >= msg.Quorum && seq > n.chk.stableSeq {
		n.chk.stableSeq = seq
		n.chk.stableDig = dig
		n.chk.stableCert = append([]*msg.Checkpoint(nil), cps[:msg.Quorum]...)
		n.stats.StableCheckpoint = seq
		n.event("checkpoint seq=%d digest=%s is stable (%d matching)", seq, msg.Short(dig), len(cps))
		if !n.byz.Crash {
			n.assignPendingLocked()
		}
	}
	// A crashed replica records what it receives -- the specification asks for
	// that -- but does nothing that advances the protocol, and installing a
	// state it never executed would advance it further than any of the messages
	// it is withholding. Without this the crashed n2 of set 3 catches up from
	// the others' checkpoints and ends the set with the real balances instead
	// of its untouched ten units.
	if n.byz.Crash {
		return
	}
	// Fetch only a certified stable checkpoint. If the whole intervening
	// prefix is already committed locally, execute it normally instead.
	if len(cps) >= msg.Quorum && seq > n.lastExec && !n.canReachLocked(seq) {
		n.requestStateLocked(seq, dig, cps)
	}
}

// canReachLocked reports whether the replica already holds committed instances
// for every sequence number between its execution point and seq, so that it
// will get there on its own.
func (n *Node) canReachLocked(seq int) bool {
	for s := n.lastExec + 1; s <= seq; s++ {
		inst, ok := n.log[s]
		if !ok || inst.status < StatusC {
			return false
		}
	}
	return true
}

// requestStateLocked asks the replicas that vouched for (seq, dig) for the
// state behind it.
//
// The request goes to all of them rather than to one. A certificate names at
// most seven replicas, so the traffic is trivial, and asking only the first
// would stall the whole mechanism whenever that one replica is the Byzantine
// member of the certificate, has gone away, or -- during a view change, where
// the certificate arrives second-hand inside a VIEW-CHANGE -- is not even in
// this set. The first answer that digests to the certified value is installed
// and the rest are dropped as already satisfied.
func (n *Node) requestStateLocked(seq int, dig string, cps []*msg.Checkpoint) {
	if n.chk == nil || !n.alive || n.byz.Crash || seq <= n.lastExec || dig == "" {
		return
	}
	c := n.chk
	attempt := c.fetching[seq]
	if attempt != nil && attempt.digest != dig {
		n.cancelStateTransferLocked(seq)
		attempt = nil
	}
	if attempt == nil {
		attempt = &stateTransfer{digest: dig, donors: map[string]bool{}}
		c.fetching[seq] = attempt
	}
	req := &msg.StateRequest{Epoch: n.setEpoch, Seq: seq, Digest: dig, From: n.id}
	req.Sig = n.sign(req)
	asked := 0
	for _, cp := range cps {
		if cp == nil || !msg.IsReplica(cp.From) || cp.From == n.id ||
			cp.Seq != seq || cp.Digest != dig || cp.Epoch != n.setEpoch || attempt.donors[cp.From] {
			continue
		}
		attempt.donors[cp.From] = true
		n.send(cp.From, &msg.Envelope{Kind: msg.KindStateRequest, From: n.id, StateRequest: req})
		asked++
	}
	if attempt.timer == nil {
		// Bound each attempt independently of view-change backoff. A retry
		// reconsiders the current certificate and all currently known donors.
		delay := n.baseTO
		if delay < 100*time.Millisecond {
			delay = 100 * time.Millisecond
		}
		if delay > time.Second {
			delay = time.Second
		}
		epoch := n.epoch
		attempt.timer = time.AfterFunc(delay, func() {
			n.retryStateTransfer(c, epoch, seq, attempt)
		})
	}
	if asked > 0 {
		n.event("behind at %d; asked %d replica(s) for the state of checkpoint seq=%d digest=%s",
			n.lastExec, asked, seq, msg.Short(dig))
	}
}

func (n *Node) retryStateTransfer(c *checkpointState, epoch, seq int, attempt *stateTransfer) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.chk != c || n.epoch != epoch || c.fetching[seq] != attempt {
		return
	}
	delete(c.fetching, seq)
	if !n.alive || n.byz.Crash || seq <= n.lastExec {
		return
	}
	n.reviewCheckpointLocked(seq)
}

func (n *Node) cancelStateTransferLocked(seq int) {
	if n.chk == nil {
		return
	}
	if attempt := n.chk.fetching[seq]; attempt != nil && attempt.timer != nil {
		attempt.timer.Stop()
	}
	delete(n.chk.fetching, seq)
}

// stopStateTransfersLocked invalidates callbacks even when one has already
// fired and is waiting for the node lock. Reset also replaces the chk identity.
func (n *Node) stopStateTransfersLocked() {
	if n.chk == nil {
		return
	}
	for seq := range n.chk.fetching {
		n.cancelStateTransferLocked(seq)
	}
}

func (n *Node) handleStateRequest(req *msg.StateRequest) {
	if req == nil || n.chk == nil {
		return
	}
	if req.Epoch != n.setEpoch || !msg.IsReplica(req.From) || req.Seq <= 0 {
		n.stats.Rejected++
		return
	}
	if !keys.Verify(req, req.Sig) {
		n.badSig("STATE-REQUEST")
		return
	}
	if n.byz.Crash {
		// A crashed replica does nothing that advances the protocol.
		return
	}
	snap, ok := n.chk.snaps[req.Seq]
	if !ok || snap.dig != req.Digest {
		n.event("cannot serve state for seq=%d digest=%s", req.Seq, msg.Short(req.Digest))
		return
	}
	resp := &msg.StateResponse{
		Epoch: n.setEpoch, Seq: req.Seq, Digest: snap.dig, State: cloneState(snap.state), From: n.id,
	}
	resp.Sig = n.sign(resp)
	n.stats.StatesServed++
	n.event("serving state for checkpoint seq=%d to %s", req.Seq, req.From)
	n.send(req.From, &msg.Envelope{Kind: msg.KindStateResponse, From: n.id, StateResponse: resp})
}

func (n *Node) handleStateResponse(resp *msg.StateResponse) {
	if resp == nil || n.chk == nil {
		return
	}
	if resp.Epoch != n.setEpoch || !msg.IsReplica(resp.From) || resp.Seq <= 0 {
		n.stats.Rejected++
		return
	}
	if err := resp.State.Validate(); err != nil {
		n.stats.Rejected++
		n.event("rejected STATE-RESPONSE seq=%d: %s", resp.Seq, err)
		return
	}
	if !keys.Verify(resp, resp.Sig) {
		n.badSig("STATE-RESPONSE")
		return
	}
	if n.byz.Crash {
		return
	}
	if resp.Seq <= n.lastExec {
		n.cancelStateTransferLocked(resp.Seq)
		return // somebody else's answer, or we caught up the ordinary way
	}
	// The state has to be the state the certificate vouched for. Verifying the
	// sender's signature says only who sent it.
	dig, cps := n.matchingCheckpointsLocked(resp.Seq)
	if len(cps) < msg.Quorum || dig != resp.Digest {
		n.stats.Rejected++
		n.event("rejected STATE-RESPONSE seq=%d: no certificate for digest %s",
			resp.Seq, msg.Short(resp.Digest))
		return
	}
	if resp.State.Digest() != resp.Digest {
		n.stats.Rejected++
		n.event("rejected STATE-RESPONSE seq=%d: the state does not digest to %s",
			resp.Seq, msg.Short(resp.Digest))
		return
	}
	n.installStateLocked(resp.Seq, resp.Digest, resp.State, resp.From)
}

// installStateLocked adopts a checkpointed state wholesale and moves the
// execution point up to it.
func (n *Node) installStateLocked(seq int, dig string, st msg.State, from string) {
	// Validate before changing any live state, including callers outside the
	// response handler. Canonical unique keys make map installation lossless.
	if n.chk == nil || seq <= n.lastExec || st.Validate() != nil || st.Digest() != dig {
		n.stats.Rejected++
		return
	}
	st = cloneState(st)
	balances := make(map[string]int, len(st.Clients))
	for i, c := range st.Clients {
		balances[c] = st.Balances[i]
	}
	lastTS := make(map[string]int64, len(st.Replies))
	lastReply := make(map[string]execResult, len(st.Replies))
	for _, r := range st.Replies {
		lastTS[r.Client] = r.Timestamp
		lastReply[r.Client] = execResult{
			client: r.Client, timestamp: r.Timestamp, result: r.Result, balance: r.Balance,
		}
	}
	installed := stateFromTables(balances, lastTS, lastReply)
	if installed.Digest() != dig {
		n.stats.Rejected++
		return
	}
	n.balances, n.lastTS, n.lastReply = balances, lastTS, lastReply
	n.applied = map[string]execResult{}
	n.lastExec = seq
	if n.seqCounter < seq {
		n.seqCounter = seq
	}
	for fetchingSeq := range n.chk.fetching {
		if fetchingSeq <= seq {
			n.cancelStateTransferLocked(fetchingSeq)
		}
	}
	// Everything at or below the new execution point is covered by the state,
	// whatever this replica's own log says about it. Instances it does hold are
	// marked executed; ones it never saw simply do not exist here, which is what
	// PrintStatus will show -- the checkpoint moves the state, it cannot invent
	// a log the replica never received.
	for s, inst := range n.log {
		if s <= seq && inst.status < StatusE {
			inst.status = StatusE
		}
	}
	// A pending request the transferred state has already executed must leave
	// the pending set, or its view-change timer runs for a request that can
	// never complete here.
	for _, d := range append([]string{}, n.pendingOrder...) {
		p, ok := n.pending[d]
		if !ok {
			continue
		}
		if ts, seen := n.lastTS[p.req.Client]; seen && p.req.Timestamp <= ts {
			n.removePending(d)
		}
	}
	// Remember the state we just installed as our own checkpoint at seq, so
	// that we can serve it on in turn and so that our own VIEW-CHANGE can carry
	// it as min-s.
	n.chk.snaps[seq] = &snapshot{state: st, dig: dig}
	cp := &msg.Checkpoint{Epoch: n.setEpoch, Seq: seq, Digest: dig, From: n.id}
	cp.Sig = n.sign(cp)
	n.chk.own[seq] = cp
	n.recordCheckpointLocked(cp)
	n.stats.StateTransfers++
	n.chk.transfers = append(n.chk.transfers,
		fmt.Sprintf("installed the state of checkpoint seq=%d digest=%s from %s", seq, msg.Short(dig), from))
	n.event("installed the state of checkpoint seq=%d digest=%s from %s", seq, msg.Short(dig), from)
	n.reviewCheckpointLocked(seq)
	n.tryExecute()
	n.stopTimerLocked()
	n.armTimerLocked()
}

func cloneState(st msg.State) msg.State {
	return msg.State{
		Clients:  append([]string(nil), st.Clients...),
		Balances: append([]int(nil), st.Balances...),
		Replies:  append([]msg.ClientState(nil), st.Replies...),
	}
}

// ---------------------------------------------------------------------------
// The view-change side
// ---------------------------------------------------------------------------

// stableCertLocked returns the sequence number, digest and certificate of the
// latest stable checkpoint, for a VIEW-CHANGE to carry.
func (n *Node) stableCertLocked() (int, string, []*msg.Checkpoint) {
	if n.chk == nil {
		return 0, "", nil
	}
	return n.chk.stableSeq, n.chk.stableDig, n.chk.stableCert
}

// validCheckpointCert checks that C really is 2f+1 distinct, correctly signed
// CHECKPOINTs for (seq, digest).
func (n *Node) validCheckpointCert(seq int, digest string, C []*msg.Checkpoint) bool {
	if seq == 0 {
		return digest == "" && len(C) == 0
	}
	if seq < 0 || digest == "" || len(C) < msg.Quorum {
		n.stats.Rejected++
		n.event("rejected checkpoint certificate for seq=%d: only %d checkpoints", seq, len(C))
		return false
	}
	seen := map[string]bool{}
	for _, cp := range C {
		if cp == nil || cp.Epoch != n.setEpoch {
			n.stats.ForeignEpoch++
			return false
		}
		if cp.Seq != seq || cp.Digest != digest || !msg.IsReplica(cp.From) || seen[cp.From] {
			n.stats.Rejected++
			return false
		}
		if !keys.Verify(cp, cp.Sig) {
			n.badSig("CHECKPOINT inside a certificate")
			return false
		}
		seen[cp.From] = true
	}
	return true
}

// adoptCertLocked records the checkpoints of a certificate that arrived inside
// a VIEW-CHANGE or a NEW-VIEW. This is how a replica that is behind learns,
// during a view change, that there is a state it should be fetching.
func (n *Node) adoptCertLocked(seq int, C []*msg.Checkpoint) {
	if n.chk == nil || n.chk.period <= 0 || seq <= 0 || len(C) == 0 {
		return
	}
	for _, cp := range C {
		n.recordCheckpointLocked(cp)
	}
	n.reviewCheckpointLocked(seq)
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

func (n *Node) checkpointReportLocked() msg.CheckpointReport {
	rep := msg.CheckpointReport{LastExec: n.lastExec}
	if n.chk == nil {
		return rep
	}
	rep.Period = n.chk.period
	rep.StableSeq = n.chk.stableSeq
	rep.StableDig = msg.Short(n.chk.stableDig)
	rep.Transfers = append(rep.Transfers, n.chk.transfers...)
	seqs := make([]int, 0, len(n.chk.msgs))
	for s := range n.chk.msgs {
		seqs = append(seqs, s)
	}
	sort.Ints(seqs)
	for _, s := range seqs {
		_, cps := n.matchingCheckpointsLocked(s)
		d := msg.CheckpointDump{
			Seq:      s,
			Matching: len(cps),
			Total:    len(n.chk.msgs[s]),
			Stable:   len(cps) >= msg.Quorum,
		}
		if own, ok := n.chk.own[s]; ok {
			d.Digest = msg.Short(own.Digest)
		}
		for _, cp := range cps {
			d.Signers = append(d.Signers, cp.From)
		}
		rep.Points = append(rep.Points, d)
	}
	return rep
}
