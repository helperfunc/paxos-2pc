// Package node implements the linear-PBFT replica: normal case operation,
// view change, the banking state machine, and the Byzantine behaviours the
// project asks for.
package node

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// Status is the per-sequence-number progress label reported by PrintStatus.
type Status int

// The status labels required by the assignment.
const (
	StatusNone Status = iota // X
	StatusPP                 // pre-prepared
	StatusP                  // prepared
	StatusC                  // committed
	StatusE                  // executed
)

// String renders the label.
func (s Status) String() string {
	switch s {
	case StatusPP:
		return "PP"
	case StatusP:
		return "P"
	case StatusC:
		return "C"
	case StatusE:
		return "E"
	}
	return "X"
}

const (
	startingBalance = 10
	maxEvents       = 4000
)

// DefaultFastPathWait is how long the collector waits for the last prepares
// before giving up on the optimistic fast path. It has to be well below the
// view-change timer, because a fallback spends it before the commit phase even
// starts; a twelfth of the 1200 ms replica timer leaves ample room.
const DefaultFastPathWait = 100 * time.Millisecond

// DefaultCheckpointPeriod is zero, which disables checkpointing. It is a bonus
// feature and a bonus feature may not change the output of a plain run, so it
// runs only when --checkpoint-period is given: no CHECKPOINT is multicast, no
// VIEW-CHANGE carries a checkpoint certificate, min-s stays 0, and the
// PrintCheckpoints report is left out of --auto. PBFT's usual window is a
// checkpoint every hundredth executed request, which is what --checkpoint-period
// 100 asks for; the tests that exercise the mechanism lower it further, because
// the longest supplied set executes only fifty requests.
const DefaultCheckpointPeriod = 0

// instance is the replica's log entry for one sequence number.
type instance struct {
	seq      int
	view     int
	digest   string
	req      *msg.Request
	prePrep  *msg.PrePrepare
	prepares map[string]*msg.Prepare
	commits  map[string]*msg.Commit
	proof    []*msg.Prepare // the 2f+1 prepares that made this replica prepared
	proofSig []byte         // or the one combined signature that did
	status   Status

	// The highest view in which this replica became prepared for this
	// sequence number, with the certificate that proves it. This is what the
	// P set of a view-change message is built from, and it is deliberately
	// kept separate from the fields above: a new view that re-proposes the
	// slot puts view/digest/status back to the new view's pre-prepare, but
	// what a quorum already prepared stays prepared and has to keep travelling
	// in every later VIEW-CHANGE until a checkpoint retires it.
	preparedView    int
	preparedDigest  string
	preparedPrePrep *msg.PrePrepare
	preparedProof   []*msg.Prepare
	preparedSig     []byte
	fastVote        *msg.Prepare
	fastPrePrep     *msg.PrePrepare

	sentPrepare bool
	sentCommit  bool
	certSent    bool
	ccertSent   bool
	crashNoted  bool

	// The optimistic fast path. fastArmed says the collector is waiting for the
	// last prepares; fastPath says this instance was committed on a full
	// certificate, without a commit phase, which is what PrintLog reports.
	fastArmed bool
	fastPath  bool
}

type execResult struct {
	client    string
	timestamp int64
	result    string
	balance   int
}

type pendingReq struct {
	req  *msg.Request
	seen time.Time
}

// stalledSend is one message the stall hook is holding back.
type stalledSend struct {
	to  string
	env *msg.Envelope
}

// Node is one replica.
type Node struct {
	mu      sync.Mutex
	id      string
	peers   []string
	tr      transport.Transport
	verbose bool

	// Per-set configuration.
	setNumber int
	alive     bool
	// liveInSet is the liveness the flush installed for this set, which is
	// what PrintLog reports. It is deliberately not the same field as alive:
	// the driver quiesces every replica before it collects the logs, so alive
	// is false by then for all seven and printing it said nothing about the
	// set that had just run.
	liveInSet bool
	byz       msg.AttackSpec
	baseTO    time.Duration
	delay     time.Duration
	// epoch is a local generation counter: it invalidates the timers and the
	// delayed sends this replica armed before the last flush.
	epoch int
	// setEpoch is the driver-assigned identity of the test set. It travels in
	// the signed body of every message this replica sends, and a message that
	// carries a different one belongs to another set and is dropped.
	setEpoch int

	// Protocol state.
	view          int
	seqCounter    int
	equivNextBase int            // next lower sequence for overlapping equivocation; zero starts after seqCounter
	assigned      map[string]int // digest -> seq, for the current view (leader only)
	log           map[int]*instance
	recoverySlots map[int]bool // slots certified by the current installed NEW-VIEW
	lastExec      int
	balances      map[string]int
	applied       map[string]execResult // request digest -> execution result
	lastTS        map[string]int64
	// lastReply is the reply the replica last produced for each client. It is
	// part of the state a checkpoint covers, so that a replica which installs
	// somebody else's state can still answer a retransmission exactly once.
	lastReply map[string]execResult

	// chk is the checkpointing sub-state; see checkpoint.go.
	chk *checkpointState

	// fastWait is how long the collector waits for all 3f+1 prepares before
	// falling back to the commit phase. Zero turns the fast path off; see
	// fastpath.go.
	fastWait time.Duration

	// threshold makes the vote messages carry Shoup threshold signature shares
	// and the certificates a single combined signature; see threshold.go.
	threshold bool

	// benchAccounts is how many SmallBank accounts the flush seeded; see
	// smallbank.go. Zero for an ordinary CSV set.
	benchAccounts int

	pending      map[string]*pendingReq
	pendingOrder []string

	// View change state.
	viewChanging         bool
	awaitingViewProgress bool // installed NEW-VIEW has not executed a fresh client request yet
	vcTarget             int
	vcMsgs               map[int]map[string]*msg.ViewChange
	newViewSent          map[int]bool
	newViews             []*msg.NewView
	vcRounds             []int
	consecutive          int

	timer    *time.Timer
	timerGen int

	// The stall hook. It is not a Byzantine behaviour and no test file uses
	// it: it is the fault injector that reproduces a replica the operating
	// system has taken off the CPU, by holding everything the replica sends
	// for a while and then releasing it in order. See §9.1.1 of the README.
	stallFor    time.Duration
	stallRunFor time.Duration
	stallAfter  int
	stallLeft   int
	sendCount   int
	stallUntil  time.Time
	stallResume time.Time
	stalled     []stalledSend

	stats  msg.NodeStats
	events []string
}

// New creates a replica bound to the given transport. The replica starts
// flushed: not alive, view 1, everyone holding ten units.
func New(id string, tr transport.Transport, verbose bool) *Node {
	n := &Node{
		id:      id,
		peers:   msg.NodeIDs(),
		tr:      tr,
		verbose: verbose,
		baseTO:  1200 * time.Millisecond,
		delay:   150 * time.Millisecond,
	}
	n.resetLocked()
	tr.SetHandler(n.Deliver)
	return n
}

// ID returns the replica identity.
func (n *Node) ID() string { return n.id }

// ---------------------------------------------------------------------------
// Set lifecycle
// ---------------------------------------------------------------------------

func (n *Node) resetLocked() {
	n.epoch++
	n.stopTimerLocked()
	n.stopStateTransfersLocked()
	n.view = 1
	n.seqCounter = 0
	n.equivNextBase = 0
	n.assigned = map[string]int{}
	n.log = map[int]*instance{}
	n.recoverySlots = map[int]bool{}
	n.lastExec = 0
	n.balances = map[string]int{}
	for _, c := range msg.ClientIDs() {
		n.balances[c] = startingBalance
	}
	n.applied = map[string]execResult{}
	n.lastTS = map[string]int64{}
	n.lastReply = map[string]execResult{}
	// Checkpointing is off until a flush installs a period, so a replica that
	// was never configured produces nothing.
	n.chk = newCheckpointState(0)
	n.fastWait = 0
	n.threshold = false
	n.benchAccounts = 0
	n.pending = map[string]*pendingReq{}
	n.pendingOrder = nil
	n.viewChanging = false
	n.awaitingViewProgress = false
	n.vcTarget = 0
	n.vcMsgs = map[int]map[string]*msg.ViewChange{}
	n.newViewSent = map[int]bool{}
	n.newViews = nil
	n.vcRounds = nil
	n.consecutive = 0
	n.stats = msg.NodeStats{}
	n.events = nil
	n.alive = false
	n.liveInSet = false
	n.byz = msg.AttackSpec{}
	n.setEpoch = 0
	n.stallFor = 0
	n.stallRunFor = 0
	n.stallAfter = 0
	n.stallLeft = 0
	n.sendCount = 0
	n.stallUntil = time.Time{}
	n.stallResume = time.Time{}
	n.stalled = nil
}

// Control handles one administrative request from the driver.
func (n *Node) Control(req msg.ControlReq) msg.ControlResp {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := msg.ControlResp{Node: n.id}
	switch req.Op {
	case msg.OpFlush:
		n.resetLocked()
		n.setNumber = req.Cfg.SetNumber
		n.setEpoch = req.Cfg.Epoch
		n.alive = req.Cfg.Alive
		n.liveInSet = req.Cfg.Alive
		n.byz = req.Cfg.Attacks
		if req.Cfg.ReplicaTimeoutMs > 0 {
			n.baseTO = time.Duration(req.Cfg.ReplicaTimeoutMs) * time.Millisecond
		}
		if req.Cfg.DelayMs > 0 {
			n.delay = time.Duration(req.Cfg.DelayMs) * time.Millisecond
		}
		n.stallFor = time.Duration(req.Cfg.StallMs) * time.Millisecond
		n.stallRunFor = time.Duration(req.Cfg.StallRunMs) * time.Millisecond
		if n.stallRunFor <= 0 {
			n.stallRunFor = n.stallFor
		}
		n.stallAfter = req.Cfg.StallAfterSends
		n.stallLeft = req.Cfg.StallCycles
		n.chk = newCheckpointState(req.Cfg.CheckpointPeriod)
		if req.Cfg.FastPathWaitMs > 0 {
			n.fastWait = time.Duration(req.Cfg.FastPathWaitMs) * time.Millisecond
		}
		n.threshold = req.Cfg.ThresholdSignatures
		if req.Cfg.BenchAccounts > 0 {
			n.seedBenchmarkLocked(req.Cfg.BenchAccounts, req.Cfg.BenchChecking, req.Cfg.BenchSavings)
		}
		if n.stallLeft <= 0 {
			n.stallLeft = -1 // keep cycling for the rest of the set
		}
		n.verbose = req.Cfg.Verbose
	case msg.OpQuiesce:
		// Stop making progress but keep the state for the print functions.
		n.alive = false
		n.stopTimerLocked()
		n.stopStateTransfersLocked()
	case msg.OpShutdown:
		n.alive = false
		n.stopTimerLocked()
		n.stopStateTransfersLocked()
	case msg.OpPrintDB:
	case msg.OpPrintStatus:
		if inst, ok := n.log[req.Seq]; ok {
			resp.Status = inst.status.String()
		} else {
			resp.Status = StatusNone.String()
		}
	case msg.OpPrintLog:
		resp.Lines = n.logLinesLocked()
	case msg.OpPrintView:
		resp.NewViews = n.newViewDumpsLocked()
		resp.Lines = n.viewChangeRoundLinesLocked()
	case msg.OpPrintCheckpoints:
		resp.Checkpoints = n.checkpointReportLocked()
	case msg.OpPrintBench:
		resp.BenchChecking, resp.BenchSavings = n.benchStateLocked()
	}
	resp.View = n.view
	resp.Alive = n.alive
	resp.Stats = n.stats
	resp.Clients = msg.ClientIDs()
	for _, c := range resp.Clients {
		resp.Balances = append(resp.Balances, n.balances[c])
	}
	seqs := make([]int, 0, len(n.log))
	for s := range n.log {
		seqs = append(seqs, s)
	}
	sort.Ints(seqs)
	resp.Seqs = seqs
	return resp
}

// ---------------------------------------------------------------------------
// Sending
// ---------------------------------------------------------------------------

// sign returns the signature for m, corrupting it if the invalid-signature
// attack is configured.
func (n *Node) sign(m msg.Signable) []byte {
	sig := keys.SignAs(n.id, m)
	if n.byz.Sign {
		return keys.Corrupt(sig)
	}
	return sig
}

func (n *Node) isLeader() bool { return msg.LeaderOf(n.view) == n.id }

// send delivers env to one endpoint, applying the in-dark and timing attacks.
func (n *Node) send(to string, env *msg.Envelope) {
	if !n.alive {
		return
	}
	if to == n.id {
		return
	}
	if n.byz.IsDark(to) {
		n.stats.DarkDrops++
		return
	}
	if n.stallFor > 0 && n.holdForStallLocked(to, env) {
		return
	}
	if n.byz.Time && n.isLeader() && n.delay > 0 {
		epoch := n.epoch
		d := n.delay
		go func() {
			time.Sleep(d)
			n.mu.Lock()
			ok := n.epoch == epoch && n.alive
			n.mu.Unlock()
			if ok {
				n.tr.Send(to, env)
			}
		}()
		return
	}
	n.tr.Send(to, env)
}

// holdForStallLocked implements the stall hook. Once the replica has issued
// stallAfter messages in this set it stops sending for stallFor, queueing
// everything it would have sent; when the stall ends it releases the queue in
// order and sends freely for stallRunFor, and then it stalls again. It keeps
// cycling until it has done so stallLeft times, so stallFor and stallRunFor
// together set the share of the machine this replica is getting and stallLeft
// says how long the squeeze lasts. A stallLeft of -1 means the rest of the
// set.
//
// That is what a replica looks like from the outside on a machine that is
// badly oversubscribed: it is not crashed and it is not uniformly slow, it
// simply does not run for a while, then catches up, then does not run again.
// The timers keep running throughout -- a timer callback is a wakeup, not
// work -- which is precisely the asymmetry that makes a loaded cluster depose
// leaders it should have kept.
func (n *Node) holdForStallLocked(to string, env *msg.Envelope) bool {
	n.sendCount++
	if n.stallUntil.IsZero() {
		if n.stallLeft == 0 || n.sendCount <= n.stallAfter || time.Now().Before(n.stallResume) {
			return false
		}
		if n.stallLeft > 0 {
			n.stallLeft--
		}
		n.stallUntil = time.Now().Add(n.stallFor)
		n.event("stall hook: holding everything this replica sends for %s", n.stallFor)
		epoch := n.epoch
		time.AfterFunc(n.stallFor, func() { n.releaseStall(epoch) })
	}
	if time.Now().Before(n.stallUntil) {
		n.stalled = append(n.stalled, stalledSend{to: to, env: env})
		return true
	}
	return false
}

// releaseStall ends one stall, flushes what it held in the order it was
// produced, and opens the window before the next one.
func (n *Node) releaseStall(epoch int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.epoch != epoch {
		return
	}
	queued := n.stalled
	n.stalled = nil
	n.stallUntil = time.Time{}
	n.stallResume = time.Now().Add(n.stallRunFor)
	n.event("stall hook: releasing %d held message(s)", len(queued))
	if !n.alive {
		return
	}
	for _, s := range queued {
		n.tr.Send(s.to, s.env)
	}
}

// broadcast sends env to every replica except this one.
func (n *Node) broadcast(env *msg.Envelope) {
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(p, env)
	}
}

func (n *Node) event(format string, a ...any) {
	line := fmt.Sprintf(format, a...)
	if len(n.events) < maxEvents {
		n.events = append(n.events, line)
	}
	if n.verbose {
		fmt.Printf("[%s v%d] %s\n", n.id, n.view, line)
	}
}

// ---------------------------------------------------------------------------
// Delivery
// ---------------------------------------------------------------------------

// Deliver is the transport callback for one inbound envelope.
func (n *Node) Deliver(env *msg.Envelope) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.alive {
		return
	}
	// A message of another test set is dropped whatever it says. The flush puts
	// the view back to 1 and the clients' timestamps back to 1, so nothing else
	// in the protocol can tell the previous set's messages from this set's.
	epoch, ok := env.PayloadEpoch()
	if !ok {
		return
	}
	if epoch != n.setEpoch {
		n.stats.ForeignEpoch++
		n.event("dropped %s from epoch %d: this set is epoch %d", env.Kind, epoch, n.setEpoch)
		return
	}
	switch env.Kind {
	case msg.KindRequest:
		n.handleRequest(env.Request)
	case msg.KindReadRequest:
		n.handleReadRequest(env.Request)
	case msg.KindPrePrepare:
		n.handlePrePrepare(env.PrePrepare)
	case msg.KindPrepare:
		n.handlePrepare(env.Prepare)
	case msg.KindPrepareCert:
		n.handlePrepareCert(env.PrepareCert)
	case msg.KindFullPrepareCert:
		n.handleFullPrepareCert(env.FullPrepareCert)
	case msg.KindCommit:
		n.handleCommit(env.Commit)
	case msg.KindCommitCert:
		n.handleCommitCert(env.CommitCert)
	case msg.KindViewChange:
		n.handleViewChange(env.ViewChange)
	case msg.KindNewView:
		n.handleNewView(env.NewView)
	case msg.KindCheckpoint:
		n.handleCheckpoint(env.Checkpoint)
	case msg.KindStateRequest:
		n.handleStateRequest(env.StateRequest)
	case msg.KindStateResponse:
		n.handleStateResponse(env.StateResponse)
	}
}

func (n *Node) badSig(what string) {
	n.stats.InvalidSigs++
	n.event("dropped %s: invalid signature", what)
}

// ---------------------------------------------------------------------------
// Client requests
// ---------------------------------------------------------------------------

func (n *Node) handleRequest(req *msg.Request) {
	if req == nil {
		return
	}
	if !keys.Verify(req, req.Sig) {
		n.badSig("REQUEST")
		return
	}
	d := req.Digest()
	// Exactly once: a request that has already been executed is never
	// executed again; the stored reply is resent.
	if res, ok := n.cachedResultLocked(req, d); ok {
		n.sendReply(res, false)
		return
	}
	if ts, ok := n.lastTS[req.Client]; ok && req.Timestamp < ts {
		return
	}
	n.addPending(req)
	if n.viewChanging {
		return
	}
	if n.isLeader() {
		n.leaderAssign(req)
		return
	}
	// A backup simply forwards the request to the current leader.
	n.send(msg.LeaderOf(n.view), &msg.Envelope{Kind: msg.KindRequest, From: n.id, Request: req})
}

func (n *Node) handleReadRequest(req *msg.Request) {
	if req == nil || !req.Type.IsReadOnly() {
		return
	}
	if !keys.Verify(req, req.Sig) {
		n.badSig("READ-REQUEST")
		return
	}
	if n.byz.Crash {
		// A crashed replica does not answer read-only requests.
		n.event("crash attack: suppressed read-only reply to %s", req.Client)
		return
	}
	balance := n.balances[req.Sender]
	if req.Type == msg.OpBalance {
		// SmallBank's Balance reads the customer's total holdings.
		balance = n.balances[msg.CheckingKey(req.Sender)] + n.balances[msg.SavingsKey(req.Sender)]
	}
	res := execResult{
		client:    req.Client,
		timestamp: req.Timestamp,
		result:    "SUCCESS",
		balance:   balance,
	}
	n.sendReply(res, true)
}

func (n *Node) sendReply(res execResult, readOnly bool) {
	r := &msg.Reply{
		Epoch:     n.setEpoch,
		View:      n.view,
		Timestamp: res.timestamp,
		Client:    res.client,
		From:      n.id,
		Result:    res.result,
		Balance:   res.balance,
		ReadOnly:  readOnly,
	}
	r.Sig = n.sign(r)
	n.send(msg.ClientEndpoint, &msg.Envelope{Kind: msg.KindReply, From: n.id, Reply: r})
}

func (n *Node) addPending(req *msg.Request) {
	d := req.Digest()
	if _, ok := n.cachedResultLocked(req, d); ok {
		return
	}
	if _, ok := n.pending[d]; ok {
		return
	}
	n.pending[d] = &pendingReq{req: req, seen: time.Now()}
	n.pendingOrder = append(n.pendingOrder, d)
	n.armTimerLocked()
}

func (n *Node) removePending(d string) {
	if _, ok := n.pending[d]; !ok {
		return
	}
	delete(n.pending, d)
	for i, x := range n.pendingOrder {
		if x == d {
			n.pendingOrder = append(n.pendingOrder[:i], n.pendingOrder[i+1:]...)
			break
		}
	}
	if n.viewChanging || n.awaitingViewProgress {
		// The timer is counting down to the next view-change round; a request
		// leaving the pending set without a fresh execution does not prove
		// progress or extend the existing round/watchdog deadline.
		return
	}
	if len(n.pending) == 0 {
		// The replica has caught up, which is the evidence that the current
		// timeout is long enough for this cluster, so the back-off goes away.
		// Installing a new view is not that evidence and must not clear it:
		// under load every round installed its view and then failed to execute
		// anything before the next timeout, and clearing the back-off there is
		// what let one spurious view change turn into a storm. Clearing it on
		// the first execution instead is not enough either -- the timeout
		// drops straight back to its shortest value while the backlog is still
		// there, and the cluster oscillates between working and deposing.
		n.consecutive = 0
	}
	// PBFT's timer rule: the timer runs for the earliest request the replica
	// is waiting to execute. It stops when the replica is no longer waiting
	// for anything, and it is *restarted* when it is still waiting for
	// something else. Without the restart the timer measures the age of the
	// oldest request the replica has ever had rather than the time the leader
	// has gone without executing anything, and a leader that is merely slow --
	// a burst of fifty transfers on a loaded machine -- is deposed while it is
	// visibly making progress. armTimerLocked does nothing when there is
	// nothing left to wait for, so this covers both halves of the rule.
	n.stopTimerLocked()
	n.armTimerLocked()
}

// ---------------------------------------------------------------------------
// Pre-prepare
// ---------------------------------------------------------------------------

func (n *Node) nextSeq() int {
	n.seqCounter++
	return n.seqCounter
}

func (n *Node) makePrePrepare(view, seq int, req *msg.Request) *msg.PrePrepare {
	pp := &msg.PrePrepare{Epoch: n.setEpoch, View: view, Seq: seq, Digest: req.Digest(), Req: req, From: n.id}
	pp.Sig = n.sign(pp)
	return pp
}

// leaderAssign orders one request. Under the equivocation attack the leader
// sends each request at two consecutive sequence numbers to separate subsets.
// Successive requests overlap: (1,2), (2,3), (3,4), ... . seqCounter still
// records the highest issued slot, independently of the attack's lower cursor.
func (n *Node) leaderAssign(req *msg.Request) {
	d := req.Digest()
	if _, ok := n.assigned[d]; ok {
		return
	}
	if _, ok := n.cachedResultLocked(req, d); ok {
		return
	}
	if len(n.byz.Equiv) > 0 {
		lowSeq := n.equivNextBase
		if lowSeq == 0 {
			if n.seqCounter == int(^uint(0)>>1) {
				return
			}
			lowSeq = n.seqCounter + 1
		}
		if lowSeq < 1 || lowSeq == int(^uint(0)>>1) {
			return
		}
		highSeq := lowSeq + 1
		if !n.inLiveWindow(lowSeq) || !n.inLiveWindow(highSeq) {
			return
		}
		n.equivNextBase = highSeq
		n.seqCounter = max(n.seqCounter, highSeq)
		n.assigned[d] = highSeq
		low := n.makePrePrepare(n.view, lowSeq, req)
		high := n.makePrePrepare(n.view, highSeq, req)
		// The Byzantine primary signs both variants, but its local log/vote
		// follows the higher branch. The next lower variant overlaps that
		// branch with a different request; it must not overwrite the local
		// slot or relax the honest replicas' conflict checks.
		n.adoptOwnPrePrepare(high)
		for _, p := range n.peers {
			if p == n.id {
				continue
			}
			pp := high
			if n.byz.IsEquivTarget(p) {
				pp = low
			}
			n.send(p, &msg.Envelope{Kind: msg.KindPrePrepare, From: n.id, PrePrepare: pp})
		}
		n.stats.PrePreparesSent += 2
		n.event("equivocation attack: %s assigned seq %d to %v and seq %d to everyone else",
			req.String(), lowSeq, n.byz.Equiv, highSeq)
		return
	}
	if n.seqCounter == int(^uint(0)>>1) || !n.inLiveWindow(n.seqCounter+1) {
		return
	}
	seq := n.nextSeq()
	n.assigned[d] = seq
	pp := n.makePrePrepare(n.view, seq, req)
	n.adoptOwnPrePrepare(pp)
	n.broadcast(&msg.Envelope{Kind: msg.KindPrePrepare, From: n.id, PrePrepare: pp})
	n.stats.PrePreparesSent++
	n.event("PRE-PREPARE seq=%d digest=%s req=%s", seq, msg.Short(pp.Digest), req.String())
}

// adoptOwnPrePrepare records the leader's own pre-prepare and counts the
// leader's implicit prepare towards the certificate.
func (n *Node) adoptOwnPrePrepare(pp *msg.PrePrepare) {
	inst := n.instanceFor(pp)
	if inst == nil {
		return
	}
	if inst.status < StatusPP {
		inst.status = StatusPP
	}
	pr := &msg.Prepare{Epoch: n.setEpoch, View: pp.View, Seq: pp.Seq, Digest: pp.Digest, From: n.id}
	if n.threshold {
		pr.QShare, pr.FShare = n.prepareShares(pp.View, pp.Seq, pp.Digest)
	} else {
		pr.Sig = keys.SignAs(n.id, pr) // the leader's own vote is always well formed locally
		if n.byz.Sign {
			pr.Sig = keys.Corrupt(pr.Sig)
		}
	}
	inst.prepares[n.id] = pr
	inst.sentPrepare = true
	n.retainFastVoteLocked(inst, pr)
	n.checkPrepareCert(inst)
}

// instanceFor returns the log entry for pp, creating or re-basing it when the
// pre-prepare belongs to a newer view.
func (n *Node) instanceFor(pp *msg.PrePrepare) *instance {
	inst, ok := n.log[pp.Seq]
	if !ok {
		inst = &instance{
			seq:      pp.Seq,
			view:     pp.View,
			digest:   pp.Digest,
			req:      pp.Req,
			prePrep:  pp,
			prepares: map[string]*msg.Prepare{},
			commits:  map[string]*msg.Commit{},
			status:   StatusPP,
		}
		n.log[pp.Seq] = inst
		return inst
	}
	if pp.View > inst.view {
		// A new view re-proposes this slot. Keep the executed flag but start
		// the vote collection over.
		inst.view = pp.View
		inst.digest = pp.Digest
		inst.req = pp.Req
		inst.prePrep = pp
		inst.prepares = map[string]*msg.Prepare{}
		inst.commits = map[string]*msg.Commit{}
		// The votes of the abandoned view are gone, but what was prepared in
		// it is not: the preparedView/preparedProof snapshot survives so the
		// next VIEW-CHANGE still carries the certificate.
		inst.proof = nil
		inst.proofSig = nil
		inst.sentPrepare = false
		inst.sentCommit = false
		inst.certSent = false
		inst.ccertSent = false
		inst.fastArmed = false
		inst.fastPath = false
		if inst.status != StatusE {
			inst.status = StatusPP
		}
		return inst
	}
	if pp.View == inst.view && pp.Digest != inst.digest {
		n.stats.Rejected++
		n.event("rejected PRE-PREPARE seq=%d: view %d already holds digest %s",
			pp.Seq, inst.view, msg.Short(inst.digest))
		return nil
	}
	return inst
}

func (n *Node) validPrePrepare(pp *msg.PrePrepare) bool {
	if pp == nil || pp.Req == nil || pp.View < 1 || pp.Seq < 1 {
		return false
	}
	// Reached for pre-prepares nested inside a certificate, a P set or an O
	// set as well as for one delivered on its own.
	if pp.Epoch != n.setEpoch || pp.Req.Epoch != n.setEpoch {
		n.stats.ForeignEpoch++
		return false
	}
	if pp.From != msg.LeaderOf(pp.View) {
		n.stats.Rejected++
		n.event("rejected PRE-PREPARE seq=%d: %s is not the leader of view %d", pp.Seq, pp.From, pp.View)
		return false
	}
	if !keys.Verify(pp, pp.Sig) {
		n.badSig("PRE-PREPARE")
		return false
	}
	if pp.Req.Type != msg.OpNoOp {
		if !keys.Verify(pp.Req, pp.Req.Sig) {
			n.badSig("PRE-PREPARE request")
			return false
		}
	}
	if pp.Req.Digest() != pp.Digest {
		n.stats.Rejected++
		n.event("rejected PRE-PREPARE seq=%d: digest mismatch", pp.Seq)
		return false
	}
	return true
}

func (n *Node) handlePrePrepare(pp *msg.PrePrepare) {
	if !n.validPrePrepare(pp) {
		return
	}
	if n.viewChanging || pp.View != n.view || !n.inLiveWindow(pp.Seq) {
		return
	}
	inst := n.instanceFor(pp)
	if inst == nil {
		return
	}
	if pp.Req.Type != msg.OpNoOp {
		n.addPending(pp.Req)
	}
	n.event("PP seq=%d digest=%s req=%s", pp.Seq, msg.Short(pp.Digest), pp.Req.String())
	n.sendPrepare(inst)
}

func (n *Node) sendPrepare(inst *instance) {
	if inst.sentPrepare {
		return
	}
	if n.byz.Crash {
		// A crashed replica logs the pre-prepare but never votes.
		n.event("crash attack: withheld PREPARE for seq=%d", inst.seq)
		return
	}
	pr := &msg.Prepare{Epoch: n.setEpoch, View: inst.view, Seq: inst.seq, Digest: inst.digest, From: n.id}
	if n.threshold {
		pr.QShare, pr.FShare = n.prepareShares(inst.view, inst.seq, inst.digest)
	} else {
		pr.Sig = n.sign(pr)
	}
	inst.sentPrepare = true
	n.retainFastVoteLocked(inst, pr)
	n.send(msg.LeaderOf(inst.view), &msg.Envelope{Kind: msg.KindPrepare, From: n.id, Prepare: pr})
}

// ---------------------------------------------------------------------------
// Prepare and the prepare certificate
// ---------------------------------------------------------------------------

func (n *Node) handlePrepare(pr *msg.Prepare) {
	if pr == nil {
		return
	}
	if !n.validPrepareVote(pr) {
		return
	}
	if n.viewChanging || pr.View != n.view || !n.isLeader() || !n.inLiveWindow(pr.Seq) {
		return
	}
	inst, ok := n.log[pr.Seq]
	if !ok || inst.view != pr.View || inst.digest != pr.Digest {
		n.stats.Rejected++
		return
	}
	inst.prepares[pr.From] = pr
	n.checkPrepareCert(inst)
}

func (n *Node) checkPrepareCert(inst *instance) {
	if !n.isLeader() || inst.certSent || inst.view != n.view {
		return
	}
	if len(inst.prepares) < msg.Quorum {
		return
	}
	if n.byz.Crash {
		// The crashed leader meets the requirement but never announces it and
		// never becomes prepared itself.
		if !inst.crashNoted {
			inst.crashNoted = true
			n.event("crash attack: withheld PREPARE-CERTIFICATE for seq=%d (%d prepares logged)",
				inst.seq, len(inst.prepares))
		}
		return
	}
	if n.fastWait > 0 {
		if len(inst.prepares) >= msg.N {
			// Everybody prepared: one more linear hop and the request is
			// committed, with no commit phase at all.
			n.sendFullPrepareCertLocked(inst)
			return
		}
		// Give the stragglers a moment. The wait is well under the view-change
		// timer, so a fallback costs latency and nothing else.
		n.armFastPathLocked(inst)
		return
	}
	n.sendPrepareCertLocked(inst)
}

// sendPrepareCertLocked announces the ordinary 2f+1 prepare certificate and
// enters the commit phase.
func (n *Node) sendPrepareCertLocked(inst *instance) {
	prepares := quorumOf(inst.prepares)
	cert := &msg.PrepareCert{
		Epoch:  n.setEpoch,
		View:   inst.view,
		Seq:    inst.seq,
		Digest: inst.digest,
		From:   n.id,
	}
	if n.threshold {
		// One combined signature stands in for the 2f+1 votes. A sign attacker
		// among them is dropped share by share, so the certificate can still be
		// built out of the shares that verify -- which is why the collector
		// hands every share it holds to the combiner, not just a quorum's
		// worth.
		cert.ThreshSig = n.combinePrepared(inst.view, inst.seq, inst.digest, allPreparesOf(inst.prepares))
		if cert.ThreshSig == nil {
			return
		}
		n.stats.ThreshCerts++
	} else {
		cert.Prepares = prepares
	}
	cert.Sig = n.sign(cert)
	inst.certSent = true
	n.measureCert(cert)
	n.broadcast(&msg.Envelope{Kind: msg.KindPrepareCert, From: n.id, PrepareCert: cert})
	n.applyPrepared(inst, prepares, cert.ThreshSig)
}

func quorumOf(m map[string]*msg.Prepare) []*msg.Prepare {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]*msg.Prepare, 0, msg.Quorum)
	for _, id := range ids {
		out = append(out, m[id])
		if len(out) == msg.Quorum {
			break
		}
	}
	return out
}

// applyPrepared moves the instance to prepared and votes commit. Exactly one of
// proof and sig is the evidence, depending on whether threshold signatures are
// on; whichever it is has to be kept, because it is what the P set of every
// later VIEW-CHANGE carries.
func (n *Node) applyPrepared(inst *instance, proof []*msg.Prepare, sig []byte) {
	if n.byz.Crash {
		n.event("crash attack: did not become prepared for seq=%d", inst.seq)
		return
	}
	inst.proof = proof
	inst.proofSig = sig
	if inst.status < StatusP {
		inst.status = StatusP
	}
	// Remember what was prepared, and in which view, independently of the
	// live status: a later new view re-proposes this slot and puts the status
	// back to PP, but this certificate has to keep appearing in the P set of
	// every VIEW-CHANGE this replica sends from now on. Dropping it is how a
	// second view change loses work the first one had already agreed on.
	if inst.view >= inst.preparedView {
		inst.preparedView = inst.view
		inst.preparedDigest = inst.digest
		inst.preparedPrePrep = inst.prePrep
		inst.preparedProof = proof
		inst.preparedSig = sig
	}
	if inst.sentCommit {
		return
	}
	cm := &msg.Commit{Epoch: n.setEpoch, View: inst.view, Seq: inst.seq, Digest: inst.digest, From: n.id}
	if n.threshold {
		cm.QShare = n.commitShare(inst.view, inst.seq, inst.digest)
	} else {
		cm.Sig = n.sign(cm)
	}
	inst.sentCommit = true
	n.send(msg.LeaderOf(inst.view), &msg.Envelope{Kind: msg.KindCommit, From: n.id, Commit: cm})
	// The collector counts its own commit locally.
	if n.isLeader() {
		inst.commits[n.id] = cm
		n.checkCommitCert(inst)
	}
}

func (n *Node) handlePrepareCert(cert *msg.PrepareCert) {
	if cert == nil {
		return
	}
	if cert.From != msg.LeaderOf(cert.View) {
		n.stats.Rejected++
		return
	}
	if !keys.Verify(cert, cert.Sig) {
		n.badSig("PREPARE-CERT")
		return
	}
	if n.viewChanging || cert.View != n.view || !n.inLiveWindow(cert.Seq) {
		return
	}
	if !n.validPrepareProof(cert.View, cert.Seq, cert.Digest, cert.Prepares, cert.ThreshSig) {
		return
	}
	inst, ok := n.log[cert.Seq]
	if !ok || inst.view != cert.View || inst.digest != cert.Digest {
		// A vote certificate does not supply a request or assign a log slot.
		n.stats.Rejected++
		n.event("rejected PREPARE-CERT seq=%d: no matching local PRE-PREPARE", cert.Seq)
		return
	}
	n.applyPrepared(inst, cert.Prepares, cert.ThreshSig)
}

// validPrepareProof checks the evidence that a quorum prepared: either one
// combined threshold signature over the prepare statement, or the 2f+1
// individual votes. A replica accepts whichever it is sent, so a set can be run
// either way and a certificate built under one rule is still readable under the
// other.
//
// The n-of-n signature over the all-prepared statement counts too, because it
// is strictly the stronger claim: it says all 3f+1 prepared, and a quorum is
// 2f+1 of them. That is what a replica which committed on the fast path holds
// as its proof, and it is what the P set of its VIEW-CHANGE carries. The two
// keys sign different statements (msg.AllPreparedStatement), so neither
// signature can stand in for the other by accident.
func (n *Node) validPrepareProof(view, seq int, digest string, prepares []*msg.Prepare, sig []byte) bool {
	if sig != nil {
		if !n.verifyPreparedSig(view, seq, digest, sig) && !n.verifyFullSig(view, seq, digest, sig) {
			n.stats.InvalidSigs++
			n.event("rejected certificate seq=%d: the threshold signature does not verify", seq)
			return false
		}
		return true
	}
	if len(prepares) < msg.Quorum {
		n.stats.Rejected++
		n.event("rejected certificate seq=%d: only %d prepares", seq, len(prepares))
		return false
	}
	seen := map[string]bool{}
	for _, pr := range prepares {
		if pr != nil && pr.Epoch != n.setEpoch {
			n.stats.ForeignEpoch++
			return false
		}
		if pr == nil || !msg.IsReplica(pr.From) || pr.View != view || pr.Seq != seq || pr.Digest != digest {
			n.stats.Rejected++
			return false
		}
		if seen[pr.From] {
			n.stats.Rejected++
			return false
		}
		if !keys.Verify(pr, pr.Sig) {
			n.badSig("PREPARE inside certificate")
			return false
		}
		seen[pr.From] = true
	}
	return true
}

// ---------------------------------------------------------------------------
// Commit and the commit certificate
// ---------------------------------------------------------------------------

func (n *Node) handleCommit(cm *msg.Commit) {
	if cm == nil {
		return
	}
	if !n.validCommitVote(cm) {
		return
	}
	if n.viewChanging || cm.View != n.view || !n.isLeader() || !n.inLiveWindow(cm.Seq) {
		return
	}
	inst, ok := n.log[cm.Seq]
	if !ok || inst.view != cm.View || inst.digest != cm.Digest {
		n.stats.Rejected++
		return
	}
	inst.commits[cm.From] = cm
	n.checkCommitCert(inst)
}

func (n *Node) checkCommitCert(inst *instance) {
	if !n.isLeader() || inst.ccertSent || inst.view != n.view || n.byz.Crash {
		return
	}
	if len(inst.commits) < msg.Quorum {
		return
	}
	ids := make([]string, 0, len(inst.commits))
	for id := range inst.commits {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	commits := make([]*msg.Commit, 0, msg.Quorum)
	for _, id := range ids {
		commits = append(commits, inst.commits[id])
		if len(commits) == msg.Quorum {
			break
		}
	}
	cert := &msg.CommitCert{
		Epoch:  n.setEpoch,
		View:   inst.view,
		Seq:    inst.seq,
		Digest: inst.digest,
		From:   n.id,
	}
	if n.threshold {
		all := make([]*msg.Commit, 0, len(inst.commits))
		for _, id := range ids {
			all = append(all, inst.commits[id])
		}
		cert.ThreshSig = n.combineCommitted(inst.view, inst.seq, inst.digest, all)
		if cert.ThreshSig == nil {
			return
		}
		n.stats.ThreshCerts++
	} else {
		cert.Commits = commits
	}
	cert.Sig = n.sign(cert)
	inst.ccertSent = true
	n.measureCert(cert)
	n.broadcast(&msg.Envelope{Kind: msg.KindCommitCert, From: n.id, CommitCert: cert})
	n.applyCommitted(inst)
}

func (n *Node) handleCommitCert(cert *msg.CommitCert) {
	if cert == nil {
		return
	}
	if cert.From != msg.LeaderOf(cert.View) {
		n.stats.Rejected++
		return
	}
	if !keys.Verify(cert, cert.Sig) {
		n.badSig("COMMIT-CERT")
		return
	}
	if n.viewChanging || cert.View != n.view || !n.inLiveWindow(cert.Seq) {
		return
	}
	if cert.ThreshSig != nil {
		if !n.verifyCommittedSig(cert.View, cert.Seq, cert.Digest, cert.ThreshSig) {
			n.stats.InvalidSigs++
			n.event("rejected COMMIT-CERT seq=%d: the threshold signature does not verify", cert.Seq)
			return
		}
		inst, ok := n.log[cert.Seq]
		if !ok || inst.view != cert.View || inst.digest != cert.Digest ||
			(len(inst.proof) < msg.Quorum && inst.proofSig == nil) {
			n.stats.Rejected++
			return
		}
		n.applyCommitted(inst)
		return
	}
	if len(cert.Commits) < msg.Quorum {
		n.stats.Rejected++
		return
	}
	seen := map[string]bool{}
	for _, cm := range cert.Commits {
		if cm != nil && cm.Epoch != n.setEpoch {
			n.stats.ForeignEpoch++
			return
		}
		if cm == nil || !msg.IsReplica(cm.From) || cm.View != cert.View || cm.Seq != cert.Seq || cm.Digest != cert.Digest || seen[cm.From] {
			n.stats.Rejected++
			return
		}
		if !keys.Verify(cm, cm.Sig) {
			n.badSig("COMMIT inside certificate")
			return
		}
		seen[cm.From] = true
	}
	inst, ok := n.log[cert.Seq]
	if !ok || inst.view != cert.View || inst.digest != cert.Digest ||
		(len(inst.proof) < msg.Quorum && inst.proofSig == nil) {
		n.stats.Rejected++
		return
	}
	n.applyCommitted(inst)
}

func (n *Node) applyCommitted(inst *instance) {
	if n.byz.Crash {
		return
	}
	if inst.status < StatusC {
		inst.status = StatusC
		if inst.fastPath {
			n.stats.FastPathCommits++
		} else {
			n.stats.SlowPathCommits++
		}
	}
	n.tryExecute()
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

// tryExecute runs every committed instance whose predecessors have all run.
func (n *Node) tryExecute() {
	for {
		inst, ok := n.log[n.lastExec+1]
		if !ok || inst.status < StatusC {
			n.assignPendingLocked()
			return
		}
		n.lastExec++
		n.execute(inst)
		n.maybeCheckpointLocked()
	}
}

func (n *Node) execute(inst *instance) {
	inst.status = StatusE
	req := inst.req
	if req == nil || req.Type == msg.OpNoOp {
		n.event("executed seq=%d no-op", inst.seq)
		return
	}
	d := inst.digest
	if res, ok := n.cachedResultLocked(req, d); ok {
		// Exactly once: the same request landed at a second sequence number.
		n.event("seq=%d is a duplicate of an executed request; not re-executed", inst.seq)
		n.removePending(d)
		n.sendReply(res, false)
		return
	}
	if ts, ok := n.lastTS[req.Client]; ok && req.Timestamp < ts {
		n.event("seq=%d carries a stale timestamp for %s; not executed", inst.seq, req.Client)
		// The client has moved on, so nobody is waiting for this reply -- but
		// the request has to leave the pending set all the same. Leaving it
		// there keeps the view-change timer running for a request that can
		// never be executed, which is an endless supply of view changes.
		n.removePending(d)
		return
	}
	res := execResult{client: req.Client, timestamp: req.Timestamp}
	switch req.Type {
	case msg.OpTransfer:
		if n.balances[req.Sender] >= req.Amount && req.Amount >= 0 {
			n.balances[req.Sender] -= req.Amount
			n.balances[req.Receiver] += req.Amount
			res.result = "SUCCESS"
		} else {
			res.result = "FAILED (insufficient balance)"
		}
		res.balance = n.balances[req.Sender]
	case msg.OpRead:
		res.result = "SUCCESS"
		res.balance = n.balances[req.Sender]
	default:
		res = n.executeSmallBank(req)
	}
	n.applied[d] = res
	n.lastTS[req.Client] = req.Timestamp
	n.lastReply[req.Client] = res
	n.stats.Executed++
	n.event("executed seq=%d %s -> %s balance(%s)=%d", inst.seq, req.String(), res.result, req.Sender, res.balance)
	n.awaitingViewProgress = false
	n.removePending(d)
	n.sendReply(res, false)
}

// ---------------------------------------------------------------------------
// View change
// ---------------------------------------------------------------------------

func (n *Node) armTimerLocked() {
	if n.timer != nil || n.byz.Crash || !n.alive {
		return
	}
	// PBFT 4.4 assigns the ordinary request timer to backups. The primary
	// can still join via f+1 peer VIEW-CHANGEs and use the round/progress
	// timers from 4.5.2 after view change has started.
	if !n.viewChanging && !n.awaitingViewProgress && n.isLeader() {
		return
	}
	if len(n.pending) == 0 && !n.viewChanging && !n.awaitingViewProgress {
		return
	}
	// A view-change round gets a timer only after a quorum has joined it.
	// With fewer replicas, advancing targets on a local timer prevents the
	// surviving replicas from ever gathering in the same view.
	if n.viewChanging && len(n.vcMsgs[n.vcTarget]) < msg.Quorum {
		return
	}
	n.timerGen++
	gen := n.timerGen
	epoch := n.epoch
	d := backedOffTimeout(n.baseTO, n.consecutive)
	n.timer = time.AfterFunc(d, func() { n.onTimeout(epoch, gen) })
}

func (n *Node) stopTimerLocked() {
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	n.timerGen++
}

func (n *Node) onTimeout(epoch, gen int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.epoch != epoch || n.timerGen != gen || !n.alive {
		return
	}
	n.timer = nil
	if !n.viewChanging && !n.awaitingViewProgress && n.isLeader() {
		return
	}
	target := n.view + 1
	if n.viewChanging && n.vcTarget >= target {
		target = n.vcTarget + 1
	}
	if len(n.pending) == 0 && !n.viewChanging && !n.awaitingViewProgress {
		return
	}
	// A quorum-paced round (or a newly installed view that made no progress)
	// exhausted its interval. Joining someone else's target alone does not
	// double the timeout.
	if n.viewChanging || n.consecutive > 0 || len(n.newViews) > 0 {
		n.consecutive++
	}
	n.event("timer expired with %d pending request(s); moving towards view %d", len(n.pending), target)
	n.beginViewChange(target)
}

// preparedSetLocked collects the P set carried by a view-change message:
// everything the replica prepared *above* minS. Entries at or below the latest
// stable checkpoint are covered by the certificate that travels with it, which
// is the whole point of carrying one.
func (n *Node) preparedSetLocked(minS int) []*msg.Prepared {
	seqs := make([]int, 0, len(n.log))
	for s := range n.log {
		seqs = append(seqs, s)
	}
	sort.Ints(seqs)
	var out []*msg.Prepared
	for _, s := range seqs {
		if s <= minS {
			continue
		}
		inst := n.log[s]
		// The entry comes from what was prepared, not from the live status:
		// see the comment on instance.preparedView.
		if inst.preparedPrePrep == nil {
			continue
		}
		if len(inst.preparedProof) < msg.Quorum && inst.preparedSig == nil {
			continue
		}
		out = append(out, &msg.Prepared{
			Seq:       inst.seq,
			View:      inst.preparedView,
			Digest:    inst.preparedDigest,
			PrePrep:   inst.preparedPrePrep,
			Prepares:  inst.preparedProof,
			ThreshSig: inst.preparedSig,
		})
	}
	return out
}

func (n *Node) beginViewChange(target int) {
	if n.byz.Crash {
		// A crashed replica does nothing that would advance the protocol.
		return
	}
	if target <= n.view || target <= n.vcTarget {
		return
	}
	n.vcTarget = target
	n.viewChanging = true
	n.awaitingViewProgress = false
	n.vcRounds = append(n.vcRounds, target)
	minS, minSDig, C := n.stableCertLocked()
	vc := &msg.ViewChange{
		Epoch: n.setEpoch, NewView: target,
		MinS: minS, MinSDigst: minSDig, C: C,
		P: n.preparedSetLocked(minS), FastP: n.fastPreparedSetLocked(minS), From: n.id,
	}
	vc.Sig = n.sign(vc)
	n.stats.ViewChangesSent++
	if n.checkpointingLocked() {
		n.event("VIEW-CHANGE to view %d with min-s=%d and %d prepared certificate(s)",
			target, minS, len(vc.P))
	} else {
		n.event("VIEW-CHANGE to view %d with %d prepared certificate(s)", target, len(vc.P))
	}
	n.broadcast(&msg.Envelope{Kind: msg.KindViewChange, From: n.id, ViewChange: vc})
	n.recordViewChange(vc)
	n.stopTimerLocked()
	n.armTimerLocked()
	n.maybeSendNewView(target)
}

func (n *Node) recordViewChange(vc *msg.ViewChange) {
	m, ok := n.vcMsgs[vc.NewView]
	if !ok {
		m = map[string]*msg.ViewChange{}
		n.vcMsgs[vc.NewView] = m
	}
	m[vc.From] = vc
}

func (n *Node) validViewChange(vc *msg.ViewChange) bool {
	if vc == nil || !msg.IsReplica(vc.From) || vc.NewView < 2 || vc.MinS < 0 {
		return false
	}
	if vc.Epoch != n.setEpoch {
		n.stats.ForeignEpoch++
		return false
	}
	if !keys.Verify(vc, vc.Sig) {
		n.badSig("VIEW-CHANGE")
		return false
	}
	// min-s is only worth what its certificate proves, and the P set is only
	// allowed to omit what min-s covers.
	if !n.validCheckpointCert(vc.MinS, vc.MinSDigst, vc.C) {
		return false
	}
	seenSeq := map[int]bool{}
	for _, p := range vc.P {
		if p == nil || p.PrePrep == nil {
			n.stats.Rejected++
			return false
		}
		if p.Seq <= vc.MinS || p.View >= vc.NewView || seenSeq[p.Seq] {
			n.stats.Rejected++
			n.event("rejected VIEW-CHANGE from %s: P entry at seq=%d is below min-s=%d",
				vc.From, p.Seq, vc.MinS)
			return false
		}
		if p.PrePrep.Seq != p.Seq || p.PrePrep.Digest != p.Digest || p.PrePrep.View != p.View {
			n.stats.Rejected++
			return false
		}
		if !n.validPrePrepare(p.PrePrep) {
			return false
		}
		if !n.validPrepareProof(p.View, p.Seq, p.Digest, p.Prepares, p.ThreshSig) {
			return false
		}
		seenSeq[p.Seq] = true
	}
	return n.validFastPreparedSet(vc)
}

func (n *Node) handleViewChange(vc *msg.ViewChange) {
	if !n.validViewChange(vc) {
		return
	}
	if vc.NewView <= n.view {
		return
	}
	n.recordViewChange(vc)
	n.adoptCertLocked(vc.MinS, vc.C)
	if n.checkpointingLocked() {
		n.event("received VIEW-CHANGE for view %d from %s (min-s=%d)", vc.NewView, vc.From, vc.MinS)
	} else {
		n.event("received VIEW-CHANGE for view %d from %s", vc.NewView, vc.From)
	}

	// PBFT liveness rule: on f+1 view-change messages for views above our own,
	// join the smallest of them even if our own timer has not expired.
	if !n.byz.Crash {
		bySender := map[string]int{}
		for v, m := range n.vcMsgs {
			if v <= n.view || v <= n.vcTarget {
				continue
			}
			for sender := range m {
				if sender != n.id && v > bySender[sender] {
					bySender[sender] = v
				}
			}
		}
		if len(bySender) >= msg.WeakQuorum {
			best := 0
			for _, v := range bySender {
				if best == 0 || v < best {
					best = v
				}
			}
			n.event("f+1 view-change messages seen for view %d; joining", best)
			n.beginViewChange(best)
		}
	}
	n.armTimerLocked()
	n.maybeSendNewView(vc.NewView)
}

func (n *Node) maybeSendNewView(view int) {
	if msg.LeaderOf(view) != n.id || n.newViewSent[view] || view <= n.view || view < n.vcTarget {
		return
	}
	if len(n.vcMsgs[view]) < msg.Quorum {
		return
	}
	if n.byz.Crash {
		n.event("crash attack: withheld NEW-VIEW for view %d (%d view-change messages logged)",
			view, len(n.vcMsgs[view]))
		n.newViewSent[view] = true
		return
	}
	froms := make([]string, 0, len(n.vcMsgs[view]))
	for id := range n.vcMsgs[view] {
		froms = append(froms, id)
	}
	sort.Strings(froms)
	if len(froms) > msg.Quorum {
		froms = froms[:msg.Quorum]
	}
	// Always include our own view-change message if we have one.
	if _, ok := n.vcMsgs[view][n.id]; ok {
		has := false
		for _, f := range froms {
			if f == n.id {
				has = true
			}
		}
		if !has {
			froms[len(froms)-1] = n.id
		}
	}
	V := make([]*msg.ViewChange, 0, len(froms))
	for _, f := range froms {
		V = append(V, n.vcMsgs[view][f])
	}
	O := buildO(n.setEpoch, view, V, n.id, n.sign)
	nv := &msg.NewView{Epoch: n.setEpoch, View: view, V: V, O: O, From: n.id}
	nv.Sig = n.sign(nv)
	n.newViewSent[view] = true
	n.stats.NewViewsSent++
	n.event("NEW-VIEW %d with %d view-change message(s) and %d pre-prepare(s)", view, len(V), len(O))
	n.broadcast(&msg.Envelope{Kind: msg.KindNewView, From: n.id, NewView: nv})
	n.enterNewView(nv)
}

// buildO reconstructs the O set of a new-view message: for every sequence
// number from min-s+1 to the highest prepared one, the request from the P-set
// entry with the highest view, or a no-op when nothing was prepared there.
// min-s is the highest stable checkpoint any view-change in V proves, and it is
// 0 -- so O starts at 1, PBFT's un-checkpointed case -- whenever no replica has
// a stable checkpoint yet.
func buildO(epoch, view int, V []*msg.ViewChange, from string, sign func(msg.Signable) []byte) []*msg.PrePrepare {
	best := map[int]*msg.Prepared{}
	minS, maxS := minSOf(V), 0
	for _, vc := range V {
		for _, p := range vc.P {
			cur, ok := best[p.Seq]
			if !ok || p.View > cur.View {
				best[p.Seq] = p
			}
		}
	}
	best = mergeFastCandidates(V, best)
	for s := range best {
		if s > maxS {
			maxS = s
		}
	}
	if maxS < minS {
		maxS = minS
	}
	var O []*msg.PrePrepare
	for s := minS + 1; s <= maxS; s++ {
		var pp *msg.PrePrepare
		if p, ok := best[s]; ok {
			pp = &msg.PrePrepare{Epoch: epoch, View: view, Seq: s, Digest: p.Digest, Req: p.PrePrep.Req, From: from}
		} else {
			noop := msg.NoOpRequest(epoch)
			pp = &msg.PrePrepare{Epoch: epoch, View: view, Seq: s, Digest: noop.Digest(), Req: noop, From: from}
		}
		pp.Sig = sign(pp)
		O = append(O, pp)
	}
	return O
}

// minSOf is the new view's min-s: the highest stable checkpoint proved by any
// view-change message in V.
func minSOf(V []*msg.ViewChange) int {
	minS := 0
	for _, vc := range V {
		if vc != nil && vc.MinS > minS {
			minS = vc.MinS
		}
	}
	return minS
}

func (n *Node) handleNewView(nv *msg.NewView) {
	if nv == nil {
		return
	}
	if nv.From != msg.LeaderOf(nv.View) {
		n.stats.Rejected++
		return
	}
	if !keys.Verify(nv, nv.Sig) {
		n.badSig("NEW-VIEW")
		return
	}
	if nv.View <= n.view || nv.View < n.vcTarget {
		return
	}
	if len(nv.V) < msg.Quorum {
		n.stats.Rejected++
		n.event("rejected NEW-VIEW %d: only %d view-change messages", nv.View, len(nv.V))
		return
	}
	seen := map[string]bool{}
	for _, vc := range nv.V {
		if vc == nil || vc.NewView != nv.View || seen[vc.From] {
			n.stats.Rejected++
			return
		}
		if !n.validViewChange(vc) {
			return
		}
		seen[vc.From] = true
	}
	// Re-derive O and compare it with the one the new leader proposed.
	want := buildO(n.setEpoch, nv.View, nv.V, nv.From, func(msg.Signable) []byte { return nil })
	if len(want) != len(nv.O) {
		n.stats.Rejected++
		n.event("rejected NEW-VIEW %d: O has %d entries, expected %d", nv.View, len(nv.O), len(want))
		return
	}
	for i := range want {
		if nv.O[i] == nil || nv.O[i].View != nv.View || want[i].Seq != nv.O[i].Seq || want[i].Digest != nv.O[i].Digest {
			n.stats.Rejected++
			n.event("rejected NEW-VIEW %d: O entry %d does not match", nv.View, i)
			return
		}
		if !n.validPrePrepare(nv.O[i]) {
			return
		}
	}
	n.enterNewView(nv)
}

func (n *Node) enterNewView(nv *msg.NewView) {
	n.view = nv.View
	n.awaitingViewProgress = true
	n.equivNextBase = 0
	// Suppress fresh assignments while checkpoint installation and O replay
	// establish the recovered sequence range.
	n.viewChanging = true
	n.recoverySlots = map[int]bool{}
	for _, pp := range nv.O {
		n.recoverySlots[pp.Seq] = true
	}
	n.vcTarget = 0
	n.assigned = map[string]int{}
	if n.id == nv.From {
		for _, pp := range nv.O {
			if pp.Req.Type != msg.OpNoOp {
				n.assigned[pp.Digest] = pp.Seq
			}
		}
	}
	n.newViews = append(n.newViews, nv)
	// n.consecutive is deliberately *not* cleared here. Installing a view is
	// not evidence that the timeout is long enough; catching up is, so
	// removePending() clears it when the pending set empties.
	//
	// The checkpoint certificates in V are adopted first. O starts above min-s,
	// so a replica whose own execution point is below min-s would otherwise
	// have a hole it can never fill: the requests between its execution point
	// and min-s are in nobody's O set. Adopting the certificates makes the
	// replica see 2f+1 matching checkpoints ahead of itself and fetch the state
	// behind them, which is exactly the case checkpointing exists for.
	minS := minSOf(nv.V)
	for _, vc := range nv.V {
		if vc != nil {
			n.adoptCertLocked(vc.MinS, vc.C)
		}
	}
	maxS := minS
	for _, pp := range nv.O {
		if pp.Seq > maxS {
			maxS = pp.Seq
		}
	}
	n.seqCounter = maxS
	if n.lastExec > n.seqCounter {
		n.seqCounter = n.lastExec
	}
	if n.checkpointingLocked() {
		n.event("entered view %d (leader %s), min-s=%d, replaying %d pre-prepare(s)",
			nv.View, nv.From, minS, len(nv.O))
	} else {
		n.event("entered view %d (leader %s), replaying %d pre-prepare(s)",
			nv.View, nv.From, len(nv.O))
	}
	inO := map[string]bool{}
	for _, pp := range nv.O {
		inO[pp.Digest] = true
		inst := n.instanceFor(pp)
		if inst == nil {
			continue
		}
		if pp.Req != nil && pp.Req.Type != msg.OpNoOp {
			n.addPending(pp.Req)
		}
		if n.id == nv.From {
			n.adoptOwnPrePrepare(pp)
		} else {
			n.sendPrepare(inst)
		}
	}
	n.viewChanging = false
	if n.id == nv.From {
		// The new leader orders whatever it already knows about and that the
		// O set did not cover.
		for _, d := range append([]string{}, n.pendingOrder...) {
			if inO[d] {
				continue
			}
			if p, ok := n.pending[d]; ok {
				n.leaderAssign(p.req)
			}
		}
	} else {
		// Help the new leader: forward the requests we are still waiting for.
		for _, d := range n.pendingOrder {
			if inO[d] {
				continue
			}
			if p, ok := n.pending[d]; ok {
				n.send(nv.From, &msg.Envelope{Kind: msg.KindRequest, From: n.id, Request: p.req})
			}
		}
	}
	n.tryExecute()
	n.stopTimerLocked()
	n.armTimerLocked()
}
