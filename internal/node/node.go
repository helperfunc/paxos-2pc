// Package node implements a Stable-Leader (Multi-)Paxos replica running the
// banking state machine.
//
// A replica is a mutex-guarded state machine. Every inbound protocol message
// and every timer expiry takes n.mu, mutates the state and pushes outbound
// messages into the transport, which never blocks. There is therefore exactly
// one writer of the replica state at a time, and "go test -race" is clean.
package node

import (
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/transport"
)

// Instance is one Paxos instance, i.e. one sequence number in the replicated
// log.
type Instance struct {
	Seq       int
	AcceptB   msg.Ballot // ballot under which the value was accepted
	Req       msg.Request
	Accepted  bool
	Committed bool
	Executed  bool
	Result    string
	votes     map[string]bool // leader side: who sent ACCEPTED for this ballot
}

// Status renders the instance as one of the PrintStatus labels.
func (i *Instance) Status() string {
	switch {
	case i == nil:
		return msg.StatusNone
	case i.Executed:
		return msg.StatusExecuted
	case i.Committed:
		return msg.StatusCommitted
	case i.Accepted:
		return msg.StatusAccepted
	}
	return msg.StatusNone
}

type pendingReq struct {
	req     msg.Request
	arrival uint64
}

// Config parameterises a replica.
type Config struct {
	ID      string   // "n1".."n5"
	Peers   []string // every node id, including ID
	Clients []string // client names, e.g. A..J
	Verbose bool

	InitialBalance int

	Tick            time.Duration // granularity of the internal timer loop
	ElectionTimeout time.Duration // t: election timer while a request is pending
	PrepareQuiet    time.Duration // tp: do not propose if a PREPARE was seen this recently
	Retransmit      time.Duration // leader re-sends ACCEPT/COMMIT this often
	SyncEvery       time.Duration // catch-up probe interval

	// CheckpointPeriod is how many executed requests separate two checkpoints
	// (spec bonus 1). Checkpointing is a bonus feature and is off unless it is
	// asked for, so the zero value - like any negative value - disables it: a
	// replica configured that way never sends a CHECKPOINT, and so never sends
	// or receives a state transfer either.
	CheckpointPeriod int
}

// Defaults fills in the tuned timer values for any field left at zero.
func (c *Config) Defaults() {
	if c.Tick == 0 {
		c.Tick = 20 * time.Millisecond
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 300 * time.Millisecond
	}
	if c.PrepareQuiet == 0 {
		c.PrepareQuiet = 150 * time.Millisecond
	}
	if c.Retransmit == 0 {
		c.Retransmit = 200 * time.Millisecond
	}
	if c.SyncEvery == 0 {
		c.SyncEvery = 500 * time.Millisecond
	}
	if c.InitialBalance == 0 {
		c.InitialBalance = 10
	}
}

// Node is a single replica.
type Node struct {
	cfg    Config
	id     string
	idx    int
	all    []string
	quorum int
	tr     transport.Transport
	rng    *rand.Rand

	mu sync.Mutex

	live bool

	// Paxos state.
	promised msg.Ballot // highest ballot promised; nothing lower is accepted
	view     msg.Ballot // ballot of the view we currently follow
	leader   string     // node id of the leader of view, "" if unknown
	isLeader bool

	log      map[int]*Instance
	maxSeq   int
	nextSeq  int // leader: next sequence number to hand out
	lastExec int

	// Election state.
	electing      bool
	electB        msg.Ballot
	acks          map[string]ackInfo
	electStart    time.Time
	electDeadline time.Time // once a promise quorum is in, wait briefly for the rest
	lastPrepare   time.Time
	bufPrepare    []msg.Envelope
	attempts      int

	// Request bookkeeping.
	pending    map[string]*pendingReq
	arrivalCnt uint64
	lastRep    map[string]msg.Envelope // exactly-once table: client -> last REPLY
	// older holds, per client, the replies of requests older than lastRep
	// that the client has not acknowledged yet, and floor is the client's
	// acknowledged floor: every timestamp below it has been answered. See
	// replies.go.
	older map[string]map[int64]msg.Envelope
	floor map[string]int64

	// Application state.
	balances map[string]int

	// Checkpointing (spec bonus 1). Only the latest checkpoint is protocol
	// state; chkHistory is a compact record of the earlier ones so that
	// PrintCheckpoints can show how the run progressed.
	chkSeq       int
	chkDigest    string
	chkHistory   []msg.CheckpointRecord
	wantState    int  // a state transfer up to this sequence number is outstanding
	stateRepair  bool // it is repairing state that failed a digest check
	lastStateReq time.Time

	// Timers.
	timerRunning bool
	timerRequest string // pending request whose completion restarts strategy 2
	deadline     time.Time
	stalled      bool // the election timer has expired while work is outstanding
	lastRetx     time.Time
	lastSync     time.Time

	views  []msg.ViewRecord
	curSet int

	stop chan struct{}
	wg   sync.WaitGroup
}

// New builds a replica. Call SetTransport and Start before use.
func New(cfg Config) *Node {
	cfg.Defaults()
	n := &Node{
		cfg:      cfg,
		id:       cfg.ID,
		idx:      msg.NodeIndex(cfg.ID),
		all:      append([]string(nil), cfg.Peers...),
		tr:       nopTransport{},
		rng:      rand.New(rand.NewSource(time.Now().UnixNano() + int64(msg.NodeIndex(cfg.ID))*7919)),
		live:     true,
		log:      make(map[int]*Instance),
		nextSeq:  1,
		pending:  make(map[string]*pendingReq),
		lastRep:  make(map[string]msg.Envelope),
		older:    make(map[string]map[int64]msg.Envelope),
		floor:    make(map[string]int64),
		balances: make(map[string]int),
		acks:     make(map[string]ackInfo),
		stop:     make(chan struct{}),
	}
	sort.Strings(n.all)
	n.quorum = len(n.all)/2 + 1
	for _, c := range cfg.Clients {
		n.balances[c] = cfg.InitialBalance
	}
	return n
}

type nopTransport struct{}

func (nopTransport) Send(string, msg.Envelope) {}
func (nopTransport) Close() error              { return nil }

// SetTransport installs the send side of the network.
func (n *Node) SetTransport(t transport.Transport) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.tr = t
}

// ID returns the replica's node id.
func (n *Node) ID() string { return n.id }

// Start launches the internal timer loop.
func (n *Node) Start() {
	n.wg.Add(1)
	go n.loop()
}

// Stop shuts the replica down.
func (n *Node) Stop() {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	n.wg.Wait()
}

func (n *Node) loop() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case now := <-t.C:
			n.tick(now)
		}
	}
}

func (n *Node) tick(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.live {
		return
	}
	// Finish an election whose promise quorum has been collected.
	if n.electing && !n.electDeadline.IsZero() && !now.Before(n.electDeadline) {
		n.becomeLeader()
	}
	// Election timer (spec strategy 2).
	if n.timerRunning && !now.Before(n.deadline) {
		n.onTimerExpired(now)
	}
	// Leader retransmission of uncommitted ACCEPTs and of recent COMMITs.
	if n.isLeader && now.Sub(n.lastRetx) >= n.cfg.Retransmit {
		n.lastRetx = now
		n.retransmit()
	}
	// Catch-up probe plus re-relay of pending requests to the leader.
	if now.Sub(n.lastSync) >= n.cfg.SyncEvery {
		n.lastSync = now
		n.sendSync()
		n.relayPending()
		// Re-ask for an outstanding state transfer: the node we asked may
		// have died, and any node that has the state can answer.
		if n.wantState > 0 {
			n.retryState(now)
		}
	}
}

func (n *Node) vlog(format string, a ...any) {
	if n.cfg.Verbose {
		log.Printf("[%s] "+format, append([]any{n.id}, a...)...)
	}
}

func (n *Node) send(to string, e msg.Envelope) {
	if !n.live {
		return
	}
	e.From = n.id
	n.tr.Send(to, e)
}

func (n *Node) broadcast(e msg.Envelope) {
	for _, p := range n.all {
		if p != n.id {
			n.send(p, e)
		}
	}
}

// ---------------------------------------------------------------- control API

// SetLive connects or disconnects the replica. A disconnected replica keeps
// running but drops every inbound and outbound message and stops its timers.
// On reconnect it resumes as a backup and asks its peers for anything it
// missed.
func (n *Node) SetLive(live bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.live == live {
		return
	}
	n.live = live
	if !live {
		n.vlog("disconnected")
		n.timerRunning = false
		n.timerRequest = ""
		n.deadline = time.Time{}
		n.electing = false
		n.electDeadline = time.Time{}
		n.bufPrepare = nil
		return
	}
	n.vlog("reconnected")
	// Resume as a backup: never assume we are still the leader.
	n.isLeader = false
	n.electing = false
	n.leader = ""
	n.stalled = false
	n.attempts = 0
	n.bufPrepare = nil
	n.timerRunning = false
	n.updateTimer(time.Now())
	n.sendSync()
}

// Live reports the connection state.
func (n *Node) Live() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.live
}

// BeginSet tags subsequent new-view records with the given test-set number.
func (n *Node) BeginSet(set int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.curSet = set
}

// Status returns a control-plane snapshot.
func (n *Node) Status() msg.NodeStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	db := make(map[string]int, len(n.balances))
	for k, v := range n.balances {
		db[k] = v
	}
	return msg.NodeStatus{
		ID: n.id, Live: n.live, IsLeader: n.isLeader, Leader: n.leader,
		Ballot: n.view, Promised: n.promised, LastExec: n.lastExec,
		MaxSeq: n.maxSeq, Pending: len(n.pending), Checkpoint: n.chkSeq,
		Balances: db,
	}
}

// DB returns a copy of the datastore.
func (n *Node) DB() map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	db := make(map[string]int, len(n.balances))
	for k, v := range n.balances {
		db[k] = v
	}
	return db
}

// Log returns the replica's Paxos log, one line per sequence number.
func (n *Node) Log() []msg.LogLine {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]msg.LogLine, 0, len(n.log))
	for _, inst := range n.log {
		out = append(out, msg.LogLine{
			Seq: inst.Seq, Ballot: inst.AcceptB, Req: inst.Req,
			Status: inst.Status(), Result: inst.Result,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// SeqStatus returns the A/C/E/X label for one sequence number. A sequence
// number a checkpoint has covered reports E: the instance itself has been
// discarded, but its execution is reflected in the checkpointed state.
func (n *Node) SeqStatus(seq int) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if seq <= n.chkSeq {
		return msg.StatusExecuted
	}
	return n.log[seq].Status()
}

// Views returns every new-view message this replica sent or accepted.
func (n *Node) Views() []msg.ViewRecord {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]msg.ViewRecord(nil), n.views...)
}

// ackInfo is what one promise contributed to an election: the sender's
// AcceptLog - which holds nothing at or below its own checkpoint - and the
// sequence number of that checkpoint.
type ackInfo struct {
	entries []msg.LogEntry
	chk     int
}

// ------------------------------------------------------------------- helpers

func (n *Node) electionTimeout() time.Duration {
	backoff := time.Duration(minInt(n.attempts, 8)) * 100 * time.Millisecond
	jitter := time.Duration(n.rng.Int63n(int64(200 * time.Millisecond)))
	return n.cfg.ElectionTimeout + backoff + jitter
}

// updateTimer implements strategy 2: keep timing the same request until it
// finishes, then start a fresh timeout for the oldest remaining request.
func (n *Node) updateTimer(now time.Time) {
	if len(n.pending) == 0 {
		n.timerRunning = false
		n.timerRequest = ""
		n.deadline = time.Time{}
		n.stalled = false
		n.attempts = 0
		return
	}
	if _, waiting := n.pending[n.timerRequest]; n.timerRunning && waiting {
		return
	}
	var oldest *pendingReq
	for key, p := range n.pending {
		if oldest == nil || p.arrival < oldest.arrival {
			oldest = p
			n.timerRequest = key
		}
	}
	n.timerRunning = true
	n.stalled = false
	n.attempts = 0
	n.deadline = now.Add(n.electionTimeout())
}

func (n *Node) acceptLog() []msg.LogEntry {
	out := make([]msg.LogEntry, 0, len(n.log))
	for _, inst := range n.log {
		if inst.Accepted || inst.Committed {
			out = append(out, msg.LogEntry{Ballot: inst.AcceptB, Seq: inst.Seq, Req: inst.Req})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// seqOf finds the sequence number that already holds the given request key, or
// 0. It keeps a leader from proposing the same client request twice.
func (n *Node) seqOf(key string) int {
	for s, inst := range n.log {
		if !inst.Req.NoOp && inst.Req.Key() == key {
			return s
		}
	}
	return 0
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (n *Node) describe() string {
	return fmt.Sprintf("view=%s leader=%s lastExec=%d maxSeq=%d pending=%d",
		n.view, n.leader, n.lastExec, n.maxSeq, len(n.pending))
}
