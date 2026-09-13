// Package node implements a replica: Multi-Paxos for intra-cluster
// replication, a lock table, a write-ahead log, and the coordinator and
// participant roles of two-phase commit for cross-shard transactions.
//
// All state is guarded by a single mutex.  Message handlers and the periodic
// tick take that mutex, so the replica behaves like a single-threaded state
// machine; the only work done outside it is transport I/O.
package node

import (
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"time"

	"shardbank/internal/msg"
	"shardbank/internal/store"
	"shardbank/internal/transport"
)

// Timers collects every protocol timeout.  Defaults are in DefaultTimers.
type Timers struct {
	Tick       time.Duration // granularity of the background timer
	Election   time.Duration // silence from the leader before it is presumed dead
	ElectDelay time.Duration // per-node stagger before starting an election
	Heartbeat  time.Duration // leader heartbeat period
	Retransmit time.Duration // re-send of uncommitted ACCEPTs
	Prepared   time.Duration // coordinator waiting for PREPARED
	Resend     time.Duration // 2PC COMMIT/ABORT re-send until ACK
	ReadWait   time.Duration // longest a read-only request waits for the log to drain

	// Decision is the period of the termination protocol: how often an
	// in-doubt participant leader asks the coordinator cluster what the
	// outcome of a transaction it has voted PREPARED for was.  It is the
	// --decision-retry flag.
	Decision time.Duration
}

// DefaultTimers are the values used by the driver and recorded in the README.
func DefaultTimers() Timers {
	return Timers{
		Tick:       20 * time.Millisecond,
		Election:   300 * time.Millisecond,
		ElectDelay: 40 * time.Millisecond,
		Heartbeat:  60 * time.Millisecond,
		Retransmit: 200 * time.Millisecond,
		Prepared:   2 * time.Second,
		Resend:     500 * time.Millisecond,
		ReadWait:   800 * time.Millisecond,
		Decision:   500 * time.Millisecond,
	}
}

// Options configure a replica.
type Options struct {
	ID      string
	Dir     string
	Verbose bool
	Timers  Timers
	Config  msg.Config
	Durable bool
	Resume  bool
}

type result struct {
	status  string
	reason  string // refines an aborted status, see msg.ReasonLocked
	balance int64
}

type pendingRead struct {
	txn       msg.Txn
	waitSeq   int
	deadline  time.Time
	probeID   int64
	ballot    msg.Ballot
	votes     map[string]bool
	lastProbe time.Time
}

// Node is one replica.
type Node struct {
	mu  sync.Mutex
	id  string
	idx int
	cl  int
	tr  transport.Transport
	tm  Timers
	dir string
	vb  bool

	cfg   msg.Config
	peers []string // node ids of my cluster, including me
	quor  int      // majority of my cluster

	epoch int64 // flush epoch: messages of any other epoch are not ours
	stale int   // protocol messages dropped because their epoch was foreign

	db         *store.Store
	failed     bool
	storageErr error // latched until an explicit FLUSH successfully resets storage

	// --- Multi-Paxos ---
	promised       msg.Ballot // highest ballot promised
	ballot         msg.Ballot // ballot of the current view
	isLeader       bool
	leader         string
	lastLeader     time.Time
	candidate      bool
	promises       map[string][]msg.Entry
	electAt        time.Time    // zero when no election is scheduled
	pendingPrepare *msg.Message // highest PREPARE awaiting local timer expiry
	lastPrepare    time.Time

	readProbe int64 // fresh request correlation within this flush epoch

	seqLog map[int]*msg.Entry // Noop / Intra / Prep / standalone abort vote
	caLog  map[int]*msg.Entry // second-round Cmt / Abrt of a cross-shard txn
	votes  map[msg.Key]map[string]bool
	sent   map[msg.Key]time.Time

	lastExec int // highest sequence number executed (contiguous)
	maxSeq   int // highest sequence number known
	nextSeq  int // next sequence number this leader will hand out
	caDone   map[int]bool

	// Catch-up bookkeeping. caUndec tracks unresolved executed prepares and
	// accepted second rounds; lastSync rate-limits their recovery requests.
	caUndec  map[int]time.Time
	lastSync time.Time

	// --- application state ---
	locks       map[int]string           // item -> owning transaction id
	wal         map[string]map[int]int64 // txn id -> applied deltas, negate to undo
	prep        map[string]bool          // txn id -> the prepare phase actually moved money
	done        map[string]result        // txn id -> reply already produced
	executedTxn map[string]bool          // request IDs applied from chosen log entries
	live        map[string]bool          // txn ids currently being processed

	// --- two-phase commit ---
	coords map[string]*coordState
	parts  map[string]*partState

	// --- misc ---
	views           []msg.NewViewRecord
	pending         []*msg.Message // client / 2PC work buffered while there is no leader
	reads           []*pendingRead
	lastBeat        time.Time
	stop            chan struct{}
	wg              sync.WaitGroup
	logger          *log.Logger
	durable         bool
	eventActive     bool
	eventFailure    error
	outbox          []*msg.Message
	shutdownPending bool
}

// New builds a replica and opens its database.  The caller must call
// SetTransport before Start.
func New(o Options) (*Node, error) {
	idx := msg.NodeIndex(o.ID)
	if idx == 0 {
		return nil, fmt.Errorf("node: bad id %q", o.ID)
	}
	db, err := store.OpenMode(o.Dir, o.ID, o.Durable, o.Resume)
	if err != nil {
		return nil, err
	}
	n := &Node{
		id:      o.ID,
		idx:     idx,
		tm:      o.Timers,
		dir:     o.Dir,
		vb:      o.Verbose,
		db:      db,
		stop:    make(chan struct{}),
		logger:  log.New(os.Stderr, "["+o.ID+"] ", log.Lmicroseconds),
		durable: o.Durable || o.Resume,
	}
	if n.tm.Tick == 0 {
		n.tm = DefaultTimers()
	}
	if o.Resume {
		var saved []byte
		saved, err = db.LoadState()
		if err == nil {
			err = n.restoreState(saved, true, o.Config)
		}
		if err == nil {
			db.ResumeValidated()
		}
	} else if n.durable {
		err = db.BeginEvent()
		if err == nil {
			err = n.reset(o.Config)
		}
		if err == nil {
			var saved []byte
			saved, err = n.encodeState()
			if err == nil {
				err = db.CommitEvent(saved)
			}
		}
		if err != nil {
			db.RollbackEvent()
		}
	} else {
		err = n.reset(o.Config)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return n, nil
}

// SetTransport wires the replica to the network.  It takes the state lock: a
// TCP transport starts accepting the moment it is created, so a peer's first
// message -- or the driver's first administrative ping -- can reach Handle
// before this returns.  Every send happens under the same lock, so the field
// is guarded like the rest of the state machine.
func (n *Node) SetTransport(tr transport.Transport) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.tr = tr
}

// ID reports the replica's name.
func (n *Node) ID() string { return n.id }

// Start launches the background timer.
func (n *Node) Start() {
	n.wg.Add(1)
	go n.loop()
}

// Close stops the replica and closes its database.
func (n *Node) Close() error {
	close(n.stop)
	n.wg.Wait()
	return n.db.Close()
}

func (n *Node) loop() {
	defer n.wg.Done()
	t := time.NewTicker(n.tm.Tick)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.tick()
		}
	}
}

func (n *Node) vlog(f string, a ...any) {
	if n.vb {
		n.logger.Printf(f, a...)
	}
}

// reset re-initialises every piece of per-test-set state.  It is the FLUSH
// operation: databases are recreated, logs, locks, the WAL, views, leadership
// and the client reply cache are all dropped.
func (n *Node) reset(cfg msg.Config) error {
	if cfg.PerCluster <= 0 {
		cfg.PerCluster = 3
	}
	if cfg.Clusters <= 0 {
		cfg.Clusters = 3
	}
	if cfg.Items <= 0 {
		cfg.Items = 9000
	}
	if cfg.Start == 0 {
		cfg.Start = 10
	}
	cl := msg.ClusterOfNode(n.idx, cfg.PerCluster)
	if err := n.db.Reset(cfg.Items, cfg.Start, func(id int) bool { return cfg.ClusterOf(id) == cl }); err != nil {
		return fmt.Errorf("flush database: %w", err)
	}
	// Only a completed DB reset may discard the previous set's protocol state.
	n.cfg = cfg
	n.cl = cl
	n.peers = msg.NodesOf(n.cl, n.cfg.PerCluster)
	n.quor = n.cfg.PerCluster/2 + 1
	n.epoch = n.cfg.Epoch
	n.stale = 0

	n.promised = msg.Ballot{}
	n.ballot = msg.Ballot{}
	n.isLeader = false
	n.leader = ""
	n.lastLeader = time.Time{}
	n.lastBeat = time.Time{}
	n.candidate = false
	n.promises = nil
	n.electAt = time.Time{}
	n.pendingPrepare = nil
	n.lastPrepare = time.Time{}
	n.readProbe = 0
	n.seqLog = map[int]*msg.Entry{}
	n.caLog = map[int]*msg.Entry{}
	n.votes = map[msg.Key]map[string]bool{}
	n.sent = map[msg.Key]time.Time{}
	n.caDone = map[int]bool{}
	n.caUndec = map[int]time.Time{}
	n.lastSync = time.Time{}
	n.lastExec, n.maxSeq, n.nextSeq = 0, 0, 1
	n.locks = map[int]string{}
	n.wal = map[string]map[int]int64{}
	n.prep = map[string]bool{}
	n.done = map[string]result{}
	n.executedTxn = map[string]bool{}
	n.live = map[string]bool{}
	n.coords = map[string]*coordState{}
	n.parts = map[string]*partState{}
	n.views = nil
	n.pending = nil
	n.reads = nil
	n.failed = false
	if cfg.Live != nil {
		n.failed = !cfg.Live[n.id]
	}
	n.storageErr = nil
	return nil
}

// storageFault pauses the replica without converting a chosen transaction to
// ABORT. Its log, locks, undo WAL and execution markers remain available for
// inspection. R only reconnects simulated failures; it cannot repair storage.
func (n *Node) storageFault(err error) {
	if err != nil && n.eventActive {
		n.eventFailure = err
	}
	if err == nil || n.storageErr != nil {
		return
	}
	n.storageErr = err
	n.isLeader = false
	n.candidate = false
	n.electAt = time.Time{}
	n.logger.Printf("storage fault; protocol paused until successful FLUSH: %v", err)
}

// owns reports whether this node's cluster holds the item under the current
// shard mapping.
func (n *Node) owns(id int) bool { return n.cfg.ClusterOf(id) == n.cl }

func (n *Node) send(to string, m *msg.Message) {
	if n.failed || n.storageErr != nil || n.tr == nil {
		return
	}
	m.From = n.id
	m.To = to
	m.Cluster = n.cl
	m.Epoch = n.epoch
	n.emit(m)
}

// sendAdmin bypasses the failure check: the driver must be able to inspect a
// disconnected node (PrintBalance shows its stale balance).
func (n *Node) sendAdmin(to string, m *msg.Message) {
	if n.tr == nil {
		return
	}
	m.From = n.id
	m.To = to
	m.Cluster = n.cl
	m.Epoch = n.epoch
	n.emit(m)
}

func (n *Node) broadcast(m *msg.Message) {
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		c := *m
		n.send(p, &c)
	}
}

func (n *Node) broadcastCluster(cl int, m *msg.Message) {
	for _, p := range msg.NodesOf(cl, n.cfg.PerCluster) {
		c := *m
		n.send(p, &c)
	}
}

// Handle is the transport callback.  It dispatches one message.
func (n *Node) Handle(m *msg.Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var admin *msg.Message
	if m.Kind >= msg.AdminFlush {
		admin = m
	}
	// Diagnostics remain available when storage cannot open a write event.
	if n.storageErr != nil && (m.Kind == msg.AdminStatus || m.Kind == msg.AdminPrintBalance || m.Kind == msg.AdminPrintDB || m.Kind == msg.AdminPrintView || m.Kind == msg.AdminOutcome) {
		n.handle(m)
		return
	}
	_ = n.durableEvent(func() { n.handle(m) }, admin)
}

func (n *Node) handle(m *msg.Message) {
	if m.Kind >= msg.AdminFlush {
		n.handleAdmin(m)
		return
	}
	if m.Epoch != n.epoch {
		// A message from another test set: it was queued or in flight when the
		// flush happened.  Acting on it would replay work the flush undid, so
		// it is dropped and counted instead.
		n.stale++
		n.vlog("stale %v from %s: epoch %d, ours is %d", m.Kind, m.From, m.Epoch, n.epoch)
		return
	}
	if n.failed || n.storageErr != nil {
		return // a disconnected node logs nothing and answers nothing
	}
	switch m.Kind {
	case msg.Prepare:
		n.onPrepare(m)
	case msg.Promise:
		n.onPromise(m)
	case msg.NewView:
		n.onNewView(m)
	case msg.Accept:
		n.onAccept(m)
	case msg.Accepted:
		n.onAccepted(m)
	case msg.Commit:
		n.onCommit(m)
	case msg.Sync:
		n.onSync(m)
	case msg.SyncRep:
		n.onSyncRep(m)
	case msg.Heartbeat:
		n.onHeartbeat(m)
	case msg.HeartbeatAck:
		n.onHeartbeatAck(m)
	case msg.Request:
		n.onRequest(m)
	case msg.TPCPrepare, msg.TPCPrepared, msg.TPCAbortVote, msg.TPCCommit,
		msg.TPCAbort, msg.TPCAck, msg.TPCDecisionReq, msg.TPCDecision:
		n.onTwoPC(m)
	}
}

// tick drives every timer: elections, heartbeats, ACCEPT retransmission, the
// 2PC coordinator deadlines and deferred read-only replies.
func (n *Node) tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failed || n.storageErr != nil {
		return
	}
	_ = n.durableEvent(n.tickState, nil)
}

func (n *Node) tickState() {
	if n.failed || n.storageErr != nil {
		// Timers of a failed node are stopped so its ballot cannot grow while
		// it is disconnected.
		return
	}
	now := time.Now()
	if n.pendingPrepare != nil && n.leaderTimerExpired(now) {
		m := n.pendingPrepare
		n.pendingPrepare = nil
		if n.promised.Less(m.Ballot) {
			n.promisePrepare(m, now)
		}
	}
	if !n.electAt.IsZero() && now.After(n.electAt) {
		n.electAt = time.Time{}
		if !n.isLeader && !n.candidate && (n.leader == "" || now.Sub(n.lastLeader) > n.tm.Election) {
			n.startElection()
		} else if !n.candidate {
			n.replayPending()
		}
	}
	if n.storageErr != nil {
		return
	}
	if !n.isLeader && n.leader != "" && n.leader != n.id && now.Sub(n.lastLeader) > n.tm.Election {
		n.leader = ""
		// The selected leader-silence timer expires even for an idle cluster.
		n.scheduleElection()
	}
	if n.candidate && n.leaderTimerExpired(now) {
		// Only the phase-one deadline may retire this candidacy. Work that
		// arrives while its promises are in flight must keep the same ballot.
		n.candidate = false
		n.scheduleElection() // retry a lost PREPARE/PROMISE round without new work
	}
	if n.isLeader {
		if now.Sub(n.lastBeat) >= n.tm.Heartbeat {
			n.lastBeat = now
			n.broadcast(&msg.Message{Kind: msg.Heartbeat, Ballot: n.ballot, CommitUpto: n.lastExec})
		}
		n.retransmit(now)
		n.tickCoordinators(now)
	} else {
		n.syncMissingDecisions(now)
	}
	if n.storageErr != nil {
		return
	}
	n.tickParticipants(now)
	if n.storageErr != nil {
		return
	}
	n.tickReads(now)
}

func (n *Node) scheduleElection() {
	if n.isLeader || n.candidate || !n.electAt.IsZero() {
		return
	}
	first := (n.cl-1)*n.cfg.PerCluster + 1
	d := time.Duration(n.idx-first) * n.tm.ElectDelay
	n.electAt = time.Now().Add(d)
}

// replayPending re-delivers buffered client and 2PC messages once leadership
// is settled.
func (n *Node) replayPending() {
	if len(n.pending) == 0 || n.storageErr != nil {
		return
	}
	p := n.pending
	n.pending = nil
	for i, m := range p {
		if n.storageErr != nil {
			n.pending = append(n.pending, p[i:]...)
			return
		}
		switch m.Kind {
		case msg.Request:
			n.onRequest(m)
		default:
			n.onTwoPC(m)
		}
	}
}

func (n *Node) buffer(m *msg.Message) {
	if len(n.pending) > 4096 {
		return
	}
	n.pending = append(n.pending, m)
	n.scheduleElection()
}

// ---------------------------------------------------------- administration

func (n *Node) handleAdmin(m *msg.Message) {
	rep := &msg.Message{Kind: msg.AdminReply, ReqID: m.ReqID, OK: true}
	var err error
	if n.storageErr != nil && (m.Kind == msg.AdminRecover || m.Kind == msg.AdminImport ||
		m.Kind == msg.AdminDelete || m.Kind == msg.AdminSetMapping) {
		rep.OK, rep.Status, rep.Text = false, "storage_error", n.storageErr.Error()
		n.sendAdmin(m.From, rep)
		return
	}
	switch m.Kind {
	case msg.AdminFlush:
		err = n.reset(m.Config)
		rep.Text = "flushed"
	case msg.AdminFail:
		n.failed = true
		n.electAt = time.Time{}
		n.candidate = false
		n.isLeader = false
		rep.Text = "failed"
	case msg.AdminRecover:
		n.failed = false
		n.candidate = false
		n.isLeader = false
		n.leader = ""
		n.lastLeader = time.Time{}
		n.requestSync()
		rep.Text = "recovered"
	case msg.AdminPrintBalance:
		id := 0
		if len(m.Items) > 0 {
			id = m.Items[0]
		}
		var v int64
		var ok bool
		v, ok, err = n.db.Read(id)
		rep.OK = ok
		rep.Balance = v
		rep.Items = []int{id}
		rep.Values = []int64{v}
	case msg.AdminPrintDB:
		var snapshot map[int]int64
		snapshot, err = n.db.SnapshotDB()
		if err != nil {
			break
		}
		ids := n.db.Modified()
		vals := make([]int64, len(ids))
		for i, id := range ids {
			var found bool
			vals[i], found = snapshot[id]
			if !found {
				err = fmt.Errorf("modified item %d is missing from database", id)
				break
			}
		}
		rep.Items = ids
		rep.Values = vals
		for _, balance := range snapshot {
			rep.Balance += balance
		}
	case msg.AdminPrintView:
		rep.Views = append([]msg.NewViewRecord(nil), n.views...)
	case msg.AdminStatus:
		rep.Config = n.cfg
		rep.Leader = n.leader
		rep.Ballot = n.ballot
		rep.Seq = n.lastExec
		rep.CommitUpto = n.maxSeq
		rep.Status = "ready"
		if n.failed {
			rep.Status = "failed"
		} else if len(n.pending) > 0 || len(n.reads) > 0 || n.candidate || len(n.locks) > 0 || n.lastExec != n.maxSeq {
			rep.Status = "busy"
		}
		rep.OK = n.isLeader
		var snapshot map[int]int64
		snapshot, err = n.db.SnapshotDB()
		for _, balance := range snapshot {
			rep.Balance += balance
		}
		rep.Items = n.lockedItems()
		rep.Text = fmt.Sprintf("failed=%v leader=%v ballot=(%d,%d) lastExec=%d maxSeq=%d epoch=%d stale=%d locks=%v",
			n.failed, n.isLeader, n.ballot.Round, n.ballot.Node, n.lastExec, n.maxSeq,
			n.epoch, n.stale, n.locks)
		if n.storageErr != nil {
			rep.OK, rep.Status = false, "storage_error"
			rep.Text += " storage_error=" + n.storageErr.Error()
		}
	case msg.AdminExport:
		var snapshot map[int]int64
		snapshot, err = n.db.SnapshotDB()
		if err != nil {
			break
		}
		vals := make([]int64, 0, len(m.Items))
		items := make([]int, 0, len(m.Items))
		for _, id := range m.Items {
			if v, ok := snapshot[id]; ok {
				items = append(items, id)
				vals = append(vals, v)
			}
		}
		rep.Items = items
		rep.Values = vals
	case msg.AdminImport:
		vals := map[int]int64{}
		for i, id := range m.Items {
			if i < len(m.Values) {
				vals[id] = m.Values[i]
			}
		}
		err = n.db.Put(vals)
	case msg.AdminDelete:
		err = n.db.Delete(m.Items)
	case msg.AdminOutcome:
		// What became of transactions the client was only told "accepted" for.
		// The answer is the reply this replica would give a duplicate request:
		// the entry in the exactly-once cache, or "pending" while the
		// transaction is still working its way through consensus.
		rep.TxnIDs = append([]string(nil), m.TxnIDs...)
		rep.Statuses = make([]string, len(m.TxnIDs))
		for i, id := range m.TxnIDs {
			if r, ok := n.done[id]; ok {
				rep.Statuses[i] = r.status
			} else {
				rep.Statuses[i] = "pending"
			}
		}
	case msg.AdminSetMapping:
		if n.cfg.Overrides == nil {
			n.cfg.Overrides = map[int]int{}
		}
		for k, v := range m.Config.Overrides {
			n.cfg.Overrides[k] = v
		}
		rep.OK = true
	case msg.AdminShutdown:
		n.sendAdmin(m.From, rep)
		if n.eventActive {
			n.shutdownPending = true
		} else {
			n.shutdown()
		}
		return
	}
	if err != nil {
		n.storageFault(err)
		rep.OK, rep.Status = false, "storage_error"
		if m.Kind == msg.AdminStatus {
			rep.Text += fmt.Sprintf(" storage_error=%v", err)
		} else {
			rep.Text = fmt.Sprintf("storage error: %v", err)
			rep.Items, rep.Values = nil, nil
		}
		rep.Balance = 0 // invalid whenever Status is storage_error
	}
	n.sendAdmin(m.From, rep)
}

func (n *Node) shutdown() { go func() { time.Sleep(100 * time.Millisecond); os.Exit(0) }() }

func (n *Node) lockedItems() []int {
	out := make([]int, 0, len(n.locks))
	for id := range n.locks {
		out = append(out, id)
	}
	sort.Ints(out)
	return out
}
