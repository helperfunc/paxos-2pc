// Package client is the single client process of the system.  It owns the
// shard mapping, tracks the current leader of every cluster, retries requests
// that time out, measures latency, and carries the administrative channel the
// driver uses to flush, fail, recover and inspect nodes.
package client

import (
	"errors"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"shardbank/internal/msg"
	"shardbank/internal/transport"
)

// Endpoint is the transport name of the client process.
const Endpoint = "client"

// Result is the outcome of one submitted transaction.
type Result struct {
	Txn     msg.Txn
	Status  string
	Reason  string
	Balance int64
	From    string
	Latency time.Duration
	Sent    time.Time
	Done    time.Time
	Replied bool
	Retries int // re-submissions spent on lock conflicts
}

// Committed reports whether the transaction changed the database.
func (r Result) Committed() bool { return r.Status == msg.StatusSuccess }

// Accepted reports whether this is an eventual-consistency write the leader
// acknowledged before running consensus.  Its real outcome is observed later,
// by a read or by the driver's end-of-set report.
func (r Result) Accepted() bool { return r.Status == msg.StatusAccepted }

// LockedOut reports whether the transaction was refused only because one of
// its records was locked by another in-flight transaction: the leader skipped
// it, or a two-phase commit aborted on the participant's lock.  Such an
// outcome is transient, so re-submitting the transfer is worth while.  An
// insufficient balance and a request that got no reply at all are not.
func (r Result) LockedOut() bool {
	return r.Replied && r.Status == msg.StatusAborted && r.Reason == msg.ReasonLocked
}

type pend struct {
	ch    chan *msg.Message
	retry chan struct{}
}

// Options configure the client.
type Options struct {
	Config    msg.Config
	Retries   int           // attempts per transaction before giving up
	Timeout   time.Duration // per-attempt timeout
	AdminWait time.Duration

	// RetryLocked bounds how often Submit re-sends a transfer that was
	// refused because a record was locked.  Zero disables the behaviour.
	RetryLocked int
}

// Backoff bounds for the lock-conflict retry: the first pause is around
// minBackoff and doubles up to maxBackoff, with jitter so that a burst of
// conflicting transfers does not retry in lock-step.
const (
	minBackoff = 10 * time.Millisecond
	maxBackoff = 200 * time.Millisecond
)

// Client is the request driver.
type Client struct {
	tr   transport.Transport
	opts Options

	mu      sync.Mutex
	cfg     msg.Config
	epoch   int64           // flush epoch, taken from the config the driver installs
	stale   int64           // replies dropped because they belong to another set
	live    map[string]bool // nodes connected for this set, nil means all
	leaders map[int]string  // cluster -> believed leader
	rr      map[int]int     // cluster -> round-robin cursor for retries
	pends   map[string]*pend
	admins  map[int64]chan *msg.Message

	seq   atomic.Int64
	reqID atomic.Int64

	statMu   sync.Mutex
	lat      []time.Duration
	commits  int
	accepted int
	total    int
	history  []msg.Txn // transaction history for the resharding function
}

// New creates a client for the given layout.
func New(o Options) *Client {
	if o.Retries == 0 {
		o.Retries = 4
	}
	if o.Timeout == 0 {
		o.Timeout = time.Second
	}
	if o.AdminWait == 0 {
		o.AdminWait = 3 * time.Second
	}
	c := &Client{
		opts:    o,
		cfg:     o.Config,
		epoch:   o.Config.Epoch,
		leaders: map[int]string{},
		rr:      map[int]int{},
		pends:   map[string]*pend{},
		admins:  map[int64]chan *msg.Message{},
	}
	c.resetLeaders()
	return c
}

// SetTransport wires the client to the network.  Like the replica's, the
// field is mutex-guarded: the transport is already listening when this runs.
func (c *Client) SetTransport(tr transport.Transport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tr = tr
}

// transport reports the wired transport.
func (c *Client) transport() transport.Transport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tr
}

// Config returns a copy of the current shard mapping.  The maps inside it are
// copied too: a caller that keeps the result must not share storage with the
// mapping AddOverrides writes to.
func (c *Client) Config() msg.Config {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneConfig(c.cfg)
}

// SetConfig installs a new layout (used on flush and after resharding).  The
// layout carries the flush epoch, so this is also where the client adopts the
// epoch the driver just handed to every replica.
func (c *Client) SetConfig(cfg msg.Config) {
	c.mu.Lock()
	c.cfg = cloneConfig(cfg)
	c.epoch = c.cfg.Epoch
	c.stale = 0
	c.mu.Unlock()
	c.resetLeaders()
}

// Epoch reports the flush epoch the client currently stamps its requests with.
func (c *Client) Epoch() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch
}

// StaleDropped counts the replies dropped since the last flush because they
// carried another set's epoch.
func (c *Client) StaleDropped() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stale
}

// cloneConfig deep-copies the maps of a layout so that the client's own
// mapping is never read by another goroutine while AddOverrides writes it.
func cloneConfig(cfg msg.Config) msg.Config {
	out := cfg
	out.Overrides = nil
	out.Addrs = nil
	out.Live = nil
	if cfg.Overrides != nil {
		out.Overrides = make(map[int]int, len(cfg.Overrides))
		for k, v := range cfg.Overrides {
			out.Overrides[k] = v
		}
	}
	if cfg.Addrs != nil {
		out.Addrs = make(map[string]string, len(cfg.Addrs))
		for k, v := range cfg.Addrs {
			out.Addrs[k] = v
		}
	}
	if cfg.Live != nil {
		out.Live = make(map[string]bool, len(cfg.Live))
		for k, v := range cfg.Live {
			out.Live[k] = v
		}
	}
	return out
}

// AddOverrides records item relocations produced by resharding.
func (c *Client) AddOverrides(ov map[int]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cfg.Overrides == nil {
		c.cfg.Overrides = map[int]int{}
	}
	for k, v := range ov {
		c.cfg.Overrides[k] = v
	}
}

// SetLive records which nodes are connected for the current test set.  The
// Live Nodes column of the test file is public knowledge, so the client does
// not waste retries on nodes that were never connected.  Nodes that fail
// mid-set through F(ni) are *not* recorded here: discovering those is the
// retry mechanism's job.
func (c *Client) SetLive(live map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if live == nil {
		c.live = nil
		return
	}
	c.live = make(map[string]bool, len(live))
	for k, v := range live {
		c.live[k] = v
	}
}

// candidates lists the nodes of a cluster the client is willing to talk to.
func (c *Client) candidates(cl int) []string {
	all := msg.NodesOf(cl, c.cfg.PerCluster)
	if c.live == nil {
		return all
	}
	out := all[:0:0]
	for _, n := range all {
		if c.live[n] {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return all
	}
	return out
}

// resetLeaders points every cluster back at its first node, which is where the
// project requires the client to send at the start of each test set.
func (c *Client) resetLeaders() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for cl := 1; cl <= c.cfg.Clusters; cl++ {
		c.leaders[cl] = msg.NodeID((cl-1)*c.cfg.PerCluster + 1)
		c.rr[cl] = 0
	}
}

// ResetStats clears the latency and throughput counters and the transaction
// history; the driver calls it on every flush.
func (c *Client) ResetStats() {
	c.statMu.Lock()
	c.lat = nil
	c.commits = 0
	c.accepted = 0
	c.total = 0
	c.statMu.Unlock()
	c.resetLeaders()
}

// ClusterOf maps an item to its cluster under the client's mapping.
func (c *Client) ClusterOf(id int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cfg.ClusterOf(id)
}

// Handle is the transport callback.
func (c *Client) Handle(m *msg.Message) {
	switch m.Kind {
	case msg.Reply:
		c.mu.Lock()
		if m.Epoch != c.epoch {
			// A reply to a request of an earlier test set, delivered after the
			// flush.  It says nothing about the set that is running now.
			c.stale++
			c.mu.Unlock()
			return
		}
		// A sequential or eventual read is answered by whichever replica was
		// asked, so its sender says nothing about who leads.  Learning a
		// leader from it would point every later write at a follower.
		if !m.Txn.Stale() {
			if m.Leader != "" {
				if cl := msg.ClusterOfNode(msg.NodeIndex(m.Leader), c.cfg.PerCluster); cl > 0 {
					c.leaders[cl] = m.Leader
				}
			} else if m.From != "" && m.Status != msg.StatusNotLeader {
				if cl := msg.ClusterOfNode(msg.NodeIndex(m.From), c.cfg.PerCluster); cl > 0 {
					c.leaders[cl] = m.From
				}
			}
		}
		p := c.pends[m.Txn.ID]
		c.mu.Unlock()
		if p == nil {
			return
		}
		if m.Status == msg.StatusNotLeader {
			select {
			case p.retry <- struct{}{}:
			default:
			}
			return
		}
		select {
		case p.ch <- m:
		default:
		}
	case msg.AdminReply:
		c.mu.Lock()
		ch := c.admins[m.ReqID]
		c.mu.Unlock()
		if ch != nil {
			select {
			case ch <- m:
			default:
			}
		}
	}
}

// NextTxn builds a transaction with a fresh client timestamp, at the default
// (unspecified) consistency level: the behaviour the specification asks for.
func (c *Client) NextTxn(sender, receiver int, amount int64, readOnly bool) msg.Txn {
	return c.NextTxnAt(sender, receiver, amount, readOnly, "")
}

// NextTxnAt is NextTxn with an explicit consistency level.  An empty level
// means msg.Unspecified.
func (c *Client) NextTxnAt(sender, receiver int, amount int64, readOnly bool, level string) msg.Txn {
	ts := c.seq.Add(1)
	return msg.Txn{
		ID:       Endpoint + ":" + itoa64(ts),
		Sender:   sender,
		Receiver: receiver,
		Amount:   amount,
		ReadOnly: readOnly,
		Client:   Endpoint,
		TS:       ts,
		Level:    msg.NormLevel(level),
	}
}

// Do submits one transaction and blocks until a reply arrives or the retry
// budget is exhausted.  It is safe for concurrent use: many transactions may
// be in flight at once (the client is not closed-loop).
func (c *Client) Do(t msg.Txn) Result {
	r := c.attempt(t)
	c.record(r)
	return r
}

// Submit is Do plus the lock-conflict retry.  A transfer the leader skipped
// because one of its records was locked (or a cross-shard transfer the
// participant aborted for the same reason) is re-submitted as a *new* request
// with a fresh timestamp, so the replicas' exactly-once cache does not answer
// it from the previous reply.  At most Options.RetryLocked re-submissions are
// made, which together with the bounded per-attempt budget of attempt
// guarantees that Submit terminates even when a cluster has lost its quorum.
// The reported latency covers the whole sequence, from the first send to the
// final reply.
func (c *Client) Submit(sender, receiver int, amount int64, readOnly bool) Result {
	return c.SubmitAt(sender, receiver, amount, readOnly, "")
}

// SubmitAt is Submit at an explicit consistency level; an empty level means
// msg.Unspecified.
func (c *Client) SubmitAt(sender, receiver int, amount int64, readOnly bool, level string) Result {
	start := time.Now()
	r := c.attempt(c.NextTxnAt(sender, receiver, amount, readOnly, level))
	for r.Retries < c.opts.RetryLocked && r.LockedOut() {
		tries := r.Retries + 1
		time.Sleep(backoff(tries))
		r = c.attempt(c.NextTxnAt(sender, receiver, amount, readOnly, level))
		r.Retries = tries
	}
	r.Sent = start
	r.Latency = r.Done.Sub(start)
	c.record(r)
	return r
}

// backoff is the randomised pause before the nth re-submission: minBackoff
// doubled n-1 times and capped at maxBackoff, jittered over [d/2, 3d/2).
func backoff(n int) time.Duration {
	d := minBackoff
	for i := 1; i < n && d < maxBackoff; i++ {
		d *= 2
	}
	if d > maxBackoff {
		d = maxBackoff
	}
	return d/2 + time.Duration(rand.Int63n(int64(d)))
}

// attempt sends one request and waits for its reply, retargeting on leader
// hints and timeouts.  It does not record any statistics; Do and Submit do.
func (c *Client) attempt(t msg.Txn) Result {
	p := &pend{ch: make(chan *msg.Message, 4), retry: make(chan struct{}, 8)}
	c.mu.Lock()
	c.pends[t.ID] = p
	cl := c.cfg.ClusterOf(t.Sender)
	first := msg.NodeID((cl-1)*c.cfg.PerCluster + 1)
	target := c.leaders[cl]
	if t.Stale() {
		// A sequential or eventual read goes to any replica of the cluster,
		// picked round robin so the load spreads and so that consecutive reads
		// of a set genuinely visit different replicas.
		c.rr[cl]++
		nodes := c.candidates(cl)
		target = nodes[c.rr[cl]%len(nodes)]
	}
	epoch := c.epoch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pends, t.ID)
		c.mu.Unlock()
	}()

	start := time.Now()
	res := Result{Txn: t, Sent: start, Status: "noreply"}
	budget := c.opts.Retries
	hints := 0
	for attempt := 0; attempt < budget; {
		if target == "" {
			target = first
		}
		c.transport().Send(target,
			&msg.Message{Kind: msg.Request, From: Endpoint, To: target, Txn: t, Epoch: epoch})
		select {
		case m := <-p.ch:
			res.Status = m.Status
			res.Reason = m.Reason
			res.Balance = m.Balance
			res.From = m.From
			res.Done = time.Now()
			res.Latency = res.Done.Sub(start)
			res.Replied = true
			return res
		case <-p.retry:
			// The node told us who the leader is; retarget without burning an
			// attempt (bounded so a leaderless cluster still terminates).
			hints++
			if hints > 8 {
				attempt++
			}
			c.mu.Lock()
			target = c.leaders[cl]
			c.mu.Unlock()
		case <-time.After(c.opts.Timeout):
			attempt++
			c.mu.Lock()
			c.rr[cl]++
			nodes := c.candidates(cl)
			target = nodes[c.rr[cl]%len(nodes)]
			if !t.Stale() {
				// A stale read is meant to visit an arbitrary replica, so the
				// one it moves on to must not be recorded as the leader.
				c.leaders[cl] = target
			}
			c.mu.Unlock()
		}
	}
	res.Done = time.Now()
	res.Latency = res.Done.Sub(start)
	return res
}

func (c *Client) record(r Result) {
	c.statMu.Lock()
	c.total++
	if r.Replied {
		c.lat = append(c.lat, r.Latency)
	}
	if r.Committed() {
		c.commits++
	}
	if r.Accepted() {
		c.accepted++
	}
	if !r.Txn.ReadOnly {
		c.history = append(c.history, r.Txn)
	} else {
		c.history = append(c.history, r.Txn)
	}
	c.statMu.Unlock()
}

// History returns the transactions submitted so far, oldest first.  The
// resharding function models the last n of them as a hypergraph.
func (c *Client) History() []msg.Txn {
	c.statMu.Lock()
	defer c.statMu.Unlock()
	out := make([]msg.Txn, len(c.history))
	copy(out, c.history)
	return out
}

// ClearHistory drops the recorded transaction history.
func (c *Client) ClearHistory() {
	c.statMu.Lock()
	c.history = nil
	c.statMu.Unlock()
}

// Stats summarises the measurements taken since the last ResetStats.
type Stats struct {
	Total   int
	Replied int
	Commits int
	// Accepted counts eventual-consistency writes the leader acknowledged
	// before running consensus.  Throughp counts them alongside Commits,
	// because "accepted" is what the client waited for; under the other two
	// levels it is zero and the figure is unchanged.
	Accepted int
	Mean     time.Duration
	Median   time.Duration
	P99      time.Duration
	Max      time.Duration
	Wall     time.Duration
	Throughp float64
}

// Snapshot computes the latency distribution; wall is the elapsed time used
// for the throughput figure.
func (c *Client) Snapshot(wall time.Duration) Stats {
	c.statMu.Lock()
	lat := append([]time.Duration(nil), c.lat...)
	s := Stats{Total: c.total, Replied: len(c.lat), Commits: c.commits,
		Accepted: c.accepted, Wall: wall}
	c.statMu.Unlock()
	if len(lat) == 0 {
		return s
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	var sum time.Duration
	for _, d := range lat {
		sum += d
	}
	s.Mean = sum / time.Duration(len(lat))
	s.Median = lat[len(lat)/2]
	s.P99 = lat[(len(lat)*99)/100]
	s.Max = lat[len(lat)-1]
	if wall > 0 {
		s.Throughp = float64(s.Commits+s.Accepted) / wall.Seconds()
	}
	return s
}

// ------------------------------------------------------------ admin channel

// ErrAdminTimeout is returned when a node does not answer an admin request.
var ErrAdminTimeout = errors.New("client: admin request timed out")

// Admin sends one administrative message to a node and waits for its reply.
func (c *Client) Admin(node string, m *msg.Message) (*msg.Message, error) {
	id := c.reqID.Add(1)
	ch := make(chan *msg.Message, 1)
	c.mu.Lock()
	c.admins[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.admins, id)
		c.mu.Unlock()
	}()
	m.ReqID = id
	m.From = Endpoint
	m.To = node
	m.Epoch = c.Epoch()
	c.transport().Send(node, m)
	select {
	case r := <-ch:
		return r, nil
	case <-time.After(c.opts.AdminWait):
		return nil, ErrAdminTimeout
	}
}

// AdminAll fans an administrative message out to every node in parallel and
// collects the replies.  PrintDB uses it to query all nodes with one command.
func (c *Client) AdminAll(nodes []string, mk func(string) *msg.Message) map[string]*msg.Message {
	var wg sync.WaitGroup
	var mu sync.Mutex
	out := make(map[string]*msg.Message, len(nodes))
	for _, id := range nodes {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			r, err := c.Admin(id, mk(id))
			if err != nil {
				return
			}
			mu.Lock()
			out[id] = r
			mu.Unlock()
		}(id)
	}
	wg.Wait()
	return out
}

// AllNodes lists every node id of the deployment.
func (c *Client) AllNodes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, c.cfg.Clusters*c.cfg.PerCluster)
	for i := 1; i <= c.cfg.Clusters*c.cfg.PerCluster; i++ {
		out = append(out, msg.NodeID(i))
	}
	return out
}

func itoa64(v int64) string {
	if v == 0 {
		return "0"
	}
	var b [24]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}
