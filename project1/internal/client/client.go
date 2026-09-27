// Package client hosts the ten banking clients A..J.
//
// The spec allows the clients to live in one process as long as each of them
// keeps its own timer and its own state, which is what this package does: one
// goroutine, one timer and one leader hint per client, and each client is
// closed-loop (it waits for the reply to its previous request before issuing
// the next one). Clients belonging to different letters run in parallel.
//
// Each client tracks the current leader from the ballot carried by the
// messages it receives - the replies to its own requests, and the redirect a
// backup sends when it is handed a request it cannot serve - and addresses its
// next request there. The only state shared between clients is the timestamp
// counter (and a copy of the last leader seen, which the driver reports but no
// client routes by), so one client's knowledge never silently becomes
// another's.
package client

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"paxosbank/internal/hrtime"
	"paxosbank/internal/msg"
)

// Outcome of one submitted transaction.
type Outcome struct {
	Client  string
	Txn     msg.Txn
	TS      int64
	Result  string // msg.ResultSuccess, msg.ResultFailed or NoReply
	Value   int    // what a SmallBank read returned
	Latency time.Duration
	Sends   int // how many times the request was transmitted
}

// NoReply is the recorded result of a transaction the client gave up on.
const NoReply = "no reply"

// Abandoned is a request whose client gave up before any reply arrived. The
// client keeps it in a per-client table keyed by timestamp instead of
// forgetting it, so that a reply arriving later - success, failed or
// superseded - can still be attributed to it. Until one does, the client keeps
// re-broadcasting the request in the background (see retryAbandoned): giving
// up only frees the client for its next transaction, it does not stop the
// client from asking.
type Abandoned struct {
	Client string
	Txn    msg.Txn
	TS     int64
	Set    int // the test set the request was issued in
	Sends  int // how many times it had been transmitted when the client gave up
}

func (a Abandoned) String() string {
	return fmt.Sprintf("%s ts=%d %s (issued in set %d)", a.Client, a.TS, a.Txn, a.Set)
}

// LateOutcome is the outcome of an abandoned request, learned from a reply
// that arrived after its client had already given up.
type LateOutcome struct {
	Abandoned
	Result string        // success, failed or superseded
	After  time.Duration // how long after giving up the reply arrived
}

// abandonedReq is the table entry behind an Abandoned request.
type abandonedReq struct {
	req    Abandoned
	gaveUp time.Time
	result string // empty until a late reply arrives
}

// SendFunc hands one envelope to a node.
type SendFunc func(node string, e msg.Envelope)

// Config parameterises the client set.
type Config struct {
	Clients  []string // "A".."J"
	Nodes    []string // "n1".."n5"
	Timeout  time.Duration
	MaxSends int // total transmissions before the client gives up
	// RetryEvery is how often an abandoned request is re-broadcast until its
	// outcome is known. It defaults to Timeout.
	RetryEvery time.Duration
	Send       SendFunc
}

// hint is one client's belief about who the leader is, learned from the
// ballot carried by the messages that client receives. A ballot older than the
// one already recorded is ignored, so a lagging replica cannot send a client
// back to a leader that has already been replaced.
type hint struct {
	leader string
	ballot msg.Ballot
}

// Set is the collection of ten clients.
type Set struct {
	cfg Config

	mu    sync.Mutex
	ts    int64
	hints map[string]*hint // per client: the node that client believes leads
	// recent is the leader most recently reported to any client. It is not
	// used for routing - each client routes by its own hint - and exists only
	// so the driver has something to fall back on and to print.
	recent string

	// curSet is the test set requests submitted from now on belong to, and
	// abandoned holds, per client and keyed by timestamp, every request that
	// client gave up on. late collects the outcomes that have arrived for
	// them since the driver last asked.
	curSet    int
	abandoned map[string]map[int64]*abandonedReq
	late      []LateOutcome

	inbox  map[string]chan msg.Envelope
	queues map[string]chan job
	stop   chan struct{}
	wg     sync.WaitGroup
	once   sync.Once
}

// FirstLeader is the node every client addresses before it has seen a ballot.
const FirstLeader = "n1"

type job struct {
	txn  msg.Txn
	done chan Outcome
}

// New starts the client goroutines.
func New(cfg Config) *Set {
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	if cfg.MaxSends == 0 {
		cfg.MaxSends = 5 // first send plus four retries
	}
	if cfg.RetryEvery == 0 {
		cfg.RetryEvery = cfg.Timeout
	}
	s := &Set{
		cfg:       cfg,
		hints:     make(map[string]*hint),
		recent:    FirstLeader,
		abandoned: make(map[string]map[int64]*abandonedReq),
		inbox:     make(map[string]chan msg.Envelope),
		queues:    make(map[string]chan job),
		stop:      make(chan struct{}),
	}
	// Build all three maps completely before starting any goroutine, so
	// nothing reads a map that is still being written.
	for _, c := range cfg.Clients {
		s.inbox[c] = make(chan msg.Envelope, 256)
		s.queues[c] = make(chan job, 256)
		s.abandoned[c] = make(map[int64]*abandonedReq)
		// Before it has seen a ballot, every client addresses n1.
		s.hints[c] = &hint{leader: FirstLeader}
	}
	for _, c := range cfg.Clients {
		s.wg.Add(1)
		go s.run(c, s.queues[c])
	}
	s.wg.Add(1)
	go s.retryAbandoned()
	return s
}

// Deliver routes an inbound message to the client it belongs to. Clients
// receive replies and the redirect a backup sends when it is handed a request
// it cannot serve; everything else is dropped. It satisfies transport.Inbox.
func (s *Set) Deliver(e msg.Envelope) {
	if e.Kind != msg.KReply && e.Kind != msg.KNack {
		return
	}
	// A reply for a timestamp its client has given up on is recorded here,
	// on the delivery goroutine, because the client thread may well be idle
	// (or busy with a later request) when it arrives.
	s.noteLate(e)
	ch, ok := s.inbox[e.Client]
	if !ok {
		return
	}
	select {
	case ch <- e:
	default:
	}
}

// Submit hands a transaction to its sender's client thread. The returned
// channel yields the outcome once the client has a reply or has given up.
func (s *Set) Submit(t msg.Txn) <-chan Outcome { return s.SubmitAs(t.From, t) }

// SubmitAs hands a transaction to a named client thread. The SmallBank
// benchmark needs it because its transactions name accounts rather than one of
// the ten clients, but they still have to be issued by a client, since the
// timestamps that make execution exactly-once are per client.
func (s *Set) SubmitAs(id string, t msg.Txn) <-chan Outcome {
	done := make(chan Outcome, 1)
	q, ok := s.queues[id]
	if !ok {
		done <- Outcome{Client: id, Txn: t, Result: "unknown client"}
		return done
	}
	q <- job{txn: t, done: done}
	return done
}

// Leader returns the node most recently reported as the leader to any client.
// It is the driver's fallback when no connected replica admits to being the
// leader; the clients themselves never route by it.
func (s *Set) Leader() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recent
}

// Hints returns each client's own believed leader.
func (s *Set) Hints() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.hints))
	for c, h := range s.hints {
		out[c] = h.leader
	}
	return out
}

// leaderOf returns the node client id believes is the leader.
func (s *Set) leaderOf(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.hints[id]; ok {
		return h.leader
	}
	return ""
}

// BeginSet tags requests submitted from now on with the given test-set
// number, so that a late outcome can name the set its request came from.
func (s *Set) BeginSet(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.curSet = n
}

// abandon records a request its client has just given up on.
func (s *Set) abandon(id string, t msg.Txn, ts int64, sends int, set int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tbl, ok := s.abandoned[id]
	if !ok {
		return
	}
	tbl[ts] = &abandonedReq{
		req:    Abandoned{Client: id, Txn: t, TS: ts, Set: set, Sends: sends},
		gaveUp: time.Now(),
	}
}

// noteLate attributes a reply to an abandoned request, if there is one with
// that timestamp whose outcome is still unknown. It is idempotent: the first
// reply for a timestamp wins, so the same late outcome is never reported
// twice, no matter how many copies of the reply arrive or which goroutine
// sees them.
func (s *Set) noteLate(e msg.Envelope) {
	if e.Kind != msg.KReply || e.Client == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tbl, ok := s.abandoned[e.Client]
	if !ok {
		return
	}
	a, ok := tbl[e.TS]
	if !ok || a.result != "" {
		return
	}
	a.result = e.Result
	s.late = append(s.late, LateOutcome{
		Abandoned: a.req, Result: e.Result, After: time.Since(a.gaveUp),
	})
}

// TakeLate returns the late outcomes that have arrived since it was last
// called, oldest first, and clears them.
func (s *Set) TakeLate() []LateOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.late
	s.late = nil
	return out
}

// Unresolved returns every abandoned request whose outcome is still unknown,
// in issue order.
func (s *Set) Unresolved() []Abandoned {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Abandoned
	for _, tbl := range s.abandoned {
		for _, a := range tbl {
			if a.result == "" {
				out = append(out, a.req)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TS < out[j].TS })
	return out
}

// Close stops the client goroutines.
func (s *Set) Close() {
	s.once.Do(func() {
		close(s.stop)
		for _, q := range s.queues {
			close(q)
		}
		s.wg.Wait()
	})
}

func (s *Set) run(id string, q chan job) {
	defer s.wg.Done()
	for j := range q {
		j.done <- s.execute(id, j.txn)
	}
}

// ack is what client id puts in the Ack field of a request with timestamp ts:
// its lowest timestamp whose outcome it does not know. That is ts itself
// unless an older request it gave up on is still unanswered. Replicas keep the
// replies at or above it and may drop the ones below.
func (s *Set) ack(id string, ts int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	low := ts
	for t, a := range s.abandoned[id] {
		if a.result == "" && t < low {
			low = t
		}
	}
	return low
}

// retryAbandoned re-broadcasts every abandoned request whose outcome is still
// unknown, every RetryEvery, until a reply for it arrives. This is the spec's
// "if the client does not receive a reply ... it broadcasts the request"
// carried on after the client has moved on to its next transaction: a replica
// that has decided the request answers from its reply table, and one that has
// not treats it as a retransmission, so the outcome is eventually learned
// even when the one reply the leader sent was lost.
func (s *Set) retryAbandoned() {
	defer s.wg.Done()
	t := time.NewTicker(s.cfg.RetryEvery)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		for _, a := range s.Unresolved() {
			req := msg.Request{Client: a.Client, TS: a.TS, Txn: a.Txn, Ack: s.ack(a.Client, a.TS)}
			s.broadcast(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req})
		}
	}
}

// set returns the test set requests are currently being issued in.
func (s *Set) set() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.curSet
}

func (s *Set) nextTS() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ts++
	return s.ts
}

// noteLeader updates one client's hint from the ballot on a message that
// client has just received. The spec has each client track the leader from the
// ballot in its replies, so the hints are per client and one client's reply
// never moves another client's hint. A ballot lower than the one the client
// already knows about is ignored: a lagging replica must not be able to send a
// client back to a leader that has already been replaced.
func (s *Set) noteLeader(id string, b msg.Ballot) {
	if b.IsZero() {
		return
	}
	leader := b.LeaderID()
	if leader == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.hints[id]
	if !ok || b.Cmp(h.ballot) < 0 {
		return
	}
	h.leader, h.ballot = leader, b
	s.recent = leader
}

// broadcast sends one envelope to every node. A client falls back to this when
// its timer expires, because it does not know which nodes are still alive.
func (s *Set) broadcast(e msg.Envelope) {
	for _, n := range s.cfg.Nodes {
		s.cfg.Send(n, e)
	}
}

// execute drives one request to completion: send to the believed leader, and
// on every timer expiry re-broadcast it to all nodes, until a matching reply
// arrives or the client gives up.
func (s *Set) execute(id string, t msg.Txn) Outcome {
	ts := s.nextTS()
	set := s.set()
	req := msg.Request{Client: id, TS: ts, Txn: t}
	env := msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: req}
	ch := s.inbox[id]
	// The latency of one request is a few hundred microseconds in process,
	// which time.Now cannot resolve on Windows (see internal/hrtime).
	start := hrtime.Now()

	// Replies left over from an earlier, abandoned request are not dropped on
	// the floor: they are the late outcome of that request.
	for drained := false; !drained; {
		select {
		case old := <-ch:
			s.noteLate(old)
		default:
			drained = true
		}
	}

	for sends := 1; ; sends++ {
		// Ack is recomputed on every send: an older abandoned request may
		// have been answered in the meantime.
		req.Ack = s.ack(id, ts)
		env.Req = req
		if to := s.leaderOf(id); sends == 1 && to != "" {
			s.cfg.Send(to, env)
		} else {
			// Timer expired (or this client has no hint at all): the client
			// does not know who is alive, so it broadcasts to every node.
			s.broadcast(env)
		}
		timer := time.NewTimer(s.cfg.Timeout)
		got := false
		var result string
		var value int
	wait:
		for {
			select {
			case rep := <-ch:
				if rep.Kind == msg.KNack {
					// A backup we addressed telling us who the leader is.
					// Update the hint and keep waiting for the real reply.
					s.noteLeader(id, rep.High)
					continue
				}
				s.noteLeader(id, rep.Ballot)
				if rep.TS == ts {
					got, result, value = true, rep.Result, rep.Value
					break wait
				}
				// A reply for a request this client already gave up on.
				s.noteLate(rep)
			case <-timer.C:
				break wait
			}
		}
		timer.Stop()
		if got {
			return Outcome{Client: id, Txn: t, TS: ts, Result: result, Value: value,
				Latency: hrtime.Since(start), Sends: sends}
		}
		if sends >= s.cfg.MaxSends {
			// Give up, but remember the timestamp: the request may still
			// commit later, and the reply must not be thrown away when it
			// finally arrives.
			s.abandon(id, t, ts, sends, set)
			return Outcome{Client: id, Txn: t, TS: ts, Result: NoReply,
				Latency: hrtime.Since(start), Sends: sends}
		}
	}
}
