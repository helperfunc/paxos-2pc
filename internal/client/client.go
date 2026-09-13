// Package client hosts the ten banking clients. All of them live in a single
// process, but each keeps its own timer, timestamp counter and view estimate,
// and each is closed-loop: it does not issue a request until the previous one
// has finished.
package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// Outcome is what a client reports back about one submitted request.
type Outcome struct {
	Req      *msg.Request
	OK       bool
	Result   string
	Balance  int
	View     int
	Replies  int
	Attempts int
	ReadPath string // "read-only", "consensus" or "read-only -> consensus"
	// Latency starts when the hub accepts an eligible request, before its
	// timestamp and signature, and ends at a verified reply quorum (or local
	// abandonment). Retries and read-only fallback keep the same start time;
	// producer staggering and waiting for a previous request are excluded.
	Latency time.Duration
	// GaveUp explains why a request was abandoned or a row was skipped. It is
	// empty for a request that was answered.
	GaveUp string
	// Skipped identifies a row that was never transmitted. Its request is an
	// unsigned description with timestamp zero, rather than a protocol request.
	Skipped bool
}

// String renders the outcome for the driver's per-set summary.
func (o Outcome) String() string {
	if o.Skipped {
		return fmt.Sprintf("%-14s %-8s SKIPPED (%s)", o.Req.String(), o.Req.Client, o.GaveUp)
	}
	if !o.OK {
		if o.GaveUp == "" {
			return fmt.Sprintf("%-14s %-8s NO REPLY after %d attempt(s)", o.Req.String(), o.Req.Client, o.Attempts)
		}
		return fmt.Sprintf("%-14s %-8s NO REPLY after %d attempt(s) (%s)",
			o.Req.String(), o.Req.Client, o.Attempts, o.GaveUp)
	}
	return fmt.Sprintf("%-14s %-8s %-28s balance(%s)=%-3d view=%d replies=%d attempts=%d %s (%.1fms)",
		o.Req.String(), o.Req.Client, o.Result, o.Req.Sender, o.Balance, o.View, o.Replies,
		o.Attempts, o.ReadPath, float64(o.Latency)/float64(time.Millisecond))
}

type inflight struct {
	req      *msg.Request
	readOnly bool // currently waiting on the read-only fast path
	fellBack bool
	replies  map[string]*msg.Reply
	// attempts counts transmissions, not timer expiries: it is 1 as soon as the
	// request has been sent once. The read-only multicast is an attempt like any
	// other, so a request that falls back to consensus carries its attempts with
	// it rather than starting a fresh budget.
	attempts int
	start    time.Time
	timer    *time.Timer
	gen      int
	done     chan Outcome
}

type state struct {
	id   string
	ts   int64
	view int
	cur  *inflight
	// A local abandonment is not a replica response. Keep this client halted
	// until the next reset instead of issuing another request on its behalf.
	halted string
}

// Hub owns the ten clients and the single client-side transport endpoint.
type Hub struct {
	mu      sync.Mutex
	tr      transport.Transport
	clients map[string]*state
	timeout time.Duration

	// The retry rule. A request is retransmitted on every timer expiry and is
	// abandoned only when the *system* has stopped answering, not merely when
	// this request has been slow:
	//
	//   * minAttempts is the floor. A request is never abandoned before it has
	//     been transmitted this many times.
	//   * stallWindow is the evidence. The hub remembers when it last saw a
	//     valid reply -- for any client, from any replica -- and a request may
	//     only be abandoned once the whole hub has been silent for that long.
	//     A cluster that is answering somebody is a cluster that is working,
	//     and a request that is merely queued behind that work must keep
	//     waiting.
	//   * maxAttempts is the backstop, so that a request cannot retransmit
	//     forever if the replicas answer other clients but never this one.
	//
	// The old rule was the floor alone: four expiries of a three second timer,
	// and a heavily loaded cluster that was still executing the backlog was
	// reported as "no reply". See the README's "Set 10 under load" section.
	minAttempts int
	stallWindow time.Duration
	maxAttempts int
	// lastReply is when the hub last accepted a reply from any replica for any
	// client. It is set by the flush, so a set that never gets an answer starts
	// its silence at the flush rather than at the epoch.
	lastReply time.Time

	// epoch is a local generation counter that invalidates the retransmission
	// timers armed before the last flush.
	epoch int
	// setEpoch is the driver-assigned identity of the test set. Every request
	// signs it and a reply that carries a different one is dropped: the flush
	// restarts each client's timestamp counter, so a reply from the previous
	// set otherwise answers the new set's first request exactly.
	setEpoch     int
	foreignEpoch int
	verbose      bool
}

// DefaultStallWindowPeriods is how many client timer periods of hub-wide
// silence a request needs before it may be abandoned.
const DefaultStallWindowPeriods = 4

// DefaultMaxAttempts is the hard cap on transmissions of a single request.
const DefaultMaxAttempts = 20

// New creates the client hub. timeout is the per-request client timer and
// minAttempts the number of transmissions below which no request is ever
// abandoned. The stall window and the attempt cap take their defaults here;
// SetTimings overrides all four.
func New(tr transport.Transport, timeout time.Duration, minAttempts int) *Hub {
	h := &Hub{
		tr:          tr,
		clients:     map[string]*state{},
		timeout:     timeout,
		minAttempts: minAttempts,
		stallWindow: DefaultStallWindowPeriods * timeout,
		maxAttempts: DefaultMaxAttempts,
		lastReply:   time.Now(),
	}
	for _, c := range msg.ClientIDs() {
		h.clients[c] = &state{id: c, view: 1}
	}
	tr.SetHandler(h.deliver)
	return h
}

// Reset clears every client's state and installs the set's epoch. It is called
// as part of the per-set flush, with the epoch the replicas were given.
func (h *Hub) Reset(verbose bool, epoch int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.epoch++
	h.setEpoch = epoch
	h.foreignEpoch = 0
	// The silence this set is measured against starts now, not at whatever the
	// previous set last heard.
	h.lastReply = time.Now()
	for _, c := range h.clients {
		if c.cur != nil {
			h.abandonLocked(c, c.cur, "client reset")
		}
		c.ts = 0
		c.view = 1
		c.cur = nil
		c.halted = ""
	}
	h.verbose = verbose
}

// ForeignEpochDrops reports how many replies belonging to another test set have
// been dropped since the last flush.
func (h *Hub) ForeignEpochDrops() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.foreignEpoch
}

// SetTimings adjusts the client timer and the three parameters of the retry
// rule. A stallWindow of zero means DefaultStallWindowPeriods client timer
// periods, and a maxAttempts of zero means DefaultMaxAttempts.
func (h *Hub) SetTimings(timeout time.Duration, minAttempts int, stallWindow time.Duration, maxAttempts int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.timeout = timeout
	h.minAttempts = minAttempts
	h.stallWindow = stallWindow
	if h.stallWindow <= 0 {
		h.stallWindow = DefaultStallWindowPeriods * timeout
	}
	h.maxAttempts = maxAttempts
	if h.maxAttempts <= 0 {
		h.maxAttempts = DefaultMaxAttempts
	}
}

// Generation identifies the current reset. A producer must capture it before
// starting work and use SubmitContext to keep old work out of a later reset.
func (h *Hub) Generation() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.epoch
}

// Submit issues one request in the current generation. Workload producers that
// can outlive a reset should use SubmitContext with a captured generation.
func (h *Hub) Submit(id string, t msg.ReqType, sender, receiver string, amount int) Outcome {
	return h.SubmitContext(context.Background(), h.Generation(), id, t, sender, receiver, amount)
}

// SubmitContext blocks until a replica quorum answers, the retry rule gives up,
// or ctx is cancelled. Cancellation stops retransmission before returning.
func (h *Hub) SubmitContext(ctx context.Context, generation int, id string, t msg.ReqType, sender, receiver string, amount int) Outcome {
	h.mu.Lock()
	newRequest := func() *msg.Request {
		return &msg.Request{
			Epoch:    h.setEpoch,
			Client:   id,
			Type:     t,
			Sender:   sender,
			Receiver: receiver,
			Amount:   amount,
		}
	}
	reject := func(reason string) Outcome {
		req := newRequest()
		h.mu.Unlock()
		return Outcome{Req: req, Skipped: true, GaveUp: reason}
	}
	if generation != h.epoch {
		return reject("submission belongs to an earlier reset")
	}
	if err := ctx.Err(); err != nil {
		return reject(err.Error())
	}
	c, ok := h.clients[id]
	if !ok {
		return reject("unknown client")
	}
	if c.halted != "" {
		return reject("previous request has no reply: " + c.halted)
	}
	if c.cur != nil {
		return reject("previous request is still awaiting a reply")
	}
	start := time.Now()
	c.ts++
	req := newRequest()
	req.Timestamp = c.ts
	req.Sig = keys.Sign(req)
	fl := &inflight{
		req:      req,
		readOnly: t.IsReadOnly(),
		replies:  map[string]*msg.Reply{},
		attempts: 1, // the dispatch below is the first attempt
		start:    start,
		done:     make(chan Outcome, 1),
	}
	c.cur = fl
	h.dispatchLocked(c, fl)
	h.armLocked(c, fl)
	h.mu.Unlock()
	select {
	case o := <-fl.done:
		return o
	case <-ctx.Done():
		h.mu.Lock()
		if c.cur == fl {
			h.abandonLocked(c, fl, ctx.Err().Error())
		}
		h.mu.Unlock()
		// A reply or reset may have won the race with cancellation. Return the
		// one outcome that completed this request, whichever happened first.
		return <-fl.done
	}
}

// dispatchLocked sends the request out according to the phase the client is in.
func (h *Hub) dispatchLocked(c *state, fl *inflight) {
	if fl.readOnly {
		// Read-only requests are multicast to every replica.
		for _, n := range msg.NodeIDs() {
			h.tr.Send(n, &msg.Envelope{Kind: msg.KindReadRequest, From: msg.ClientEndpoint, Request: fl.req})
		}
		return
	}
	if fl.attempts <= 1 && !fl.fellBack {
		// First attempt of a read-write request goes to the believed leader.
		h.tr.Send(msg.LeaderOf(c.view), &msg.Envelope{Kind: msg.KindRequest, From: msg.ClientEndpoint, Request: fl.req})
		return
	}
	// After a timeout the client broadcasts to all replicas.
	for _, n := range msg.NodeIDs() {
		h.tr.Send(n, &msg.Envelope{Kind: msg.KindRequest, From: msg.ClientEndpoint, Request: fl.req})
	}
}

func (h *Hub) armLocked(c *state, fl *inflight) {
	fl.gen++
	gen := fl.gen
	epoch := h.epoch
	id := c.id
	fl.timer = time.AfterFunc(h.timeout, func() { h.onTimeout(id, fl, gen, epoch) })
}

func (h *Hub) onTimeout(id string, expected *inflight, gen, epoch int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.epoch != epoch {
		return
	}
	c := h.clients[id]
	fl := c.cur
	if fl == nil || fl != expected || fl.gen != gen {
		return
	}
	if fl.readOnly {
		// Could not gather 2f+1 matching replies: retransmit as a regular
		// read-write request that goes through consensus. The read-only
		// multicast counted as an attempt and stays counted -- this is the same
		// request continuing on a different path, not a new one with a fresh
		// budget.
		fl.readOnly = false
		fl.fellBack = true
		fl.replies = map[string]*msg.Reply{}
		fl.attempts++
		if h.verbose {
			fmt.Printf("[client %s] read-only path timed out; retrying through consensus (attempt %d)\n",
				id, fl.attempts)
		}
		h.tr.Send(msg.LeaderOf(c.view), &msg.Envelope{Kind: msg.KindRequest, From: msg.ClientEndpoint, Request: fl.req})
		h.armLocked(c, fl)
		return
	}
	if why, give := h.giveUpLocked(fl); give {
		if h.verbose {
			fmt.Printf("[client %s] giving up on %s after %d attempt(s): %s\n",
				id, fl.req.String(), fl.attempts, why)
		}
		h.abandonLocked(c, fl, why)
		return
	}
	fl.attempts++
	if h.verbose {
		fmt.Printf("[client %s] timer expired (attempt %d); broadcasting %s to all replicas\n",
			id, fl.attempts, fl.req.String())
	}
	h.dispatchLocked(c, fl)
	h.armLocked(c, fl)
}

// giveUpLocked decides whether a request whose timer has just expired should be
// abandoned, and says why. A request is abandoned when it has had its floor of
// attempts *and* the whole hub has gone silent for the stall window, or when it
// hits the hard cap on attempts. Anything else is retransmitted: replies still
// arriving for other clients are evidence that the replicas are executing, and
// a request queued behind that work has not failed, it is waiting.
func (h *Hub) giveUpLocked(fl *inflight) (string, bool) {
	if fl.attempts >= h.maxAttempts {
		return fmt.Sprintf("attempt cap of %d reached", h.maxAttempts), true
	}
	if fl.attempts < h.minAttempts {
		return "", false
	}
	silent := time.Since(h.lastReply)
	if silent < h.stallWindow {
		return "", false
	}
	return fmt.Sprintf("no replica has answered any client for %s", silent.Round(time.Millisecond)), true
}

func readPath(fl *inflight) string {
	switch {
	case !fl.req.Type.IsReadOnly():
		return "consensus"
	case fl.fellBack:
		return "read-only -> consensus"
	default:
		return "read-only"
	}
}

func (h *Hub) finishLocked(c *state, fl *inflight, o Outcome) {
	if fl.timer != nil {
		fl.timer.Stop()
	}
	c.cur = nil
	fl.done <- o
}

func (h *Hub) abandonLocked(c *state, fl *inflight, reason string) {
	c.halted = reason
	h.finishLocked(c, fl, Outcome{
		Req: fl.req, Attempts: fl.attempts, GaveUp: reason,
		View: c.view, ReadPath: readPath(fl), Latency: time.Since(fl.start),
	})
}

// deliver handles one reply.
func (h *Hub) deliver(env *msg.Envelope) {
	if env == nil || env.Kind != msg.KindReply || env.Reply == nil {
		return
	}
	r := env.Reply
	h.mu.Lock()
	defer h.mu.Unlock()
	if !msg.IsReplica(r.From) || !keys.Verify(r, r.Sig) {
		if h.verbose {
			fmt.Printf("[client] dropped REPLY from %s: unknown replica or invalid signature\n", r.From)
		}
		return
	}
	if r.Epoch != h.setEpoch {
		h.foreignEpoch++
		if h.verbose {
			fmt.Printf("[client] dropped REPLY from %s: epoch %d, this set is epoch %d\n",
				r.From, r.Epoch, h.setEpoch)
		}
		return
	}
	// The progress signal the retry rule runs on. It is recorded before the
	// reply is matched against anything, because a reply for another client, or
	// a late reply for a request this client has already abandoned, is just as
	// good evidence that the replicas are executing and answering.
	h.lastReply = time.Now()
	c, ok := h.clients[r.Client]
	if !ok || c.cur == nil {
		return
	}
	fl := c.cur
	if r.Timestamp != fl.req.Timestamp || r.ReadOnly != fl.readOnly {
		return
	}
	fl.replies[r.From] = r
	need := msg.WeakQuorum
	if fl.readOnly {
		need = msg.Quorum
	}
	counts := map[string]int{}
	for _, rep := range fl.replies {
		counts[rep.Outcome()]++
	}
	for outcome, cnt := range counts {
		if cnt < need {
			continue
		}
		var winner *msg.Reply
		view := 0
		for _, rep := range fl.replies {
			if rep.Outcome() != outcome {
				continue
			}
			if winner == nil {
				winner = rep
			}
			if rep.View > view {
				view = rep.View
			}
		}
		if view > c.view {
			c.view = view
		}
		h.finishLocked(c, fl, Outcome{
			Req: fl.req, OK: true, Result: winner.Result, Balance: winner.Balance,
			View: view, Replies: cnt, Attempts: fl.attempts,
			ReadPath: readPath(fl), Latency: time.Since(fl.start),
		})
		return
	}
}
