// Package client hosts the ten banking clients. All of them live in a single
// process, but each keeps its own timer, timestamp counter and view estimate,
// and each is closed-loop: it does not issue a request until the previous one
// has finished.
package client

import (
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
	Latency  time.Duration
}

// String renders the outcome for the driver's per-set summary.
func (o Outcome) String() string {
	if !o.OK {
		return fmt.Sprintf("%-14s %-8s NO REPLY after %d attempt(s)", o.Req.String(), o.Req.Client, o.Attempts)
	}
	return fmt.Sprintf("%-14s %-8s %-28s balance(%s)=%-3d view=%d replies=%d attempts=%d %s (%.0fms)",
		o.Req.String(), o.Req.Client, o.Result, o.Req.Sender, o.Balance, o.View, o.Replies,
		o.Attempts, o.ReadPath, float64(o.Latency.Microseconds())/1000.0)
}

type inflight struct {
	req      *msg.Request
	readOnly bool // currently waiting on the read-only fast path
	fellBack bool
	replies  map[string]*msg.Reply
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
}

// Hub owns the ten clients and the single client-side transport endpoint.
type Hub struct {
	mu         sync.Mutex
	tr         transport.Transport
	clients    map[string]*state
	timeout    time.Duration
	maxRetries int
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

// New creates the client hub. timeout is the per-request client timer and
// maxRetries the number of expiries after which a client gives up.
func New(tr transport.Transport, timeout time.Duration, maxRetries int) *Hub {
	h := &Hub{
		tr:         tr,
		clients:    map[string]*state{},
		timeout:    timeout,
		maxRetries: maxRetries,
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
	for _, c := range h.clients {
		if c.cur != nil {
			// Unblock a Submit that is still waiting, so that a set which was
			// cut short by the deadline cannot leak a goroutine.
			if c.cur.timer != nil {
				c.cur.timer.Stop()
			}
			c.cur.done <- Outcome{Req: c.cur.req, OK: false, Attempts: c.cur.attempts,
				ReadPath: readPath(c.cur), Latency: time.Since(c.cur.start)}
		}
		c.ts = 0
		c.view = 1
		c.cur = nil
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

// SetTimings adjusts the client timer and retry bound.
func (h *Hub) SetTimings(timeout time.Duration, maxRetries int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.timeout = timeout
	h.maxRetries = maxRetries
}

// Submit issues one request on behalf of client id and blocks until the
// request completes or the client gives up.
func (h *Hub) Submit(id string, t msg.ReqType, sender, receiver string, amount int) Outcome {
	h.mu.Lock()
	c, ok := h.clients[id]
	if !ok {
		h.mu.Unlock()
		return Outcome{}
	}
	c.ts++
	req := &msg.Request{
		Epoch:     h.setEpoch,
		Client:    id,
		Type:      t,
		Sender:    sender,
		Receiver:  receiver,
		Amount:    amount,
		Timestamp: c.ts,
	}
	req.Sig = keys.Sign(req)
	fl := &inflight{
		req:      req,
		readOnly: t == msg.OpRead,
		replies:  map[string]*msg.Reply{},
		attempts: 0,
		start:    time.Now(),
		done:     make(chan Outcome, 1),
	}
	c.cur = fl
	h.dispatchLocked(c, fl)
	h.armLocked(c, fl)
	h.mu.Unlock()
	return <-fl.done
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
	if fl.attempts == 0 {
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
	fl.timer = time.AfterFunc(h.timeout, func() { h.onTimeout(id, gen, epoch) })
}

func (h *Hub) onTimeout(id string, gen, epoch int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.epoch != epoch {
		return
	}
	c := h.clients[id]
	fl := c.cur
	if fl == nil || fl.gen != gen {
		return
	}
	fl.attempts++
	if fl.readOnly {
		// Could not gather 2f+1 matching replies: retransmit as a regular
		// read-write request that goes through consensus.
		fl.readOnly = false
		fl.fellBack = true
		fl.replies = map[string]*msg.Reply{}
		fl.attempts = 0
		if h.verbose {
			fmt.Printf("[client %s] read-only path timed out; retrying through consensus\n", id)
		}
		h.tr.Send(msg.LeaderOf(c.view), &msg.Envelope{Kind: msg.KindRequest, From: msg.ClientEndpoint, Request: fl.req})
		h.armLocked(c, fl)
		return
	}
	if fl.attempts >= h.maxRetries {
		h.finishLocked(c, fl, Outcome{
			Req: fl.req, OK: false, Attempts: fl.attempts,
			View: c.view, ReadPath: readPath(fl), Latency: time.Since(fl.start),
		})
		return
	}
	if h.verbose {
		fmt.Printf("[client %s] timer expired (attempt %d); broadcasting %s to all replicas\n",
			id, fl.attempts, fl.req.String())
	}
	h.dispatchLocked(c, fl)
	h.armLocked(c, fl)
}

func readPath(fl *inflight) string {
	switch {
	case fl.req.Type != msg.OpRead:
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

// deliver handles one reply.
func (h *Hub) deliver(env *msg.Envelope) {
	if env.Kind != msg.KindReply || env.Reply == nil {
		return
	}
	r := env.Reply
	h.mu.Lock()
	defer h.mu.Unlock()
	if !keys.Verify(r, r.Sig) {
		if h.verbose {
			fmt.Printf("[client] dropped REPLY from %s: invalid signature\n", r.From)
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
			View: view, Replies: cnt, Attempts: fl.attempts + 1,
			ReadPath: readPath(fl), Latency: time.Since(fl.start),
		})
		return
	}
}
