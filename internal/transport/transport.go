// Package transport moves envelopes between endpoints. Two implementations
// are provided: an in-process one used by the tests and a net/rpc one used by
// the real seven-process deployment.
package transport

import (
	"sync"

	"pbftbank/internal/msg"
)

// Handler consumes one delivered envelope.
type Handler func(env *msg.Envelope)

// Transport is the endpoint abstraction used by replicas and clients.
type Transport interface {
	// ID is the name of this endpoint.
	ID() string
	// SetHandler installs the callback invoked for each inbound envelope.
	SetHandler(h Handler)
	// Send delivers env to the named endpoint. It never blocks and never
	// fails visibly: an unreachable peer simply drops the message, which is
	// the behaviour of the unreliable network the protocol assumes.
	Send(to string, env *msg.Envelope)
	// Close releases the endpoint.
	Close()
}

// queue is an unbounded FIFO. An unbounded queue matters because replicas send
// while holding their state lock; a bounded channel could deadlock.
type queue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []*msg.Envelope
	closed bool
}

func newQueue() *queue {
	q := &queue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *queue) push(e *msg.Envelope) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.items = append(q.items, e)
	q.mu.Unlock()
	q.cond.Signal()
}

// pop blocks until an item is available or the queue is closed. The second
// result is false once the queue is closed and drained.
func (q *queue) pop() (*msg.Envelope, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 && !q.closed {
		q.cond.Wait()
	}
	if len(q.items) == 0 {
		return nil, false
	}
	e := q.items[0]
	q.items = q.items[1:]
	return e, true
}

func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Broadcast()
}
