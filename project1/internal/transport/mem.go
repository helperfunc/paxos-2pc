package transport

import (
	"sync"

	"paxosbank/internal/msg"
)

// Mem is an in-process transport: participants register an Inbox under their
// id and messages are handed straight to it on a delivery goroutine. It is
// used by the integration tests so that the whole system can be driven inside
// a single `go test -race` process.
type Mem struct {
	mu    sync.RWMutex
	boxes map[string]chan msg.Envelope
	hook  Hook
	wg    sync.WaitGroup
	done  chan struct{}
	once  sync.Once
}

// Hook inspects every message before it is queued for delivery; e.From is the
// sender and to is the destination. Returning false drops the message, which
// is how a test cuts a link or holds a message back - a hold-back hook keeps
// the copy it was handed and replays it later with Inject.
//
// A Hook runs on the sender's goroutine, so it must not block and must guard
// any state it shares with the test.
type Hook func(to string, e msg.Envelope) bool

// NewMem creates an empty in-process network.
func NewMem() *Mem {
	return &Mem{boxes: make(map[string]chan msg.Envelope), done: make(chan struct{})}
}

// Register attaches in as the inbox of participant id and starts its delivery
// goroutine.
func (m *Mem) Register(id string, in Inbox) {
	ch := make(chan msg.Envelope, 65536)
	m.mu.Lock()
	m.boxes[id] = ch
	m.mu.Unlock()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		for {
			select {
			case e := <-ch:
				in.Deliver(e)
			case <-m.done:
				return
			}
		}
	}()
}

// SetHook installs (or, with nil, removes) the delivery hook. Only tests use
// it; with no hook installed every message is delivered.
func (m *Mem) SetHook(h Hook) {
	m.mu.Lock()
	m.hook = h
	m.mu.Unlock()
}

// Send queues e for delivery to to. Unknown destinations and full queues are
// dropped, mirroring an unreliable network, and so are messages the delivery
// hook rejects.
func (m *Mem) Send(to string, e msg.Envelope) {
	m.mu.RLock()
	ch, ok := m.boxes[to]
	hook := m.hook
	m.mu.RUnlock()
	if !ok {
		return
	}
	if hook != nil && !hook(to, e) {
		return
	}
	select {
	case ch <- e:
	default:
	}
}

// Inject queues e for delivery to to without consulting the hook. It is the
// "deliver" half of a hold-back hook: a test that dropped a message earlier
// replays it here, in the order it chooses.
func (m *Mem) Inject(to string, e msg.Envelope) {
	m.mu.RLock()
	ch, ok := m.boxes[to]
	m.mu.RUnlock()
	if !ok {
		return
	}
	select {
	case ch <- e:
	default:
	}
}

// For returns the send side of the network as seen by participant self.
func (m *Mem) For(self string) Transport { return memView{m: m, self: self} }

// Close stops all delivery goroutines.
func (m *Mem) Close() error {
	m.once.Do(func() { close(m.done) })
	m.wg.Wait()
	return nil
}

type memView struct {
	m    *Mem
	self string
}

func (v memView) Send(to string, e msg.Envelope) {
	if to == v.self {
		return
	}
	v.m.Send(to, e)
}

func (v memView) Close() error { return nil }
