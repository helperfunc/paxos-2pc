// Package transport moves msg.Message values between processes.
//
// Two implementations are provided:
//
//   - TCP: one persistent TCP connection per ordered pair of endpoints with a
//     streaming gob encoder.  Sends are fire-and-forget (no reply is awaited),
//     which models an asynchronous message-passing network and keeps the
//     leader's pipeline from blocking.  FIFO order per directed pair is
//     preserved because each destination has a single writer goroutine.
//   - Mem: the same semantics inside one process, used by the tests.
package transport

import (
	"bufio"
	"encoding/gob"
	"errors"
	"net"
	"sync"
	"time"

	"shardbank/internal/msg"
)

// Handler consumes a delivered message.  It must not block for long: it runs
// on the receiving endpoint's delivery goroutine.
type Handler func(*msg.Message)

// Transport is the network abstraction used by nodes, the client and the
// driver.
type Transport interface {
	// Send delivers m to the endpoint named to, best effort.
	Send(to string, m *msg.Message)
	// Addr reports the local address (may be empty for Mem).
	Addr() string
	// Close releases all resources.
	Close() error
}

const sendQueue = 4096

// ---------------------------------------------------------------- TCP -----

type peer struct {
	addr string
	ch   chan *msg.Message
	done chan struct{}
	once sync.Once
}

// TCP is the inter-process transport.
type TCP struct {
	id    string
	ln    net.Listener
	addrs map[string]string
	h     Handler

	mu     sync.Mutex
	peers  map[string]*peer
	conns  map[net.Conn]struct{} // accepted connections, closed on shutdown
	closed bool
	wg     sync.WaitGroup
}

// NewTCP starts a listener on listenAddr and returns a transport that can
// reach every endpoint named in addrs.
func NewTCP(id, listenAddr string, addrs map[string]string, h Handler) (*TCP, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	t := &TCP{id: id, ln: ln, addrs: copyAddrs(addrs), h: h,
		peers: map[string]*peer{}, conns: map[net.Conn]struct{}{}}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

func copyAddrs(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SetAddrs replaces the endpoint directory (used when the driver learns the
// final port assignment).
func (t *TCP) SetAddrs(addrs map[string]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.addrs = copyAddrs(addrs)
}

// Addr returns the bound listen address.
func (t *TCP) Addr() string { return t.ln.Addr().String() }

func (t *TCP) accept() {
	defer t.wg.Done()
	for {
		c, err := t.ln.Accept()
		if err != nil {
			return
		}
		t.wg.Add(1)
		go t.reader(c)
	}
}

func (t *TCP) reader(c net.Conn) {
	defer t.wg.Done()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		c.Close()
		return
	}
	t.conns[c] = struct{}{}
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		delete(t.conns, c)
		t.mu.Unlock()
		c.Close()
	}()
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	dec := gob.NewDecoder(bufio.NewReaderSize(c, 64<<10))
	for {
		var m msg.Message
		if err := dec.Decode(&m); err != nil {
			return
		}
		t.h(&m)
	}
}

// Send queues m for delivery to the named endpoint.
func (t *TCP) Send(to string, m *msg.Message) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	p, ok := t.peers[to]
	if !ok {
		addr, known := t.addrs[to]
		if !known {
			t.mu.Unlock()
			return
		}
		p = &peer{addr: addr, ch: make(chan *msg.Message, sendQueue), done: make(chan struct{})}
		t.peers[to] = p
		t.wg.Add(1)
		go t.writer(p)
	}
	t.mu.Unlock()
	select {
	case p.ch <- m:
	default: // queue full: drop, exactly as a congested network would
	}
}

func (t *TCP) writer(p *peer) {
	defer t.wg.Done()
	var (
		c   net.Conn
		enc *gob.Encoder
		bw  *bufio.Writer
	)
	defer func() {
		if c != nil {
			c.Close()
		}
	}()
	for {
		var m *msg.Message
		select {
		case <-p.done:
			return
		case m = <-p.ch:
		}
		for c == nil {
			var err error
			d := net.Dialer{Timeout: 500 * time.Millisecond}
			c, err = d.Dial("tcp", p.addr)
			if err != nil {
				c = nil
				select {
				case <-p.done:
					return
				case <-time.After(50 * time.Millisecond):
				}
				continue
			}
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			bw = bufio.NewWriterSize(c, 64<<10)
			enc = gob.NewEncoder(bw)
		}
		if err := enc.Encode(m); err != nil {
			c.Close()
			c, enc, bw = nil, nil, nil
			continue
		}
		// Coalesce anything already queued before flushing.
	drain:
		for {
			select {
			case n := <-p.ch:
				if err := enc.Encode(n); err != nil {
					break drain
				}
			default:
				break drain
			}
		}
		if bw != nil {
			if err := bw.Flush(); err != nil {
				c.Close()
				c, enc, bw = nil, nil, nil
			}
		}
	}
}

// Close shuts the listener and all peer connections down.
func (t *TCP) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	for _, p := range t.peers {
		p.once.Do(func() { close(p.done) })
	}
	for c := range t.conns {
		_ = c.Close() // unblocks the reader goroutine
	}
	t.mu.Unlock()
	err := t.ln.Close()
	t.wg.Wait()
	return err
}

// ---------------------------------------------------------------- Mem -----

// Filter inspects a message on its way to the endpoint named to.  Returning
// false holds the message back: it is not delivered, and the test that
// installed the filter may hand it over later with Deliver.  It is a test
// hook -- the nil filter, which is the default, delivers everything -- and it
// runs on the sending goroutine, so it must not block.
type Filter func(to string, m *msg.Message) bool

// Net is an in-process network shared by Mem transports.
type Net struct {
	mu     sync.RWMutex
	ends   map[string]*Mem
	drops  map[string]bool
	filter Filter
}

// NewNet creates an empty in-process network.
func NewNet() *Net { return &Net{ends: map[string]*Mem{}, drops: map[string]bool{}} }

// SetDrop makes every message to and from id disappear (link-level failure).
func (n *Net) SetDrop(id string, drop bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.drops[id] = drop
}

// SetFilter installs f, or removes the current filter when f is nil.
func (n *Net) SetFilter(f Filter) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.filter = f
}

// Deliver hands m straight to the endpoint named to, bypassing the filter.
// Tests use it to release a message the filter held back.
func (n *Net) Deliver(to string, m *msg.Message) {
	n.mu.RLock()
	dst, ok := n.ends[to]
	n.mu.RUnlock()
	if ok {
		dst.deliver(m)
	}
}

// Mem is an in-process transport endpoint.
type Mem struct {
	id  string
	net *Net
	h   Handler

	mu     sync.Mutex
	q      chan *msg.Message
	done   chan struct{}
	closed bool
	wg     sync.WaitGroup
}

// ErrUnknownEndpoint is returned when registering a duplicate id.
var ErrUnknownEndpoint = errors.New("transport: duplicate endpoint")

// NewMem registers id on the network n.
func NewMem(n *Net, id string, h Handler) (*Mem, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, dup := n.ends[id]; dup {
		return nil, ErrUnknownEndpoint
	}
	m := &Mem{id: id, net: n, h: h, q: make(chan *msg.Message, sendQueue), done: make(chan struct{})}
	n.ends[id] = m
	m.wg.Add(1)
	go m.loop()
	return m, nil
}

func (m *Mem) loop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.done:
			return
		case x := <-m.q:
			m.h(x)
		}
	}
}

// Addr reports the endpoint name.
func (m *Mem) Addr() string { return m.id }

// Send hands msg to the destination endpoint's delivery goroutine.
func (m *Mem) Send(to string, x *msg.Message) {
	m.net.mu.RLock()
	dst, ok := m.net.ends[to]
	drop := m.net.drops[to] || m.net.drops[m.id]
	f := m.net.filter
	m.net.mu.RUnlock()
	if !ok || drop {
		return
	}
	if f != nil && !f(to, x) {
		return
	}
	dst.deliver(x)
}

// deliver queues x on the endpoint's delivery goroutine.
func (m *Mem) deliver(x *msg.Message) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return
	}
	select {
	case m.q <- x:
	default:
	}
}

// Close removes the endpoint from the network.
func (m *Mem) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	close(m.done)
	m.mu.Unlock()
	m.net.mu.Lock()
	delete(m.net.ends, m.id)
	m.net.mu.Unlock()
	m.wg.Wait()
	return nil
}
