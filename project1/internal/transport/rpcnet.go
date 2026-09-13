package transport

import (
	"net"
	"net/rpc"
	"sync"
	"time"

	"paxosbank/internal/msg"
)

// DeliverService is the net/rpc service every participant exposes so that
// peers can push protocol messages to it. It is registered under the name
// "Net", so the remote method is "Net.Deliver".
type DeliverService struct{ in Inbox }

// NewDeliverService wraps in so it can be registered with net/rpc.
func NewDeliverService(in Inbox) *DeliverService { return &DeliverService{in: in} }

// Deliver hands one envelope to the local participant.
func (d *DeliverService) Deliver(e msg.Envelope, ok *bool) error {
	d.in.Deliver(e)
	*ok = true
	return nil
}

// Serve registers the given net/rpc receivers on a fresh server and starts
// accepting gob-over-TCP connections on addr. It returns the listener so the
// caller can shut it down.
func Serve(addr string, receivers map[string]any) (net.Listener, error) {
	srv := rpc.NewServer()
	for name, rcvr := range receivers {
		if err := srv.RegisterName(name, rcvr); err != nil {
			return nil, err
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()
	return ln, nil
}

// RPC is the send side of the gob-over-TCP transport. Each destination gets a
// bounded queue and a writer goroutine, so Send is non-blocking and can safely
// be called while the node holds its state lock.
type RPC struct {
	self  string
	addrs map[string]string

	mu     sync.Mutex
	queues map[string]chan msg.Envelope
	closed bool
	done   chan struct{}
	wg     sync.WaitGroup
}

// NewRPC builds a transport for participant self. addrs maps participant ids
// (node ids and msg.ClientID) to "host:port" strings.
func NewRPC(self string, addrs map[string]string) *RPC {
	cp := make(map[string]string, len(addrs))
	for k, v := range addrs {
		cp[k] = v
	}
	return &RPC{
		self:   self,
		addrs:  cp,
		queues: make(map[string]chan msg.Envelope),
		done:   make(chan struct{}),
	}
}

// Send queues e for delivery to to.
func (t *RPC) Send(to string, e msg.Envelope) {
	if to == t.self {
		return
	}
	addr, ok := t.addrs[to]
	if !ok {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	q, ok := t.queues[to]
	if !ok {
		q = make(chan msg.Envelope, 8192)
		t.queues[to] = q
		t.wg.Add(1)
		go t.writer(addr, q)
	}
	t.mu.Unlock()
	select {
	case q <- e:
	default: // queue full: drop, as a congested network would
	}
}

func (t *RPC) writer(addr string, q chan msg.Envelope) {
	defer t.wg.Done()
	var cl *rpc.Client
	defer func() {
		if cl != nil {
			cl.Close()
		}
	}()
	for {
		select {
		case <-t.done:
			return
		case e := <-q:
			if cl == nil {
				conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
				if err != nil {
					continue // drop this message; try again on the next one
				}
				cl = rpc.NewClient(conn)
			}
			var ok bool
			if err := cl.Call("Net.Deliver", e, &ok); err != nil {
				cl.Close()
				cl = nil
			}
		}
	}
}

// Close stops all writer goroutines.
func (t *RPC) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	close(t.done)
	t.mu.Unlock()
	t.wg.Wait()
	return nil
}
