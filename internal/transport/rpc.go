package transport

import (
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"

	"pbftbank/internal/msg"
)

// ControlFunc handles an administrative request arriving over RPC.
type ControlFunc func(req msg.ControlReq) msg.ControlResp

// Peer is the net/rpc service exposed by every endpoint.
type Peer struct {
	owner *RPCTransport
}

// Deliver accepts one protocol message.
func (p *Peer) Deliver(env *msg.Envelope, ack *bool) error {
	p.owner.hmu.RLock()
	h := p.owner.h
	p.owner.hmu.RUnlock()
	if h != nil {
		h(env)
	}
	*ack = true
	return nil
}

// Control accepts one administrative request.
func (p *Peer) Control(req *msg.ControlReq, resp *msg.ControlResp) error {
	if p.owner.control == nil {
		return errors.New("endpoint does not accept control requests")
	}
	*resp = p.owner.control(*req)
	return nil
}

// RPCTransport is a TCP endpoint speaking net/rpc with gob encoding.
type RPCTransport struct {
	id      string
	addr    string
	peers   map[string]string
	ln      net.Listener
	srv     *rpc.Server
	control ControlFunc

	hmu sync.RWMutex
	h   Handler

	omu    sync.Mutex
	out    map[string]*sender
	done   chan struct{}
	wg     sync.WaitGroup
	closed sync.Once
}

// NewRPC starts a listener on addr and returns the endpoint. peers maps peer
// identities to their addresses.
func NewRPC(id, addr string, peers map[string]string, control ControlFunc) (*RPCTransport, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	t := &RPCTransport{
		id:      id,
		addr:    ln.Addr().String(),
		peers:   peers,
		ln:      ln,
		srv:     rpc.NewServer(),
		control: control,
		out:     map[string]*sender{},
		done:    make(chan struct{}),
	}
	if err := t.srv.RegisterName("Peer", &Peer{owner: t}); err != nil {
		_ = ln.Close()
		return nil, err
	}
	t.wg.Add(1)
	go t.accept()
	return t, nil
}

// Addr reports the address actually bound.
func (t *RPCTransport) Addr() string { return t.addr }

// ID implements Transport.
func (t *RPCTransport) ID() string { return t.id }

// SetHandler implements Transport.
func (t *RPCTransport) SetHandler(h Handler) {
	t.hmu.Lock()
	t.h = h
	t.hmu.Unlock()
}

// Send implements Transport.
func (t *RPCTransport) Send(to string, env *msg.Envelope) {
	addr, ok := t.peers[to]
	if !ok {
		return
	}
	t.omu.Lock()
	// A message can arrive while the endpoint is shutting down: a replica is
	// still serving inbound calls when its parent pipe closes. Close signals
	// done before it takes this lock, so checking here is what keeps a new
	// sender goroutine from being added to the wait group after Close has
	// started waiting on it.
	select {
	case <-t.done:
		t.omu.Unlock()
		return
	default:
	}
	s, ok := t.out[to]
	if !ok {
		s = &sender{addr: addr, q: newQueue(), done: t.done}
		t.out[to] = s
		t.wg.Add(1)
		go func() { defer t.wg.Done(); s.loop() }()
	}
	t.omu.Unlock()
	s.q.push(env)
}

// Close implements Transport. It may be called more than once and from more
// than one goroutine: 'pbftbank run' closes the cluster from its signal
// handler as well as on the way out of the normal path.
func (t *RPCTransport) Close() {
	t.closed.Do(func() {
		close(t.done)
		_ = t.ln.Close()
		t.omu.Lock()
		for _, s := range t.out {
			s.q.close()
		}
		t.omu.Unlock()
		t.wg.Wait()
	})
}

func (t *RPCTransport) accept() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.done:
				return
			default:
			}
			return
		}
		go t.srv.ServeConn(conn)
	}
}

// sender owns one outbound connection and preserves FIFO order towards it.
type sender struct {
	addr string
	q    *queue
	done chan struct{}
	cl   *rpc.Client
}

func (s *sender) loop() {
	defer func() {
		if s.cl != nil {
			_ = s.cl.Close()
		}
	}()
	for {
		env, ok := s.q.pop()
		if !ok {
			return
		}
		s.deliver(env)
	}
}

func (s *sender) deliver(env *msg.Envelope) {
	for attempt := 0; attempt < 2; attempt++ {
		if s.cl == nil {
			cl, err := rpc.Dial("tcp", s.addr)
			if err != nil {
				select {
				case <-s.done:
					return
				case <-time.After(20 * time.Millisecond):
				}
				continue
			}
			s.cl = cl
		}
		var ack bool
		if err := s.cl.Call("Peer.Deliver", env, &ack); err != nil {
			_ = s.cl.Close()
			s.cl = nil
			continue
		}
		return
	}
}

// Dial opens an RPC client used for administrative calls.
func Dial(addr string, timeout time.Duration) (*rpc.Client, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	return rpc.NewClient(conn), nil
}
