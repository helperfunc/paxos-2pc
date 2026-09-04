package transport

import (
	"sync"

	"pbftbank/internal/msg"
)

// Network is an in-process message bus. It is used by the integration tests so
// that a whole test set can be replayed without spawning processes.
type Network struct {
	mu        sync.RWMutex
	endpoints map[string]*MemTransport
}

// NewNetwork creates an empty in-process network.
func NewNetwork() *Network {
	return &Network{endpoints: map[string]*MemTransport{}}
}

// Endpoint registers and returns the endpoint named id.
func (n *Network) Endpoint(id string) *MemTransport {
	n.mu.Lock()
	defer n.mu.Unlock()
	if t, ok := n.endpoints[id]; ok {
		return t
	}
	t := &MemTransport{id: id, net: n, in: newQueue()}
	t.wg.Add(1)
	go t.loop()
	n.endpoints[id] = t
	return t
}

// Close shuts every endpoint down.
func (n *Network) Close() {
	n.mu.Lock()
	eps := make([]*MemTransport, 0, len(n.endpoints))
	for _, t := range n.endpoints {
		eps = append(eps, t)
	}
	n.endpoints = map[string]*MemTransport{}
	n.mu.Unlock()
	for _, t := range eps {
		t.Close()
	}
}

func (n *Network) lookup(id string) *MemTransport {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.endpoints[id]
}

// MemTransport is one endpoint of an in-process Network.
type MemTransport struct {
	id  string
	net *Network
	in  *queue
	wg  sync.WaitGroup

	hmu sync.RWMutex
	h   Handler
}

// ID implements Transport.
func (t *MemTransport) ID() string { return t.id }

// SetHandler implements Transport.
func (t *MemTransport) SetHandler(h Handler) {
	t.hmu.Lock()
	t.h = h
	t.hmu.Unlock()
}

// Send implements Transport.
func (t *MemTransport) Send(to string, env *msg.Envelope) {
	dst := t.net.lookup(to)
	if dst == nil {
		return
	}
	dst.in.push(env)
}

// Close implements Transport.
func (t *MemTransport) Close() {
	t.in.close()
	t.wg.Wait()
}

func (t *MemTransport) loop() {
	defer t.wg.Done()
	for {
		e, ok := t.in.pop()
		if !ok {
			return
		}
		t.hmu.RLock()
		h := t.h
		t.hmu.RUnlock()
		if h != nil {
			h(e)
		}
	}
}
