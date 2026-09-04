// Package transport moves Envelopes between replicas and the client process.
//
// Two implementations are provided: Mem, an in-process channel transport used
// by the integration tests, and RPC (see rpcnet.go), which uses net/rpc with
// gob over TCP and is what the real node processes use.
package transport

import "paxosbank/internal/msg"

// Inbox receives messages addressed to one participant.
type Inbox interface {
	Deliver(e msg.Envelope)
}

// InboxFunc adapts a function to the Inbox interface.
type InboxFunc func(e msg.Envelope)

// Deliver implements Inbox.
func (f InboxFunc) Deliver(e msg.Envelope) { f(e) }

// Transport is the send side available to one participant.
type Transport interface {
	// Send delivers e to the participant named to. Send never blocks and
	// never reports delivery failure: like a real network it may silently
	// drop the message.
	Send(to string, e msg.Envelope)
	// Close releases any resources held by the transport.
	Close() error
}
