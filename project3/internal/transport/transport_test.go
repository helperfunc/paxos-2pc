package transport

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"shardbank/internal/msg"
)

type sink struct {
	mu  sync.Mutex
	got []*msg.Message
	ch  chan struct{}
}

func newSink() *sink { return &sink{ch: make(chan struct{}, 1024)} }

func (s *sink) handle(m *msg.Message) {
	s.mu.Lock()
	s.got = append(s.got, m)
	s.mu.Unlock()
	select {
	case s.ch <- struct{}{}:
	default:
	}
}

func (s *sink) wait(t *testing.T, n int) []*msg.Message {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		s.mu.Lock()
		if len(s.got) >= n {
			out := append([]*msg.Message(nil), s.got...)
			s.mu.Unlock()
			return out
		}
		s.mu.Unlock()
		select {
		case <-s.ch:
		case <-deadline:
			t.Fatalf("timed out waiting for %d messages", n)
		}
	}
}

func TestMemDeliversInOrder(t *testing.T) {
	net := NewNet()
	dst := newSink()
	a, err := NewMem(net, "n1", func(*msg.Message) {})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewMem(net, "n2", dst.handle)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	for i := 1; i <= 50; i++ {
		a.Send("n2", &msg.Message{Kind: msg.Accept, Seq: i})
	}
	got := dst.wait(t, 50)
	for i, m := range got[:50] {
		if m.Seq != i+1 {
			t.Fatalf("message %d has seq %d; FIFO order per pair is broken", i, m.Seq)
		}
	}
}

func TestMemDropSimulatesDisconnection(t *testing.T) {
	net := NewNet()
	dst := newSink()
	a, _ := NewMem(net, "n1", func(*msg.Message) {})
	defer a.Close()
	b, _ := NewMem(net, "n2", dst.handle)
	defer b.Close()

	net.SetDrop("n2", true)
	a.Send("n2", &msg.Message{Kind: msg.Heartbeat})
	time.Sleep(50 * time.Millisecond)
	dst.mu.Lock()
	n := len(dst.got)
	dst.mu.Unlock()
	if n != 0 {
		t.Fatalf("a dropped endpoint received %d messages", n)
	}
	net.SetDrop("n2", false)
	a.Send("n2", &msg.Message{Kind: msg.Heartbeat})
	dst.wait(t, 1)
}

func TestMemSendToUnknownEndpointIsSafe(t *testing.T) {
	net := NewNet()
	a, _ := NewMem(net, "n1", func(*msg.Message) {})
	defer a.Close()
	a.Send("nobody", &msg.Message{Kind: msg.Heartbeat})
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("no free port available: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestTCPRoundTrip(t *testing.T) {
	addrA, addrB := freePort(t), freePort(t)
	addrs := map[string]string{"n1": addrA, "n2": addrB}
	back := newSink()
	dst := newSink()

	a, err := NewTCP("n1", addrA, addrs, back.handle)
	if err != nil {
		t.Skipf("cannot listen on %s: %v", addrA, err)
	}
	defer a.Close()
	var b *TCP
	b, err = NewTCP("n2", addrB, addrs, func(m *msg.Message) {
		dst.handle(m)
		b.Send("n1", &msg.Message{Kind: msg.Accepted, Seq: m.Seq, Phase: m.Phase, Second: m.Second})
	})
	if err != nil {
		t.Skipf("cannot listen on %s: %v", addrB, err)
	}
	defer b.Close()

	for i := 1; i <= 20; i++ {
		a.Send("n2", &msg.Message{
			Kind:   msg.Accept,
			Seq:    i,
			Phase:  msg.Prep,
			Second: i%2 == 0,
			Txn:    msg.Txn{ID: fmt.Sprintf("t%d", i), Sender: i, Receiver: i + 1, Amount: 1},
			Entries: []msg.Entry{{
				Seq: i, Phase: msg.Prep, Ballot: msg.Ballot{Round: 1, Node: 1},
				Txn: msg.Txn{ID: fmt.Sprintf("t%d", i)},
			}},
		})
	}
	got := dst.wait(t, 20)
	for i, m := range got[:20] {
		if m.Seq != i+1 || m.Phase != msg.Prep {
			t.Fatalf("message %d = seq %d phase %v", i, m.Seq, m.Phase)
		}
		if len(m.Entries) != 1 || m.Entries[0].Txn.ID != fmt.Sprintf("t%d", i+1) {
			t.Fatalf("entries did not survive the round trip: %+v", m.Entries)
		}
		if m.Second != ((i+1)%2 == 0) {
			t.Fatalf("the Second flag did not survive: %+v", m)
		}
	}
	replies := back.wait(t, 20)
	if len(replies) < 20 {
		t.Fatalf("only %d replies came back", len(replies))
	}
}

func TestTCPCloseIsPrompt(t *testing.T) {
	addr := freePort(t)
	tr, err := NewTCP("n1", addr, map[string]string{}, func(*msg.Message) {})
	if err != nil {
		t.Skipf("cannot listen: %v", err)
	}
	// Open an inbound connection and leave it open: Close must not block on it.
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Skipf("cannot dial: %v", err)
	}
	defer c.Close()
	done := make(chan struct{})
	go func() { _ = tr.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked on a live inbound connection")
	}
}
