package client_test

import (
	"sync"
	"testing"
	"time"

	"paxosbank/internal/client"
	"paxosbank/internal/msg"
)

// sent is one call the client set made to the network.
type sent struct {
	node string
	env  msg.Envelope
}

// newSet builds a client set whose sends are captured on a channel. The timer
// is long enough that nothing in these tests ever expires: every request is
// finished by an explicit Deliver.
func newSet(t *testing.T, clients ...string) (*client.Set, chan sent) {
	t.Helper()
	ch := make(chan sent, 64)
	s := client.New(client.Config{
		Clients:  clients,
		Nodes:    []string{"n1", "n2", "n3", "n4", "n5"},
		Timeout:  30 * time.Second,
		MaxSends: 5,
		Send:     func(node string, e msg.Envelope) { ch <- sent{node, e} },
	})
	t.Cleanup(s.Close)
	return s, ch
}

// nextSend waits for the next transmission the client set makes.
func nextSend(t *testing.T, ch chan sent) sent {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the client to send a request")
	}
	return sent{}
}

// reply answers the request captured in s, carrying ballot b.
func reply(set *client.Set, s sent, b msg.Ballot) {
	set.Deliver(msg.Envelope{
		Kind: msg.KReply, Ballot: b, TS: s.env.Req.TS,
		Client: s.env.Req.Client, Result: msg.ResultSuccess,
	})
}

// TestPerClientLeaderHint checks that each client tracks the leader on its own:
// a reply to client A moves A's hint and leaves B's alone.
func TestPerClientLeaderHint(t *testing.T) {
	s, ch := newSet(t, "A", "B")

	if got := s.Hints(); got["A"] != client.FirstLeader || got["B"] != client.FirstLeader {
		t.Fatalf("initial hints = %v, want both %s", got, client.FirstLeader)
	}

	// A's first request goes to n1, and its reply names n2 as the leader.
	doneA := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	first := nextSend(t, ch)
	if first.node != "n1" {
		t.Errorf("A's first request went to %s, want n1", first.node)
	}
	reply(s, first, msg.Ballot{Round: 3, Node: 2})
	if o := <-doneA; o.Result != msg.ResultSuccess {
		t.Fatalf("A's outcome = %q, want success", o.Result)
	}

	if got := s.Hints(); got["A"] != "n2" {
		t.Errorf("A's hint = %s, want n2 after a reply carrying (3,n2)", got["A"])
	} else if got["B"] != client.FirstLeader {
		t.Errorf("B's hint = %s, want n1: one client's reply must not move another's hint",
			got["B"])
	}

	// B has heard nothing, so it still addresses n1.
	doneB := s.Submit(msg.Txn{From: "B", To: "A", Amt: 1})
	bFirst := nextSend(t, ch)
	if bFirst.node != "n1" {
		t.Errorf("B's request went to %s, want n1", bFirst.node)
	}
	reply(s, bFirst, msg.Ballot{Round: 3, Node: 2})
	<-doneB

	// A's next request goes straight to the leader it learned about.
	doneA2 := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	second := nextSend(t, ch)
	if second.node != "n2" {
		t.Errorf("A's second request went to %s, want n2", second.node)
	}
	reply(s, second, msg.Ballot{Round: 3, Node: 2})
	<-doneA2
}

// TestHintFollowsRedirect checks that a NACK from a backup updates the hint
// without being mistaken for the reply.
func TestHintFollowsRedirect(t *testing.T) {
	s, ch := newSet(t, "A")

	done := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	first := nextSend(t, ch)

	// n1 is not the leader any more and says so. The client must keep waiting.
	s.Deliver(msg.Envelope{
		Kind: msg.KNack, From: "n1", High: msg.Ballot{Round: 7, Node: 4}, Client: "A",
	})
	// The inbox is one ordered channel, so by the time the reply below has
	// been consumed the redirect above has been processed too. A zero ballot
	// on the reply leaves the hint exactly where the redirect put it.
	reply(s, first, msg.Ballot{})
	if o := <-done; o.Result != msg.ResultSuccess || o.Sends != 1 {
		t.Fatalf("outcome = %+v, want one send and success: a redirect is not a reply", o)
	}
	if got := s.Hints()["A"]; got != "n4" {
		t.Errorf("hint = %s, want n4 after a redirect naming ballot (7,n4)", got)
	}

	// A redirect carrying an older ballot must not undo that.
	done2 := s.Submit(msg.Txn{From: "A", To: "B", Amt: 1})
	second := nextSend(t, ch)
	if second.node != "n4" {
		t.Errorf("request went to %s, want n4", second.node)
	}
	s.Deliver(msg.Envelope{
		Kind: msg.KNack, From: "n3", High: msg.Ballot{Round: 2, Node: 3}, Client: "A",
	})
	reply(s, second, msg.Ballot{})
	<-done2
	if got := s.Hints()["A"]; got != "n4" {
		t.Errorf("hint = %s, want n4: a stale ballot must not move the hint back", got)
	}
}

// wire records every transmission of a client set, without ever blocking it.
type wire struct {
	mu  sync.Mutex
	out []sent
}

func (w *wire) send(node string, e msg.Envelope) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.out = append(w.out, sent{node, e})
}

// requests returns the requests with timestamp ts sent from index from on.
func (w *wire) requests(from int, ts int64) []msg.Request {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []msg.Request
	for _, s := range w.out[from:] {
		if s.env.Kind == msg.KRequest && s.env.Req.TS == ts {
			out = append(out, s.env.Req)
		}
	}
	return out
}

func (w *wire) len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.out)
}

// TestAckAndBackgroundRetry checks the client half of recovering a lost late
// reply: a request the client gave up on keeps being re-broadcast until an
// answer arrives, and every request carries Ack, the client's lowest
// timestamp whose outcome it does not know, which is what lets the replicas
// drop replies the client no longer needs.
func TestAckAndBackgroundRetry(t *testing.T) {
	const every = 50 * time.Millisecond
	w := &wire{}
	s := client.New(client.Config{
		Clients:    []string{"A"},
		Nodes:      []string{"n1", "n2", "n3", "n4", "n5"},
		Timeout:    every,
		MaxSends:   1,
		RetryEvery: every,
		Send:       w.send,
	})
	defer s.Close()
	a := func(amt int) msg.Txn { return msg.Txn{From: "A", To: "B", Amt: amt} }

	// Nobody answers the first request, so A gives up on it.
	o1 := <-s.Submit(a(1))
	if o1.Result != client.NoReply {
		t.Fatalf("first outcome = %+v, want %q", o1, client.NoReply)
	}
	if reqs := w.requests(0, o1.TS); len(reqs) == 0 || reqs[0].Ack != o1.TS {
		t.Fatalf("first request = %v, want Ack=%d (its own timestamp)", reqs, o1.TS)
	}

	// It keeps asking about it in the background, to every node.
	mark := w.len()
	time.Sleep(4 * every)
	retries := w.requests(mark, o1.TS)
	if len(retries) < 5 {
		t.Fatalf("got %d retransmissions of the abandoned request, want at least one broadcast", len(retries))
	}
	for _, r := range retries {
		if r.Ack != o1.TS || r.Txn != a(1) {
			t.Fatalf("retry = %v, want the same request with Ack=%d", r, o1.TS)
		}
	}

	// The next request still acknowledges nothing past the unanswered one.
	done := s.Submit(a(2))
	var ts2 int64
	waitUntil(t, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, x := range w.out {
			if x.env.Kind == msg.KRequest && x.env.Req.TS > o1.TS {
				ts2 = x.env.Req.TS
				return true
			}
		}
		return false
	})
	if reqs := w.requests(0, ts2); reqs[0].Ack != o1.TS {
		t.Fatalf("second request Ack = %d, want %d: the first outcome is still unknown", reqs[0].Ack, o1.TS)
	}
	s.Deliver(msg.Envelope{Kind: msg.KReply, TS: ts2, Client: "A", Result: msg.ResultSuccess})
	<-done

	// A late answer about the first request resolves it and stops the retries.
	s.Deliver(msg.Envelope{Kind: msg.KReply, TS: o1.TS, Client: "A", Result: msg.ResultSuccess})
	if left := s.Unresolved(); len(left) != 0 {
		t.Fatalf("unresolved = %v after the late answer", left)
	}
	time.Sleep(every) // let a retry round that had already started finish
	mark = w.len()
	time.Sleep(4 * every)
	if again := w.requests(mark, o1.TS); len(again) != 0 {
		t.Errorf("the answered request was sent again %d times", len(again))
	}

	// With nothing outstanding, a request acknowledges up to itself.
	done = s.Submit(a(3))
	var ts3 int64
	waitUntil(t, func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, x := range w.out {
			if x.env.Kind == msg.KRequest && x.env.Req.TS > ts2 {
				ts3 = x.env.Req.TS
				return true
			}
		}
		return false
	})
	if reqs := w.requests(0, ts3); reqs[0].Ack != ts3 {
		t.Errorf("third request Ack = %d, want %d", reqs[0].Ack, ts3)
	}
	s.Deliver(msg.Envelope{Kind: msg.KReply, TS: ts3, Client: "A", Result: msg.ResultSuccess})
	<-done
}

// waitUntil polls cond for up to five seconds.
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(2 * time.Millisecond)
	}
}
