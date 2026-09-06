package client

import (
	"testing"
	"time"

	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// These are the tests for the progress-aware retry rule. The old
// rule was a fixed budget -- four expiries of the client timer -- so a cluster
// that was executing the backlog perfectly well, only slowly, had its requests
// reported as "no reply". The rule now abandons a request only when the whole
// hub has stopped hearing from the replicas.

// hubUnderTest builds a hub wired to a fake replica side, with the retry rule
// parameters the test wants.
func hubUnderTest(t *testing.T, timeout time.Duration, minAttempts int,
	stallWindow time.Duration, maxAttempts int) (*Hub, *replicaSide) {
	t.Helper()
	net := transport.NewNetwork()
	t.Cleanup(net.Close)
	rs := newReplicaSide(net)
	h := New(net.Endpoint(msg.ClientEndpoint), timeout, minAttempts)
	h.SetTimings(timeout, minAttempts, stallWindow, maxAttempts)
	h.Reset(false, 1)
	return h, rs
}

// TestASlowRequestIsRetriedWhileTheClusterAnswersOthers is the point of the
// whole item. Client A's request goes unanswered for far longer than the old
// four-attempt budget, but the replicas keep answering client B throughout, so
// the hub is never silent and A's request must keep being retransmitted -- and
// when the answer finally arrives it must be accepted, not reported as a
// give-up that happened seven attempts ago.
func TestASlowRequestIsRetriedWhileTheClusterAnswersOthers(t *testing.T) {
	const timeout = 60 * time.Millisecond
	// The floor is four attempts and the window is four periods, exactly the
	// shipped defaults, scaled down so the test runs in under a second.
	h, rs := hubUnderTest(t, timeout, 4, 4*timeout, 20)

	slow := make(chan Outcome, 1)
	go func() { slow <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	first := rs.waitForRequest(t)

	// Meanwhile the cluster is answering client B. Every reply is a heartbeat
	// for the whole hub, so A's request may not be abandoned.
	stop := make(chan struct{})
	beats := make(chan struct{}, 64)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(timeout / 2):
				// A reply for a client with nothing in flight is dropped after
				// the epoch check, which is precisely where the heartbeat is
				// recorded: liveness evidence does not require a match.
				rs.deliver(reply("n1", &msg.Request{Epoch: 1, Client: "B", Timestamp: 1}, "SUCCESS", 10))
				select {
				case beats <- struct{}{}:
				default:
				}
			}
		}
	}()
	defer close(stop)

	// Seven timer periods: well past the four-attempt floor, and past the point
	// where the old fixed budget would have given up.
	select {
	case o := <-slow:
		t.Fatalf("the request was abandoned while the cluster was answering other clients: %+v", o)
	case <-time.After(7 * timeout):
	}

	// It has been retransmitted the whole time, and every retransmission is a
	// broadcast, so the fake replica side has seen it many times over.
	seen := 0
	for drained := false; !drained; {
		select {
		case req := <-rs.reqs:
			if req.Digest() == first.Digest() {
				seen++
			}
		default:
			drained = true
		}
	}
	if seen < msg.N {
		t.Errorf("the slow request was retransmitted to %d endpoints in seven timer periods; "+
			"a retransmission is a broadcast to all %d replicas, so it should be many more", seen, msg.N)
	}

	// The cluster finally gets to it. The answer must be accepted.
	rs.deliver(reply("n1", first, "SUCCESS", 9), reply("n2", first, "SUCCESS", 9),
		reply("n3", first, "SUCCESS", 9))
	select {
	case o := <-slow:
		if !o.OK || o.Balance != 9 {
			t.Fatalf("outcome = %+v, want a successful reply with balance 9", o)
		}
		if o.Attempts <= 4 {
			t.Errorf("attempts = %d; the request was supposed to be retried past the "+
				"four-attempt floor", o.Attempts)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the request was never answered")
	}
}

// TestSilenceAbandonsAtTheStallWindow is the other half: when nothing answers
// at all, the request is abandoned once it has had its floor of attempts and
// the hub has been silent for the stall window -- and not before either of
// those, so the set still terminates and still gives the cluster its chance.
func TestSilenceAbandonsAtTheStallWindow(t *testing.T) {
	const timeout = 60 * time.Millisecond
	h, rs := hubUnderTest(t, timeout, 4, 4*timeout, 20)

	start := time.Now()
	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	rs.waitForRequest(t)

	select {
	case o := <-done:
		elapsed := time.Since(start)
		if o.OK {
			t.Fatalf("outcome = %+v, want a give-up", o)
		}
		if o.Attempts < 4 {
			t.Errorf("attempts = %d, want at least the floor of 4", o.Attempts)
		}
		if o.GaveUp == "" {
			t.Error("the outcome does not say which half of the rule ended the request")
		}
		// Both conditions have to hold, and here they come due together at four
		// periods: four attempts is 3 x timeout of waiting and the window is
		// 4 x timeout from the flush.
		if elapsed < 4*timeout {
			t.Errorf("abandoned after %s, before the %s stall window had passed", elapsed, 4*timeout)
		}
		if elapsed > 8*timeout {
			t.Errorf("abandoned after %s, far past the %s stall window", elapsed, 4*timeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the request was never abandoned; a set that can never agree would not terminate")
	}
}

// TestTheStallWindowHoldsARequestPastTheFloor pins the two conditions apart: a
// request that has had its four attempts is still not abandoned while the hub
// has recently heard from somebody.
func TestTheStallWindowHoldsARequestPastTheFloor(t *testing.T) {
	const timeout = 40 * time.Millisecond
	// A long window against a short timer: the floor is reached in three
	// periods, the window not for twenty.
	h, rs := hubUnderTest(t, timeout, 4, 20*timeout, 100)

	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	rs.waitForRequest(t)

	select {
	case o := <-done:
		t.Fatalf("abandoned after %d attempt(s) although the hub had only been silent for "+
			"a fraction of the stall window: %+v", o.Attempts, o)
	case <-time.After(8 * timeout):
	}
}

// TestTheAttemptCapEndsARequestTheClusterIgnores covers the backstop. The
// replicas answer other clients forever, so the stall window never opens, but
// this one request is never answered; the cap has to end it.
func TestTheAttemptCapEndsARequestTheClusterIgnores(t *testing.T) {
	const timeout = 30 * time.Millisecond
	h, rs := hubUnderTest(t, timeout, 4, 4*timeout, 6)

	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("A", msg.OpTransfer, "A", "B", 1) }()
	rs.waitForRequest(t)

	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(timeout / 3):
				rs.deliver(reply("n1", &msg.Request{Epoch: 1, Client: "B", Timestamp: 1}, "SUCCESS", 10))
			}
		}
	}()
	defer close(stop)

	select {
	case o := <-done:
		if o.OK {
			t.Fatalf("outcome = %+v, want a give-up", o)
		}
		if o.Attempts != 6 {
			t.Errorf("attempts = %d, want the cap of 6", o.Attempts)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the attempt cap never ended a request the cluster kept ignoring")
	}
}

// TestTheReadOnlyFallbackKeepsItsAttempts records the one place the attempt
// counter changed meaning. The read-only multicast is a transmission like any
// other; falling back to consensus continues the same request rather than
// starting a new one with a fresh budget, which is what used to make a set
// containing a trailing read take twice as long to give up as one without.
func TestTheReadOnlyFallbackKeepsItsAttempts(t *testing.T) {
	const timeout = 50 * time.Millisecond
	h, rs := hubUnderTest(t, timeout, 4, 2*timeout, 20)

	done := make(chan Outcome, 1)
	go func() { done <- h.Submit("A", msg.OpRead, "A", "", 0) }()
	rs.waitForRequest(t)

	select {
	case o := <-done:
		if o.OK {
			t.Fatalf("outcome = %+v, want a give-up", o)
		}
		if o.ReadPath != "read-only -> consensus" {
			t.Errorf("read path = %q, want the fallback", o.ReadPath)
		}
		if o.Attempts != 4 {
			t.Errorf("attempts = %d, want 4: the read-only multicast is the first of them, so "+
				"the fallback does not buy a second budget", o.Attempts)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the read never gave up")
	}
}
