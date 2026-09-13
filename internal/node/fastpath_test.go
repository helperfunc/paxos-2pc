package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// newFastPathNode returns a live replica with the fast path armed.
func newFastPathNode(t *testing.T, id string, wait time.Duration) (*Node, *transport.Network) {
	t.Helper()
	net := transport.NewNetwork()
	n := New(id, net.Endpoint(id), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, FastPathWaitMs: int(wait / time.Millisecond),
	}})
	t.Cleanup(net.Close)
	return n, net
}

// fullPrepareCert builds the leader's FULL-PREPARE-CERTIFICATE from the named
// replicas' prepares.
func fullPrepareCert(leader string, pp *msg.PrePrepare, from ...string) *msg.FullPrepareCert {
	c := &msg.FullPrepareCert{
		Epoch: pp.Epoch, View: pp.View, Seq: pp.Seq, Digest: pp.Digest,
		Prepares: preparesIn(pp.Epoch, pp.View, pp.Seq, pp.Digest, from...), From: leader,
	}
	c.Sig = keys.SignAs(leader, c)
	return c
}

func allIDs() []string { return msg.NodeIDs() }

// TestAFullCertificateCommitsWithoutTheCommitPhase is the fast path seen from a
// backup: one message carrying all 3f+1 prepares takes the instance straight
// from PP to E, and the replica sends no COMMIT at all.
func TestAFullCertificateCommitsWithoutTheCommitPhase(t *testing.T) {
	n, net := newFastPathNode(t, "n2", 100*time.Millisecond)
	// Watch what the replica sends the leader.
	sent := make(chan *msg.Envelope, 16)
	net.Endpoint("n1").SetHandler(func(e *msg.Envelope) { sent <- e })

	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	// Drain the PREPARE the pre-prepare provokes.
	select {
	case e := <-sent:
		if e.Kind != msg.KindPrepare {
			t.Fatalf("the replica answered a pre-prepare with %s", e.Kind)
		}
	case <-time.After(time.Second):
		t.Fatal("the replica sent no PREPARE")
	}

	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: fullPrepareCert("n1", pp, allIDs()...)})

	if got := statusOf(n, 1); got != StatusE {
		t.Fatalf("status = %s after a full certificate, want E", got)
	}
	if balanceOf(n, "A") != 7 {
		t.Fatalf("A = %d, want 7: the request was not executed", balanceOf(n, "A"))
	}
	select {
	case e := <-sent:
		t.Fatalf("the replica sent a %s after a full certificate; the commit phase is "+
			"supposed to be skipped entirely", e.Kind)
	case <-time.After(150 * time.Millisecond):
	}
	n.mu.Lock()
	fast := n.log[1].fastPath
	n.mu.Unlock()
	if !fast {
		t.Error("the instance is not recorded as having taken the fast path")
	}
}

// TestAFullCertificateNeedsEveryPrepare is the safety condition. A certificate
// with 2f+1 prepares proves only that a quorum agreed, which is exactly what
// the commit phase exists to turn into a cross-view guarantee; letting it
// commit directly would lose requests at the next view change.
func TestAFullCertificateNeedsEveryPrepare(t *testing.T) {
	n, _ := newFastPathNode(t, "n2", 100*time.Millisecond)
	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	// Six of seven.
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert,
		FullPrepareCert: fullPrepareCert("n1", pp, "n1", "n2", "n3", "n4", "n5", "n6")})
	if got := statusOf(n, 1); got != StatusPP {
		t.Fatalf("status = %s: a full certificate short of one prepare was accepted", got)
	}
	// And a forged member is caught even though the leader signed the envelope.
	cert := fullPrepareCert("n1", pp, allIDs()...)
	cert.Prepares[3].Sig = keys.Corrupt(cert.Prepares[3].Sig)
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: cert})
	if got := statusOf(n, 1); got != StatusPP {
		t.Fatalf("status = %s: a full certificate with a forged prepare was accepted", got)
	}
}

// TestAFastPathCommitStillTravelsInAViewChange is the cross-view half. A
// replica that committed without a commit phase must still report the instance
// as prepared, or the next leader will put a no-op where a request was already
// executed.
func TestAFastPathCommitStillTravelsInAViewChange(t *testing.T) {
	n, _ := newFastPathNode(t, "n3", 100*time.Millisecond)
	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: fullPrepareCert("n1", pp, allIDs()...)})
	if got := statusOf(n, 1); got != StatusE {
		t.Fatalf("status = %s, want E", got)
	}

	n.mu.Lock()
	P := n.preparedSetLocked(0)
	n.mu.Unlock()
	if len(P) != 1 || P[0].Seq != 1 || P[0].Digest != req.Digest() {
		t.Fatalf("P = %+v: the fast-path instance is missing from the view-change P set", P)
	}
	if len(P[0].Prepares) < msg.Quorum {
		t.Fatalf("the P entry carries %d prepares, too few to be a proof", len(P[0].Prepares))
	}

	// A view that re-proposes the slot must not lose the execution.
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: newView(2, "n2", P)})
	n.mu.Lock()
	view, status := n.view, n.log[1].status
	n.mu.Unlock()
	if view != 2 {
		t.Fatalf("view = %d, want 2", view)
	}
	if status != StatusE {
		t.Fatalf("status = %s after view 2 re-proposed an executed slot, want E", status)
	}
	if balanceOf(n, "A") != 9 {
		t.Fatalf("A = %d, want 9: the executed transfer was undone", balanceOf(n, "A"))
	}
}

// TestTheCollectorFallsBackWhenAPrepareIsMissing drives the leader side: six of
// seven prepares arrive, the fast-path wait expires, and the ordinary 2f+1
// certificate goes out so that the commit phase can run.
func TestTheCollectorFallsBackWhenAPrepareIsMissing(t *testing.T) {
	n, net := newFastPathNode(t, "n1", 80*time.Millisecond)
	certs := make(chan *msg.Envelope, 16)
	for _, id := range msg.NodeIDs() {
		if id == "n1" {
			continue
		}
		net.Endpoint(id).SetHandler(func(e *msg.Envelope) {
			if e.Kind == msg.KindPrepareCert || e.Kind == msg.KindFullPrepareCert {
				select {
				case certs <- e:
				default:
				}
			}
		})
	}

	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	// Five backups vote, leaving one short of the full set.
	for _, id := range []string{"n2", "n3", "n4", "n5", "n6"} {
		p := &msg.Prepare{View: 1, Seq: 1, Digest: req.Digest(), From: id}
		p.Sig = keys.SignAs(id, p)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepare, Prepare: p})
	}

	select {
	case e := <-certs:
		if e.Kind != msg.KindPrepareCert {
			t.Fatalf("the collector sent a %s with six of seven prepares", e.Kind)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the collector sent no certificate at all after the fast-path wait")
	}
	n.mu.Lock()
	epoch, fallbacks := n.epoch, n.stats.FastPathFallback
	n.mu.Unlock()
	if fallbacks != 1 {
		t.Fatalf("fallbacks = %d after the timeout sent a prepare certificate, want 1", fallbacks)
	}
	// A timer callback for an already-issued certificate must not count again.
	n.fastPathExpired(epoch, 1, 1)
	n.mu.Lock()
	fallbacks = n.stats.FastPathFallback
	n.mu.Unlock()
	if fallbacks != 1 {
		t.Fatalf("fallbacks = %d after a stale timeout, want 1", fallbacks)
	}
}

// TestTheCollectorTakesTheFastPathWithEveryPrepare is the same setup with the
// seventh vote, which must produce a full certificate and no wait.
func TestTheCollectorTakesTheFastPathWithEveryPrepare(t *testing.T) {
	n, net := newFastPathNode(t, "n1", 2*time.Second)
	certs := make(chan *msg.Envelope, 16)
	net.Endpoint("n4").SetHandler(func(e *msg.Envelope) {
		if e.Kind == msg.KindPrepareCert || e.Kind == msg.KindFullPrepareCert {
			select {
			case certs <- e:
			default:
			}
		}
	})

	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	for _, id := range []string{"n2", "n3", "n4", "n5", "n6", "n7"} {
		p := &msg.Prepare{View: 1, Seq: 1, Digest: req.Digest(), From: id}
		p.Sig = keys.SignAs(id, p)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepare, Prepare: p})
	}

	// The wait is two seconds, so anything arriving quickly is the fast path
	// firing on the seventh vote rather than the fallback timer.
	select {
	case e := <-certs:
		if e.Kind != msg.KindFullPrepareCert {
			t.Fatalf("the collector sent a %s although all %d replicas prepared", e.Kind, msg.N)
		}
		if len(e.FullPrepareCert.Prepares) != msg.N {
			t.Errorf("the full certificate carries %d prepares, want %d",
				len(e.FullPrepareCert.Prepares), msg.N)
		}
	case <-time.After(time.Second):
		t.Fatal("the collector sent no certificate within a second, so it waited instead of " +
			"taking the fast path")
	}
	if got := statusOf(n, 1); got != StatusE {
		t.Errorf("the collector's own status = %s, want E", got)
	}
	n.mu.Lock()
	fallbacks := n.stats.FastPathFallback
	n.mu.Unlock()
	if fallbacks != 0 {
		t.Errorf("fallbacks = %d after taking the fast path, want 0", fallbacks)
	}
}

// TestNoFastPathRestoresTheCommitPhase covers the switch.
func TestNoFastPathRestoresTheCommitPhase(t *testing.T) {
	n, net := newFastPathNode(t, "n1", 0) // 0 = off
	certs := make(chan *msg.Envelope, 16)
	net.Endpoint("n4").SetHandler(func(e *msg.Envelope) {
		if e.Kind == msg.KindPrepareCert || e.Kind == msg.KindFullPrepareCert {
			select {
			case certs <- e:
			default:
			}
		}
	})
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	for _, id := range []string{"n2", "n3", "n4", "n5", "n6", "n7"} {
		p := &msg.Prepare{View: 1, Seq: 1, Digest: req.Digest(), From: id}
		p.Sig = keys.SignAs(id, p)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepare, Prepare: p})
	}
	select {
	case e := <-certs:
		if e.Kind != msg.KindPrepareCert {
			t.Fatalf("with the fast path off the collector sent a %s", e.Kind)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the collector sent no certificate")
	}
}
