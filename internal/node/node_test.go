package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// newLiveNode returns a replica that is alive and flushed, plus the network it
// is attached to so that the test can watch what it sends.
func newLiveNode(t *testing.T, id string) (*Node, *transport.Network) {
	t.Helper()
	net := transport.NewNetwork()
	n := New(id, net.Endpoint(id), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 60000}})
	t.Cleanup(net.Close)
	return n, net
}

// The helpers come in pairs: the plain form builds a message of epoch 0, which
// is the epoch a replica flushed without one ends up in, and the "In" form
// builds a message of a named epoch so that a test can mix two sets.
func transferRequest(client, from, to string, amount int, ts int64) *msg.Request {
	return transferRequestIn(0, client, from, to, amount, ts)
}

func transferRequestIn(epoch int, client, from, to string, amount int, ts int64) *msg.Request {
	r := &msg.Request{Epoch: epoch, Client: client, Type: msg.OpTransfer,
		Sender: from, Receiver: to, Amount: amount, Timestamp: ts}
	r.Sig = keys.Sign(r)
	return r
}

func prePrepare(leader string, view, seq int, req *msg.Request) *msg.PrePrepare {
	return prePrepareIn(req.Epoch, leader, view, seq, req)
}

func prePrepareIn(epoch int, leader string, view, seq int, req *msg.Request) *msg.PrePrepare {
	pp := &msg.PrePrepare{Epoch: epoch, View: view, Seq: seq, Digest: req.Digest(), Req: req, From: leader}
	pp.Sig = keys.SignAs(leader, pp)
	return pp
}

func prepares(view, seq int, digest string, from ...string) []*msg.Prepare {
	return preparesIn(0, view, seq, digest, from...)
}

func preparesIn(epoch, view, seq int, digest string, from ...string) []*msg.Prepare {
	var out []*msg.Prepare
	for _, f := range from {
		p := &msg.Prepare{Epoch: epoch, View: view, Seq: seq, Digest: digest, From: f}
		p.Sig = keys.SignAs(f, p)
		out = append(out, p)
	}
	return out
}

func prepareCert(leader string, pp *msg.PrePrepare, from ...string) *msg.PrepareCert {
	c := &msg.PrepareCert{
		Epoch: pp.Epoch, View: pp.View, Seq: pp.Seq, Digest: pp.Digest, PrePrep: pp,
		Prepares: preparesIn(pp.Epoch, pp.View, pp.Seq, pp.Digest, from...), From: leader,
	}
	c.Sig = keys.SignAs(leader, c)
	return c
}

func commitCert(leader string, view, seq int, digest string, from ...string) *msg.CommitCert {
	return commitCertIn(0, leader, view, seq, digest, from...)
}

func commitCertIn(epoch int, leader string, view, seq int, digest string, from ...string) *msg.CommitCert {
	var cs []*msg.Commit
	for _, f := range from {
		c := &msg.Commit{Epoch: epoch, View: view, Seq: seq, Digest: digest, From: f}
		c.Sig = keys.SignAs(f, c)
		cs = append(cs, c)
	}
	cc := &msg.CommitCert{Epoch: epoch, View: view, Seq: seq, Digest: digest, Commits: cs, From: leader}
	cc.Sig = keys.SignAs(leader, cc)
	return cc
}

func quorumIDs() []string { return []string{"n1", "n2", "n3", "n4", "n5"} }

func balanceOf(n *Node, c string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.balances[c]
}

func statusOf(n *Node, seq int) Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	if inst, ok := n.log[seq]; ok {
		return inst.status
	}
	return StatusNone
}

func TestInvalidSignaturesAreDropped(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	pp.Sig = keys.Corrupt(pp.Sig)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	if statusOf(n, 1) != StatusNone {
		t.Fatal("a pre-prepare with a bad signature was logged")
	}
	n.mu.Lock()
	got := n.stats.InvalidSigs
	n.mu.Unlock()
	if got != 1 {
		t.Fatalf("invalid signature counter = %d, want 1", got)
	}

	// A well signed pre-prepare carrying a badly signed client request is
	// rejected too.
	req2 := transferRequest("A", "A", "B", 3, 2)
	req2.Sig = keys.Corrupt(req2.Sig)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 2, req2)})
	if statusOf(n, 2) != StatusNone {
		t.Fatal("a pre-prepare carrying an unauthenticated request was logged")
	}
}

func TestPrePrepareFromANonLeaderIsRejected(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 1, 1)
	// n5 is not the leader of view 1.
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n5", 1, 1, req)})
	if statusOf(n, 1) != StatusNone {
		t.Fatal("a pre-prepare from a non-leader was accepted")
	}
}

func TestConflictingPrePrepareIsRejected(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	a := transferRequest("A", "A", "B", 1, 1)
	b := transferRequest("C", "C", "D", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, a)})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, b)})
	n.mu.Lock()
	digest := n.log[1].digest
	n.mu.Unlock()
	if digest != a.Digest() {
		t.Fatal("the second pre-prepare for the same sequence number overwrote the first")
	}
}

func TestPrepareCertificateValidation(t *testing.T) {
	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)

	t.Run("too few prepares", func(t *testing.T) {
		n, _ := newLiveNode(t, "n2")
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert,
			PrepareCert: prepareCert("n1", pp, "n1", "n2", "n3", "n4")})
		if statusOf(n, 1) != StatusPP {
			t.Fatalf("status = %s, want PP", statusOf(n, 1))
		}
	})

	t.Run("duplicate sender", func(t *testing.T) {
		n, _ := newLiveNode(t, "n2")
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert,
			PrepareCert: prepareCert("n1", pp, "n1", "n2", "n3", "n4", "n4")})
		if statusOf(n, 1) != StatusPP {
			t.Fatalf("status = %s, want PP: a repeated sender must not count twice", statusOf(n, 1))
		}
	})

	t.Run("forged prepare", func(t *testing.T) {
		n, _ := newLiveNode(t, "n2")
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		cert := prepareCert("n1", pp, quorumIDs()...)
		cert.Prepares[2].Sig = keys.Corrupt(cert.Prepares[2].Sig)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: cert})
		if statusOf(n, 1) != StatusPP {
			t.Fatalf("status = %s, want PP", statusOf(n, 1))
		}
	})

	t.Run("valid certificate", func(t *testing.T) {
		n, _ := newLiveNode(t, "n2")
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
		if statusOf(n, 1) != StatusP {
			t.Fatalf("status = %s, want P", statusOf(n, 1))
		}
	})

	t.Run("certificate carries the pre-prepare for a replica that missed it", func(t *testing.T) {
		n, _ := newLiveNode(t, "n2")
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
		if statusOf(n, 1) != StatusP {
			t.Fatalf("status = %s, want P", statusOf(n, 1))
		}
	})
}

func TestExactlyOnceAcrossSequenceNumbers(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 3, 1)

	run := func(seq int) {
		pp := prePrepare("n1", 1, seq, req)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
		n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
			CommitCert: commitCert("n1", 1, seq, pp.Digest, quorumIDs()...)})
	}
	run(1)
	if balanceOf(n, "A") != 7 || balanceOf(n, "B") != 13 {
		t.Fatalf("after the first execution A=%d B=%d, want 7 and 13", balanceOf(n, "A"), balanceOf(n, "B"))
	}
	// The very same request assigned a second sequence number must not move
	// money again.
	run(2)
	if balanceOf(n, "A") != 7 || balanceOf(n, "B") != 13 {
		t.Fatalf("after the duplicate A=%d B=%d, want 7 and 13", balanceOf(n, "A"), balanceOf(n, "B"))
	}
	if statusOf(n, 2) != StatusE {
		t.Fatalf("the duplicate instance should still reach E, got %s", statusOf(n, 2))
	}
}

func TestExecutionWaitsForLowerSequenceNumbers(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 2, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, 2, pp.Digest, quorumIDs()...)})
	if statusOf(n, 2) != StatusC {
		t.Fatalf("status = %s, want C: sequence number 1 is still missing", statusOf(n, 2))
	}
	if balanceOf(n, "A") != 10 {
		t.Fatal("a request executed while a lower sequence number was still missing")
	}
}

func TestInsufficientBalanceIsExecutedAsAFailure(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("F", "F", "G", 12, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, 1, pp.Digest, quorumIDs()...)})
	if statusOf(n, 1) != StatusE {
		t.Fatalf("status = %s, want E", statusOf(n, 1))
	}
	if balanceOf(n, "F") != 10 || balanceOf(n, "G") != 10 {
		t.Fatal("a transfer larger than the balance moved money")
	}
}

func TestBuildOFillsGapsAndPrefersTheHighestView(t *testing.T) {
	reqA := transferRequest("A", "A", "B", 1, 1)
	reqB := transferRequest("C", "C", "D", 2, 1)
	reqC := transferRequest("E", "E", "F", 3, 1)

	// n4 prepared seq 1 in view 1 with request A; n5 prepared the same slot in
	// view 2 with request B, which must win. Nothing was prepared at seq 2, and
	// seq 3 holds request C.
	vc1 := &msg.ViewChange{NewView: 3, From: "n4", P: []*msg.Prepared{
		{Seq: 1, View: 1, Digest: reqA.Digest(), PrePrep: prePrepare("n1", 1, 1, reqA),
			Prepares: prepares(1, 1, reqA.Digest(), quorumIDs()...)},
	}}
	vc2 := &msg.ViewChange{NewView: 3, From: "n5", P: []*msg.Prepared{
		{Seq: 1, View: 2, Digest: reqB.Digest(), PrePrep: prePrepare("n2", 2, 1, reqB),
			Prepares: prepares(2, 1, reqB.Digest(), quorumIDs()...)},
		{Seq: 3, View: 2, Digest: reqC.Digest(), PrePrep: prePrepare("n2", 2, 3, reqC),
			Prepares: prepares(2, 3, reqC.Digest(), quorumIDs()...)},
	}}
	O := buildO(0, 3, []*msg.ViewChange{vc1, vc2}, "n3", func(m msg.Signable) []byte { return keys.SignAs("n3", m) })

	if len(O) != 3 {
		t.Fatalf("O has %d entries, want 3 (1 to max-s)", len(O))
	}
	if O[0].Digest != reqB.Digest() {
		t.Fatal("seq 1 should carry the request prepared in the highest view")
	}
	if O[1].Req.Type != msg.OpNoOp {
		t.Fatal("the gap at seq 2 should be filled with a no-op")
	}
	if O[2].Digest != reqC.Digest() {
		t.Fatal("seq 3 should carry request C")
	}
	for i, pp := range O {
		if pp.View != 3 || pp.Seq != i+1 || pp.From != "n3" {
			t.Fatalf("O[%d] = %+v", i, pp)
		}
		if !keys.Verify(pp, pp.Sig) {
			t.Fatalf("O[%d] is not correctly signed", i)
		}
	}
}

func TestNewViewNeedsAQuorumOfViewChanges(t *testing.T) {
	n, _ := newLiveNode(t, "n3")
	var V []*msg.ViewChange
	for _, id := range []string{"n1", "n3", "n4", "n5"} { // only four
		vc := &msg.ViewChange{NewView: 2, From: id}
		vc.Sig = keys.SignAs(id, vc)
		V = append(V, vc)
	}
	nv := &msg.NewView{View: 2, V: V, From: "n2"}
	nv.Sig = keys.SignAs("n2", nv)
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
	n.mu.Lock()
	view := n.view
	n.mu.Unlock()
	if view != 1 {
		t.Fatalf("view = %d: a new-view backed by four view-changes was accepted", view)
	}
}

func TestFlushResetsEverything(t *testing.T) {
	n, _ := newLiveNode(t, "n2")
	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, 1, pp.Digest, quorumIDs()...)})
	if balanceOf(n, "A") != 7 {
		t.Fatal("setup failed")
	}
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Alive: true, ReplicaTimeoutMs: 60000}})
	if balanceOf(n, "A") != 10 || statusOf(n, 1) != StatusNone {
		t.Fatal("flush did not clear the replica state")
	}
	n.mu.Lock()
	empty := len(n.log) == 0 && len(n.applied) == 0 && n.view == 1 && n.seqCounter == 0 && n.stats.Executed == 0
	n.mu.Unlock()
	if !empty {
		t.Fatal("flush left state behind")
	}
}

func TestCrashedBackupLogsButDoesNotVote(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()
	n := New("n2", net.Endpoint("n2"), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, Attacks: msg.AttackSpec{Crash: true},
	}})
	// The leader endpoint records what the crashed replica sends it.
	got := make(chan *msg.Envelope, 8)
	leader := net.Endpoint("n1")
	leader.SetHandler(func(e *msg.Envelope) { got <- e })

	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, 1, pp.Digest, quorumIDs()...)})

	if statusOf(n, 1) != StatusPP {
		t.Fatalf("status = %s, want PP: a crashed backup logs but never prepares", statusOf(n, 1))
	}
	if balanceOf(n, "A") != 10 {
		t.Fatal("a crashed backup executed a request")
	}
	select {
	case e := <-got:
		t.Fatalf("a crashed backup sent a %s message", e.Kind)
	case <-time.After(100 * time.Millisecond):
	}
}
