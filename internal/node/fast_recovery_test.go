package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/tsig"
)

func fastRecoveryEntry(from string, view, seq int, req *msg.Request) *msg.FastPrepared {
	pp := prePrepare(msg.LeaderOf(view), view, seq, req)
	vote := preparesIn(req.Epoch, view, seq, req.Digest(), from)[0]
	return &msg.FastPrepared{PrePrep: pp, Vote: vote}
}

func fastRecoveryVC(from string, target int, entries ...*msg.FastPrepared) *msg.ViewChange {
	vc := &msg.ViewChange{From: from, NewView: target, FastP: entries}
	vc.Sig = keys.SignAs(from, vc)
	return vc
}

func TestFastRecoveryPreservesDecisionWithoutCertificateHolderInV(t *testing.T) {
	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	V := []*msg.ViewChange{fastRecoveryVC("n1", 2), fastRecoveryVC("n2", 2)}
	var receiver *Node
	for _, id := range []string{"n3", "n4", "n5", "n7"} {
		n, _ := newFastPathNode(t, id, 100*time.Millisecond)
		n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
		if id == "n7" {
			// The Byzantine collector releases the all-seven certificate to
			// exactly one correct executor, which the next VC quorum excludes.
			n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: fullPrepareCert("n1", pp, allIDs()...)})
			if got := statusOf(n, 1); got != StatusE {
				t.Fatalf("the sole certificate recipient has status %s, want E", got)
			}
			continue
		}
		n.mu.Lock()
		P, fast := n.preparedSetLocked(0), n.fastPreparedSetLocked(0)
		n.mu.Unlock()
		if len(P) != 0 || len(fast) != 1 {
			t.Fatalf("voter %s has %d prepared certificates and %d fast votes", id, len(P), len(fast))
		}
		V = append(V, fastRecoveryVC(id, 2, fast...))
		if id == "n3" {
			receiver = n
		}
	}
	for _, vc := range V {
		if !receiver.validViewChange(vc) {
			t.Fatalf("honest view-change evidence from %s was rejected", vc.From)
		}
	}
	O := buildO(0, 2, V, "n2", func(m msg.Signable) []byte { return keys.SignAs("n2", m) })
	if len(O) != 1 || O[0].Digest != req.Digest() {
		t.Fatal("the new view lost the executed value when its sole certificate holder was omitted")
	}
	nv := &msg.NewView{View: 2, V: V, O: O, From: "n2"}
	nv.Sig = keys.SignAs("n2", nv)
	receiver.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if receiver.view != 2 || receiver.log[1].digest != req.Digest() {
		t.Fatal("the recovered new view did not install the preserved value")
	}
	fast := receiver.fastPreparedSetLocked(0)
	if len(fast) != 1 || fast[0].Vote.View != 2 || fast[0].Vote.Digest != req.Digest() {
		t.Fatal("re-proposal did not replace the retained vote with its newer view")
	}
}

func TestFastRecoveryKeepsVoteUntilAReplacementIsSent(t *testing.T) {
	n, _ := newFastPathNode(t, "n3", 100*time.Millisecond)
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, req)})
	n.mu.Lock()
	defer n.mu.Unlock()
	inst := n.instanceFor(prePrepare("n2", 2, 1, req))
	fast := n.fastPreparedSetLocked(0)
	if inst == nil || len(fast) != 1 || fast[0].Vote.View != 1 || fast[0].PrePrep.View != 1 {
		t.Fatal("re-basing an instance erased its earlier fast vote")
	}
	if len(n.fastPreparedSetLocked(1)) != 0 {
		t.Fatal("a checkpoint-covered vote remained in the fast evidence set")
	}
	// Receiving an older copy must not roll the retained evidence backwards.
	newVote := prepares(2, 1, req.Digest(), "n3")[0]
	n.retainFastVoteLocked(inst, newVote)
	n.retainFastVoteLocked(inst, prepares(1, 1, req.Digest(), "n3")[0])
	if inst.fastVote.View != 2 {
		t.Fatal("retained evidence moved backwards")
	}
}

func TestFastRecoveryExecutedReplicaStillVotesAfterNewView(t *testing.T) {
	n, net := newFastPathNode(t, "n7", 100*time.Millisecond)
	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: fullPrepareCert("n1", pp, allIDs()...)})
	if got := statusOf(n, 1); got != StatusE {
		t.Fatalf("initial status = %s, want E", got)
	}
	sent := make(chan *msg.Envelope, 16)
	net.Endpoint("n3").SetHandler(func(e *msg.Envelope) { sent <- e })
	V := []*msg.ViewChange{fastRecoveryVC("n1", 3), fastRecoveryVC("n2", 3)}
	for _, id := range []string{"n3", "n4", "n5"} {
		V = append(V, fastRecoveryVC(id, 3, fastRecoveryEntry(id, 1, 1, req)))
	}
	O := buildO(0, 3, V, "n3", func(m msg.Signable) []byte { return keys.SignAs("n3", m) })
	nv := &msg.NewView{View: 3, V: V, O: O, From: "n3"}
	nv.Sig = keys.SignAs("n3", nv)
	n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
	// Two faulty replicas are now silent, so the new leader falls back after
	// collecting all five correct votes. The already-executed replica must
	// still contribute its COMMIT, or the remaining four cannot recover.
	pc := prepareCert("n3", O[0], "n3", "n4", "n5", "n6", "n7")
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: pc})
	timeout := time.After(time.Second)
	for {
		select {
		case e := <-sent:
			if e.Kind == msg.KindCommit {
				if e.Commit.View != 3 || e.Commit.Seq != 1 || e.Commit.Digest != req.Digest() {
					t.Fatal("the recovery COMMIT does not match the installed new view")
				}
				if got := balanceOf(n, "A"); got != 9 {
					t.Fatalf("recovery changed the already-executed state: A=%d", got)
				}
				return
			}
		case <-timeout:
			t.Fatal("the already-executed replica did not commit the recovery proposal")
		}
	}
}

func TestFastRecoveryCombinesMatchingVotesAcrossViews(t *testing.T) {
	req := transferRequest("A", "A", "B", 1, 1)
	V := []*msg.ViewChange{
		fastRecoveryVC("n1", 5), fastRecoveryVC("n2", 5),
		fastRecoveryVC("n3", 5, fastRecoveryEntry("n3", 1, 1, req)),
		fastRecoveryVC("n4", 5, fastRecoveryEntry("n4", 2, 1, req)),
		fastRecoveryVC("n5", 5, fastRecoveryEntry("n5", 4, 1, req)),
	}
	best := mergeFastCandidates(V, nil)
	if best[1] == nil || best[1].Digest != req.Digest() || best[1].View != 1 {
		t.Fatal("matching latest votes split across views did not preserve their common value")
	}
	// A Byzantine sender alone cannot expand the new-view no-op range.
	V[0] = fastRecoveryVC("n1", 5, fastRecoveryEntry("n1", 4, 1000000, req))
	best = mergeFastCandidates(V, nil)
	if best[1000000] != nil {
		t.Fatal("an unqualified singleton vote raised the recovery bound")
	}
	O := buildO(0, 5, V, "n5", func(msg.Signable) []byte { return nil })
	if len(O) != 1 {
		t.Fatalf("unqualified fast evidence expanded O to %d entries", len(O))
	}
}

func TestFastRecoveryPreparedCertificateWinsEqualOrHigherView(t *testing.T) {
	fastReq := transferRequest("A", "A", "B", 1, 1)
	slowReq := transferRequest("C", "C", "D", 2, 1)
	V := []*msg.ViewChange{
		fastRecoveryVC("n1", 6, fastRecoveryEntry("n1", 5, 1, fastReq)),
		fastRecoveryVC("n2", 6, fastRecoveryEntry("n2", 4, 1, fastReq)),
		fastRecoveryVC("n3", 6, fastRecoveryEntry("n3", 3, 1, fastReq)),
		fastRecoveryVC("n4", 6), fastRecoveryVC("n5", 6),
	}
	for _, view := range []int{3, 4} {
		ordinary := &msg.Prepared{Seq: 1, View: view, Digest: slowReq.Digest(), PrePrep: prePrepare(msg.LeaderOf(view), view, 1, slowReq)}
		best := mergeFastCandidates(V, map[int]*msg.Prepared{1: ordinary})
		if best[1] != ordinary {
			t.Fatalf("fast score 3 displaced an ordinary prepared certificate at view %d", view)
		}
	}
	ordinary := &msg.Prepared{Seq: 1, View: 2, Digest: slowReq.Digest(), PrePrep: prePrepare("n2", 2, 1, slowReq)}
	if got := mergeFastCandidates(V, map[int]*msg.Prepared{1: ordinary})[1]; got.Digest != fastReq.Digest() || got.View != 3 {
		t.Fatal("a newer fast score did not replace an older prepared certificate")
	}
	// Repeating one signed VC is still one reporter.
	if got := mergeFastCandidates([]*msg.ViewChange{V[0], V[0], V[1]}, nil)[1]; got != nil {
		t.Fatal("duplicate view-change senders counted towards a fast quorum")
	}
}

func TestFastRecoveryTiesAreDeterministicForLargerViewChangeSets(t *testing.T) {
	a := transferRequest("A", "A", "B", 1, 1)
	b := transferRequest("C", "C", "D", 1, 1)
	var V []*msg.ViewChange
	for i, id := range []string{"n1", "n2", "n3", "n4", "n5", "n6"} {
		req := a
		if i >= 3 {
			req = b
		}
		V = append(V, fastRecoveryVC(id, 3, fastRecoveryEntry(id, 2, 1, req)))
	}
	want := a.Digest()
	if b.Digest() < want {
		want = b.Digest()
	}
	for i := 0; i < len(V); i++ {
		V = append(V[1:], V[0])
		if got := mergeFastCandidates(V, nil)[1]; got == nil || got.Digest != want {
			t.Fatal("equal fast scores selected different values when V ordering changed")
		}
	}
}

func TestFastRecoveryThresholdEvidenceUsesVerifiedFullShares(t *testing.T) {
	n, _ := newThresholdNode(t, "n3", 100*time.Millisecond)
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: prePrepare("n1", 1, 1, req)})
	n.mu.Lock()
	defer n.mu.Unlock()
	fast := n.fastPreparedSetLocked(0)
	if len(fast) != 1 || fast[0].Vote.FShare == nil {
		t.Fatal("threshold mode did not retain the full-key vote")
	}
	vc := fastRecoveryVC("n3", 2, fast...)
	if !n.validViewChange(vc) {
		t.Fatal("a correct threshold fast vote was rejected")
	}
	copyVote := *fast[0].Vote
	copyEntry := &msg.FastPrepared{PrePrep: fast[0].PrePrep, Vote: &copyVote}
	copyVote.FShare = copyVote.QShare
	if n.validFastPreparedSet(fastRecoveryVC("n3", 2, copyEntry)) {
		t.Fatal("a quorum-key share was accepted as full-key recovery evidence")
	}
	copyVote.FShare = tsig.Corrupt(fast[0].Vote.FShare)
	if n.validFastPreparedSet(fastRecoveryVC("n3", 2, copyEntry)) {
		t.Fatal("a corrupted full-key share passed recovery validation")
	}
	if n.validFastPreparedSet(fastRecoveryVC("n4", 2, fast...)) {
		t.Fatal("one replica reported another replica's vote")
	}
	if n.validFastPreparedSet(fastRecoveryVC("n3", 2, fast[0], fast[0])) {
		t.Fatal("a sender reported the same slot twice")
	}
	if n.validFastPreparedSet(fastRecoveryVC("n3", 1, fast...)) {
		t.Fatal("a vote from the target view was accepted as prior-view evidence")
	}
	n.fastWait = 0
	if n.validFastPreparedSet(vc) {
		t.Fatal("disabled fast-path mode accepted fast recovery evidence")
	}
}
