package node

import (
	"bytes"
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
	"pbftbank/internal/tsig"
)

// newThresholdNode returns a live replica running on threshold signatures with
// the fast path armed.
func newThresholdNode(t *testing.T, id string, wait time.Duration) (*Node, *transport.Network) {
	t.Helper()
	net := transport.NewNetwork()
	n := New(id, net.Endpoint(id), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000,
		FastPathWaitMs: int(wait / time.Millisecond), ThresholdSignatures: true,
	}})
	t.Cleanup(net.Close)
	return n, net
}

// TestAQuorumThresholdSignatureIsNotAFullCertificate is the separation the fast
// path rests on, stated where it actually lives.
//
// Both keys are dealt over the same modulus and the same public exponent, so an
// RSA signature is the unique e'th root of the message in Q_N and verification
// alone cannot tell a 2f+1 signature from an n-of-n one. What makes a quorum
// signature useless as a full certificate is that the two keys sign *different
// statements*: a collector holding only a quorum of shares can produce a
// signature over PREPARED and nothing else, and that is not what a
// FULL-PREPARE-CERTIFICATE is checked against.
func TestAQuorumThresholdSignatureIsNotAFullCertificate(t *testing.T) {
	q, err := tsig.Quorum()
	if err != nil {
		t.Fatalf("the quorum key was not dealt: %v", err)
	}
	f, err := tsig.Full()
	if err != nil {
		t.Fatalf("the full key was not dealt: %v", err)
	}

	req := transferRequest("A", "A", "B", 3, 1)
	pp := prePrepare("n1", 1, 1, req)
	prepared := msg.PreparedStatement(pp.Epoch, pp.View, pp.Seq, pp.Digest)
	allPrepared := msg.AllPreparedStatement(pp.Epoch, pp.View, pp.Seq, pp.Digest)
	if bytes.Equal(prepared, allPrepared) {
		t.Fatal("the two keys sign the same statement, so a quorum signature is already a full certificate")
	}

	// A faulty collector holding exactly a quorum of prepare shares.
	shares := make([]*tsig.Share, 0, msg.Quorum)
	for i := 1; i <= msg.Quorum; i++ {
		sh, err := tsig.Sign(q, i, prepared)
		if err != nil {
			t.Fatalf("party %d could not sign: %v", i, err)
		}
		shares = append(shares, sh)
	}
	quorumSig, err := q.Combine(prepared, shares)
	if err != nil {
		t.Fatalf("the quorum shares did not combine: %v", err)
	}
	if !q.Verify(prepared, quorumSig) {
		t.Fatal("the combined quorum signature does not verify under its own key")
	}

	// The whole point: it is not the signature a full certificate is made of.
	if f.Verify(allPrepared, quorumSig) {
		t.Fatal("a 2f+1 signature verified as the n-of-n signature a full certificate is checked against")
	}

	// And the fast path rejects a full certificate built from it, so the
	// forgery cannot make a replica skip the commit phase on 2f+1 votes.
	n, _ := newThresholdNode(t, "n2", 100*time.Millisecond)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	cert := &msg.FullPrepareCert{
		Epoch: pp.Epoch, View: pp.View, Seq: pp.Seq, Digest: pp.Digest,
		ThreshSig: quorumSig, From: "n1",
	}
	cert.Sig = keys.SignAs("n1", cert)
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: cert})
	if got := statusOf(n, 1); got == StatusC || got == StatusE {
		t.Fatalf("status = %s: a quorum signature passed as a FULL-PREPARE-CERTIFICATE", got)
	}
	n.mu.Lock()
	bad := n.stats.InvalidSigs
	n.mu.Unlock()
	if bad == 0 {
		t.Fatal("the forged full certificate was not counted as an invalid signature")
	}
}

// TestAThresholdFastPathCommitStillTravelsInAViewChange is the other half of
// the separation. The n-of-n signature over the all-prepared statement is the
// only proof a replica which committed on the fast path holds, and it is what
// the P set of its VIEW-CHANGE carries, so the next leader has to accept it as
// evidence that a quorum prepared -- it says all 3f+1 did, which is more.
func TestAThresholdFastPathCommitStillTravelsInAViewChange(t *testing.T) {
	f, err := tsig.Full()
	if err != nil {
		t.Fatalf("the full key was not dealt: %v", err)
	}
	n, _ := newThresholdNode(t, "n3", 100*time.Millisecond)

	req := transferRequest("A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	allPrepared := msg.AllPreparedStatement(pp.Epoch, pp.View, pp.Seq, pp.Digest)
	shares := make([]*tsig.Share, 0, msg.N)
	for i := 1; i <= msg.N; i++ {
		sh, err := tsig.Sign(f, i, allPrepared)
		if err != nil {
			t.Fatalf("party %d could not sign: %v", i, err)
		}
		shares = append(shares, sh)
	}
	fullSig, err := f.Combine(allPrepared, shares)
	if err != nil {
		t.Fatalf("the n-of-n shares did not combine: %v", err)
	}
	cert := &msg.FullPrepareCert{
		Epoch: pp.Epoch, View: pp.View, Seq: pp.Seq, Digest: pp.Digest,
		ThreshSig: fullSig, From: "n1",
	}
	cert.Sig = keys.SignAs("n1", cert)

	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindFullPrepareCert, FullPrepareCert: cert})
	if got := statusOf(n, 1); got != StatusE {
		t.Fatalf("status = %s, want E: the n-of-n certificate was not accepted", got)
	}

	n.mu.Lock()
	P := n.preparedSetLocked(0)
	n.mu.Unlock()
	if len(P) != 1 || P[0].Seq != 1 || P[0].ThreshSig == nil {
		t.Fatalf("P = %+v: the fast-path instance is missing from the view-change P set", P)
	}

	// A view that re-proposes the slot must not lose the execution, which means
	// the next leader must have accepted the all-prepared signature as proof.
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

// These tests keep the request, pre-prepare, VIEW-CHANGE and NEW-VIEW properly
// signed. Only the nested threshold statement/proof is wrong in the negative
// cases, so outer Ed25519 authentication cannot explain their rejection.
func TestNestedThresholdPrepareProofValidation(t *testing.T) {
	const epoch = 7
	req := transferRequestIn(epoch, "A", "A", "B", 1, 1)
	pp := prePrepare("n1", 1, 1, req)
	for _, fast := range []bool{false, true} {
		name := "quorum"
		group, err := tsig.Quorum()
		statement := msg.PreparedStatement
		count := msg.Quorum
		if fast {
			name, group, statement, count = "full", nil, msg.AllPreparedStatement, msg.N
			group, err = tsig.Full()
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, variant := range []string{"valid", "mutated", "missing", "wrong-seq", "wrong-view", "wrong-digest", "wrong-epoch"} {
			t.Run(name+"/"+variant, func(t *testing.T) {
				e, v, s, d := epoch, pp.View, pp.Seq, pp.Digest
				switch variant {
				case "wrong-seq":
					s++
				case "wrong-view":
					v++
				case "wrong-digest":
					d = transferRequestIn(epoch, "A", "A", "B", 2, 1).Digest()
				case "wrong-epoch":
					e++
				}
				stmt := statement(e, v, s, d)
				var shares []*tsig.Share
				for id := 1; id <= count; id++ {
					share, err := tsig.Sign(group, id, stmt)
					if err != nil {
						t.Fatal(err)
					}
					shares = append(shares, share)
				}
				sig, err := group.Combine(stmt, shares)
				if err != nil || !group.Verify(stmt, sig) {
					t.Fatalf("fixture did not produce a genuine threshold signature: %v", err)
				}
				if variant == "mutated" {
					sig = keys.Corrupt(sig)
				} else if variant == "missing" {
					sig = nil
				}
				p := &msg.Prepared{Seq: pp.Seq, View: pp.View, Digest: pp.Digest, PrePrep: pp, ThreshSig: sig}
				vc, nv := nestedThresholdViewMessages(epoch, p)
				if !keys.Verify(vc, vc.Sig) || !keys.Verify(nv, nv.Sig) || !keys.Verify(pp, pp.Sig) || !keys.Verify(req, req.Sig) {
					t.Fatal("outer-message or proposal authentication is invalid")
				}
				for _, route := range []string{"view-change", "new-view"} {
					t.Run(route, func(t *testing.T) {
						n, _ := newThresholdNode(t, "n7", 100*time.Millisecond)
						n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Epoch: epoch, Alive: true, ReplicaTimeoutMs: 60000, ThresholdSignatures: true, FastPathWaitMs: 100}})
						if route == "view-change" {
							n.Deliver(&msg.Envelope{Kind: msg.KindViewChange, ViewChange: vc})
						} else {
							n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
						}
						n.mu.Lock()
						defer n.mu.Unlock()
						accepted := n.vcMsgs[3]["n5"] != nil
						if route == "new-view" {
							accepted = n.view == 3 && len(n.newViews) == 1 && n.log[1] != nil && n.log[1].digest == pp.Digest
						}
						if accepted != (variant == "valid") {
							t.Fatalf("accepted=%v for %s nested proof", accepted, variant)
						}
						if variant != "valid" {
							if n.view != 1 || len(n.log) != 0 || len(n.newViews) != 0 {
								t.Fatal("bad nested evidence changed protocol state")
							}
							if variant != "missing" && n.stats.InvalidSigs == 0 {
								t.Fatal("bad nested signature did not reach cryptographic verification")
							}
						}
					})
				}
				if variant == "valid" {
					t.Run("new-view-recomputes-O", func(t *testing.T) {
						n, _ := newThresholdNode(t, "n7", 100*time.Millisecond)
						n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{Epoch: epoch, Alive: true, ReplicaTimeoutMs: 60000, ThresholdSignatures: true, FastPathWaitMs: 100}})
						other := transferRequestIn(epoch, "A", "A", "B", 2, 1)
						nv.O[0] = prePrepare("n3", 3, 1, other)
						nv.Sig = keys.SignAs("n3", nv)
						if !keys.Verify(nv, nv.Sig) || !keys.Verify(nv.O[0], nv.O[0].Sig) {
							t.Fatal("replacement O must be correctly signed")
						}
						n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
						n.mu.Lock()
						defer n.mu.Unlock()
						if n.view != 1 || len(n.log) != 0 || n.stats.Rejected == 0 || n.stats.InvalidSigs != 0 {
							t.Fatal("NEW-VIEW did not reject an authenticated O contradicting its valid threshold evidence")
						}
					})
				}
			})
		}
	}
}

func nestedThresholdViewMessages(epoch int, p *msg.Prepared) (*msg.ViewChange, *msg.NewView) {
	var carrying *msg.ViewChange
	nv := &msg.NewView{Epoch: epoch, View: 3, From: "n3"}
	for _, id := range quorumIDs() {
		vc := &msg.ViewChange{Epoch: epoch, NewView: 3, From: id}
		if id == "n5" {
			vc.P = []*msg.Prepared{p}
			carrying = vc
		}
		vc.Sig = keys.SignAs(id, vc)
		nv.V = append(nv.V, vc)
	}
	nv.O = buildO(epoch, 3, nv.V, "n3", func(m msg.Signable) []byte { return keys.SignAs("n3", m) })
	nv.Sig = keys.SignAs("n3", nv)
	return carrying, nv
}
