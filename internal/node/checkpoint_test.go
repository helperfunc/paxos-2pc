package node

import (
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

// newCheckpointingNode returns a live replica running the given checkpoint
// period, together with the network it is attached to.
func newCheckpointingNode(t *testing.T, id string, period int) (*Node, *transport.Network) {
	t.Helper()
	net := transport.NewNetwork()
	n := New(id, net.Endpoint(id), false)
	n.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, CheckpointPeriod: period,
	}})
	t.Cleanup(net.Close)
	return n, net
}

// drive runs one instance to execution at the replica, the ordinary way.
func drive(t *testing.T, n *Node, seq int, req *msg.Request) {
	t.Helper()
	pp := prePrepare("n1", 1, seq, req)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp, quorumIDs()...)})
	n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert,
		CommitCert: commitCert("n1", 1, seq, pp.Digest, quorumIDs()...)})
}

// checkpointFrom builds the CHECKPOINT that replica id would send for (seq, d).
func checkpointFrom(id string, seq int, digest string) *msg.Checkpoint {
	cp := &msg.Checkpoint{Seq: seq, Digest: digest, From: id}
	cp.Sig = keys.SignAs(id, cp)
	return cp
}

func ownCheckpoint(t *testing.T, n *Node, seq int) *msg.Checkpoint {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	cp, ok := n.chk.own[seq]
	if !ok {
		t.Fatalf("%s produced no checkpoint at seq %d", n.id, seq)
	}
	return cp
}

// TestCheckpointsAgreeOnTheDigest is the base property: two replicas that
// execute the same requests in the same order checkpoint the same state, so
// their digests match and either of them can be used to verify the other's
// state transfer. A replica that executed something else must not match.
func TestCheckpointsAgreeOnTheDigest(t *testing.T) {
	reqs := []*msg.Request{
		transferRequest("A", "A", "B", 1, 1),
		transferRequest("C", "C", "D", 2, 1),
		transferRequest("E", "E", "F", 3, 1),
	}

	a, _ := newCheckpointingNode(t, "n2", 3)
	b, _ := newCheckpointingNode(t, "n3", 3)
	for i, r := range reqs {
		drive(t, a, i+1, r)
		drive(t, b, i+1, r)
	}
	da := ownCheckpoint(t, a, 3).Digest
	db := ownCheckpoint(t, b, 3).Digest
	if da != db {
		t.Fatalf("two replicas that executed the same three requests digested to %s and %s",
			msg.Short(da), msg.Short(db))
	}

	// The digest covers the last-reply table as well as the balances, so a
	// replica that reached the same balances by a different route is not
	// mistaken for one that ran the same log.
	c, _ := newCheckpointingNode(t, "n4", 3)
	drive(t, c, 1, reqs[0])
	drive(t, c, 2, reqs[1])
	drive(t, c, 3, transferRequest("E", "E", "F", 4, 1)) // different amount
	if dc := ownCheckpoint(t, c, 3).Digest; dc == da {
		t.Fatal("a replica with a different state produced the same checkpoint digest")
	}
}

// TestACheckpointBecomesStableWithAQuorum walks the certificate: the replica's
// own checkpoint plus 2f+1 matching ones from peers, with a mismatched one
// mixed in to show it does not count.
func TestACheckpointBecomesStableWithAQuorum(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n2", 2)
	drive(t, n, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, n, 2, transferRequest("C", "C", "D", 2, 1))
	own := ownCheckpoint(t, n, 2)

	n.mu.Lock()
	stable := n.chk.stableSeq
	n.mu.Unlock()
	if stable != 0 {
		t.Fatalf("stable = %d with only our own checkpoint", stable)
	}

	// n7 disagrees; it must not be counted towards the certificate.
	n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom("n7", 2, "deadbeef")})
	for _, id := range []string{"n1", "n3", "n4"} {
		n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom(id, 2, own.Digest)})
	}
	n.mu.Lock()
	stable = n.chk.stableSeq
	n.mu.Unlock()
	if stable != 0 {
		t.Fatalf("stable = %d with four matching checkpoints; a quorum is %d", stable, msg.Quorum)
	}

	n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom("n5", 2, own.Digest)})
	n.mu.Lock()
	stable, dig, cert := n.chk.stableSeq, n.chk.stableDig, n.chk.stableCert
	n.mu.Unlock()
	if stable != 2 || dig != own.Digest {
		t.Fatalf("stable = (%d, %s), want (2, %s)", stable, msg.Short(dig), msg.Short(own.Digest))
	}
	if len(cert) != msg.Quorum {
		t.Fatalf("the certificate holds %d checkpoints, want %d", len(cert), msg.Quorum)
	}
	signers := map[string]bool{}
	for _, cp := range cert {
		if cp.Digest != own.Digest {
			t.Errorf("the certificate contains a checkpoint for a different digest, from %s", cp.From)
		}
		if signers[cp.From] {
			t.Errorf("the certificate counts %s twice", cp.From)
		}
		signers[cp.From] = true
	}
	if signers["n7"] {
		t.Error("the replica that disagreed is inside the certificate")
	}
}

// TestABadlySignedCheckpointIsDropped keeps the sign attacker out of a
// certificate.
func TestABadlySignedCheckpointIsDropped(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n2", 1)
	drive(t, n, 1, transferRequest("A", "A", "B", 1, 1))
	own := ownCheckpoint(t, n, 1)
	bad := checkpointFrom("n3", 1, own.Digest)
	bad.Sig = keys.Corrupt(bad.Sig)
	n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: bad})
	n.mu.Lock()
	held := len(n.chk.msgs[1])
	n.mu.Unlock()
	if held != 1 {
		t.Fatalf("the replica holds %d checkpoints for seq 1, want only its own", held)
	}
}

// TestAnInDarkReplicaIsRestoredByStateTransfer is the mechanism the spec asks
// for. Two replicas run four transfers; a third saw none of them, because the
// leader was hiding from it. It hears their checkpoints, fetches the state, and
// ends with their balances -- without ever having received a pre-prepare.
func TestAnInDarkReplicaIsRestoredByStateTransfer(t *testing.T) {
	net := transport.NewNetwork()
	defer net.Close()

	// A little cluster over one network: three replicas that execute and one
	// that is in the dark. Three is exactly the f+1 a state transfer needs and
	// two short of the 2f+1 a *stable* checkpoint needs, which is the position
	// set 4 puts the in-dark n6 in -- the leader is hiding from it and the
	// seventh replica is not live, so it can never assemble a strong
	// certificate and must be rescued by the weak one.
	nodes := map[string]*Node{}
	for _, id := range []string{"n2", "n3", "n4", "n6"} {
		nd := New(id, net.Endpoint(id), false)
		nd.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
			Alive: true, ReplicaTimeoutMs: 60000, CheckpointPeriod: 2,
		}})
		nodes[id] = nd
	}
	reqs := []*msg.Request{
		transferRequest("A", "A", "B", 1, 1),
		transferRequest("C", "C", "D", 2, 1),
		transferRequest("E", "E", "F", 3, 1),
		transferRequest("G", "G", "H", 4, 1),
	}
	for _, id := range []string{"n2", "n3", "n4"} {
		for i, r := range reqs {
			drive(t, nodes[id], i+1, r)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if balanceOf(nodes["n6"], "G") == 9 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	want := []struct {
		client  string
		balance int
	}{{"A", 9}, {"B", 11}, {"C", 8}, {"D", 12}, {"E", 7}, {"F", 13}, {"G", 6}, {"H", 14}}
	for _, w := range want {
		if got := balanceOf(nodes["n6"], w.client); got != w.balance {
			t.Errorf("the in-dark replica has %s=%d, want %d", w.client, got, w.balance)
		}
	}
	n6 := nodes["n6"]
	n6.mu.Lock()
	lastExec, transfers, lastTS := n6.lastExec, n6.stats.StateTransfers, len(n6.lastTS)
	n6.mu.Unlock()
	if lastExec != 4 {
		t.Errorf("the in-dark replica's execution point is %d, want 4", lastExec)
	}
	if transfers == 0 {
		t.Error("the in-dark replica reached the right balances without a state transfer")
	}
	if lastTS != 4 {
		t.Errorf("the installed state carries %d last-reply entries, want 4: without them the "+
			"replica would re-execute a retransmitted request", lastTS)
	}
}

// TestAStateResponseThatDoesNotMatchTheCertificateIsRejected is the safety half
// of state transfer. The signature on a STATE-RESPONSE says only who sent it;
// what makes the state safe to install is that it digests to the value f+1
// replicas independently vouched for.
func TestAStateResponseThatDoesNotMatchTheCertificateIsRejected(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n6", 2)
	honest, _ := newCheckpointingNode(t, "n2", 2)
	drive(t, honest, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, honest, 2, transferRequest("C", "C", "D", 2, 1))
	good := ownCheckpoint(t, honest, 2)

	// n6 hears f+1 matching checkpoints, so it will fetch.
	for _, id := range []string{"n2", "n3", "n4"} {
		n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom(id, 2, good.Digest)})
	}

	// A liar answers with a state of its own, correctly signed.
	lie := msg.State{Clients: msg.ClientIDs(), Balances: []int{99, 1, 10, 10, 10, 10, 10, 10, 10, 10}}
	resp := &msg.StateResponse{Seq: 2, Digest: good.Digest, State: lie, From: "n3"}
	resp.Sig = keys.SignAs("n3", resp)
	n.Deliver(&msg.Envelope{Kind: msg.KindStateResponse, StateResponse: resp})
	if got := balanceOf(n, "A"); got != 10 {
		t.Fatalf("A=%d: a state that does not digest to the certificate was installed", got)
	}

	// And a truthful answer for a sequence number nobody vouched for is
	// rejected too.
	honest.mu.Lock()
	snap := honest.chk.snaps[2]
	honest.mu.Unlock()
	resp2 := &msg.StateResponse{Seq: 9, Digest: snap.dig, State: snap.state, From: "n2"}
	resp2.Sig = keys.SignAs("n2", resp2)
	n.Deliver(&msg.Envelope{Kind: msg.KindStateResponse, StateResponse: resp2})
	n.mu.Lock()
	lastExec := n.lastExec
	n.mu.Unlock()
	if lastExec == 9 {
		t.Fatal("a state for an uncertified sequence number was installed")
	}
}

// TestViewChangeCarriesTheCheckpointCertificate covers the view-change half:
// min-s is the stable checkpoint, C proves it, and P is truncated to what was
// prepared above it.
func TestViewChangeCarriesTheCheckpointCertificate(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n3", 2)
	drive(t, n, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, n, 2, transferRequest("C", "C", "D", 2, 1))
	own := ownCheckpoint(t, n, 2)
	for _, id := range []string{"n1", "n2", "n4", "n5"} {
		n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom(id, 2, own.Digest)})
	}
	// Prepare something above the checkpoint but do not execute it.
	third := transferRequest("E", "E", "F", 3, 1)
	pp3 := prePrepare("n1", 1, 3, third)
	n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp3})
	n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: prepareCert("n1", pp3, quorumIDs()...)})

	n.mu.Lock()
	minS, dig, C := n.stableCertLocked()
	P := n.preparedSetLocked(minS)
	n.mu.Unlock()

	if minS != 2 || dig != own.Digest {
		t.Fatalf("min-s = (%d, %s), want (2, %s)", minS, msg.Short(dig), msg.Short(own.Digest))
	}
	if len(C) != msg.Quorum {
		t.Fatalf("the certificate holds %d checkpoints, want %d", len(C), msg.Quorum)
	}
	if len(P) != 1 || P[0].Seq != 3 {
		t.Fatalf("P = %+v, want only the entry above min-s (seq 3)", P)
	}
}

// TestNewViewStartsAboveMinS is the other end of it: given view-change messages
// that prove a stable checkpoint at 2, the new view's O set covers 3..max-s and
// does not re-propose what the checkpoint already covers. Before checkpointing
// O always started at 1, and every view change re-ordered the whole set.
func TestNewViewStartsAboveMinS(t *testing.T) {
	// Build a genuine certificate for a state at seq 2 by running a replica to
	// that point.
	src, _ := newCheckpointingNode(t, "n2", 2)
	drive(t, src, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, src, 2, transferRequest("C", "C", "D", 2, 1))
	stateDig := ownCheckpoint(t, src, 2).Digest
	var C []*msg.Checkpoint
	for _, id := range quorumIDs() {
		C = append(C, checkpointFrom(id, 2, stateDig))
	}

	fourth := transferRequest("G", "G", "H", 4, 1)
	var V []*msg.ViewChange
	for _, id := range quorumIDs() {
		vc := &msg.ViewChange{NewView: 2, MinS: 2, MinSDigst: stateDig, C: C, From: id}
		if id == "n5" {
			vc.P = []*msg.Prepared{{
				Seq: 4, View: 1, Digest: fourth.Digest(),
				PrePrep:  prePrepare("n1", 1, 4, fourth),
				Prepares: prepares(1, 4, fourth.Digest(), quorumIDs()...),
			}}
		}
		vc.Sig = keys.SignAs(id, vc)
		V = append(V, vc)
	}
	O := buildO(0, 2, V, "n2", func(m msg.Signable) []byte { return keys.SignAs("n2", m) })
	if len(O) != 2 {
		t.Fatalf("O has %d entries, want 2 (seq 3 and 4, min-s being 2)", len(O))
	}
	if O[0].Seq != 3 || O[0].Req.Type != msg.OpNoOp {
		t.Errorf("O[0] = seq %d %s, want a no-op at seq 3", O[0].Seq, O[0].Req.String())
	}
	if O[1].Seq != 4 || O[1].Digest != fourth.Digest() {
		t.Errorf("O[1] = seq %d digest %s, want seq 4 carrying the prepared request",
			O[1].Seq, msg.Short(O[1].Digest))
	}

	// A backup that is behind installs the new view and, because O cannot fill
	// the gap below min-s, fetches the state the certificate names.
	net := transport.NewNetwork()
	defer net.Close()
	behind := New("n4", net.Endpoint("n4"), false)
	behind.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, CheckpointPeriod: 2,
	}})
	// The source replica has to be on the same network to answer the fetch.
	srcOnNet := New("n2", net.Endpoint("n2"), false)
	srcOnNet.Control(msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
		Alive: true, ReplicaTimeoutMs: 60000, CheckpointPeriod: 2,
	}})
	drive(t, srcOnNet, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, srcOnNet, 2, transferRequest("C", "C", "D", 2, 1))

	nv := &msg.NewView{View: 2, V: V, O: O, From: "n2"}
	nv.Sig = keys.SignAs("n2", nv)
	behind.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if balanceOf(behind, "A") == 9 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := balanceOf(behind, "A"); got != 9 {
		t.Fatalf("the replica below min-s has A=%d, want 9: it never caught up", got)
	}
	behind.mu.Lock()
	lastExec, view := behind.lastExec, behind.view
	behind.mu.Unlock()
	if view != 2 {
		t.Errorf("view = %d, want 2", view)
	}
	if lastExec < 2 {
		t.Errorf("execution point = %d, want at least min-s = 2", lastExec)
	}
}

// TestAViewChangeMayNotHideAPreparedEntryBehindMinS is the safety check on the
// truncation: a replica cannot claim a checkpoint it has no certificate for and
// so drop prepared entries the new leader needs.
func TestAViewChangeMayNotHideAPreparedEntryBehindMinS(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n3", 2)
	vc := &msg.ViewChange{NewView: 2, MinS: 5, MinSDigst: "whatever", From: "n4"}
	vc.Sig = keys.SignAs("n4", vc)
	n.mu.Lock()
	ok := n.validViewChange(vc)
	n.mu.Unlock()
	if ok {
		t.Fatal("a view-change claiming min-s = 5 with no certificate was accepted")
	}

	// And a P entry at or below a properly certified min-s is refused too: the
	// checkpoint is supposed to cover it, and letting both through would let a
	// replica re-propose history the checkpoint already settled.
	src, _ := newCheckpointingNode(t, "n2", 2)
	drive(t, src, 1, transferRequest("A", "A", "B", 1, 1))
	drive(t, src, 2, transferRequest("C", "C", "D", 2, 1))
	dig := ownCheckpoint(t, src, 2).Digest
	var C []*msg.Checkpoint
	for _, id := range quorumIDs() {
		C = append(C, checkpointFrom(id, 2, dig))
	}
	req := transferRequest("A", "A", "B", 1, 1)
	vc2 := &msg.ViewChange{NewView: 2, MinS: 2, MinSDigst: dig, C: C, From: "n4", P: []*msg.Prepared{{
		Seq: 1, View: 1, Digest: req.Digest(),
		PrePrep:  prePrepare("n1", 1, 1, req),
		Prepares: prepares(1, 1, req.Digest(), quorumIDs()...),
	}}}
	vc2.Sig = keys.SignAs("n4", vc2)
	n.mu.Lock()
	ok = n.validViewChange(vc2)
	n.mu.Unlock()
	if ok {
		t.Fatal("a view-change with a P entry below its own min-s was accepted")
	}
}

// TestCheckpointingIsOffOnTheShippedDefault records the decision that the
// supplied test files behave exactly as they did before: the default period is
// a hundred executed requests and the longest set executes fifty.
func TestCheckpointingIsOffOnTheShippedDefault(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n2", DefaultCheckpointPeriod)
	for i := 1; i <= 10; i++ {
		drive(t, n, i, transferRequest("A", "A", "B", 0, int64(i)))
	}
	n.mu.Lock()
	sent := n.stats.CheckpointsSent
	n.mu.Unlock()
	if sent != 0 {
		t.Fatalf("%d checkpoint(s) sent after ten requests at a period of %d",
			sent, DefaultCheckpointPeriod)
	}
}
