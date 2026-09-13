package node

import (
	"sync"
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/transport"
)

func recoveryState(t *testing.T, src *Node, seq int) msg.State {
	t.Helper()
	src.mu.Lock()
	defer src.mu.Unlock()
	snap := src.chk.snaps[seq]
	if snap == nil {
		t.Fatalf("missing source snapshot %d", seq)
	}
	return cloneState(snap.state)
}

func recoveryVotes(n *Node, seq int, st msg.State) {
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom(id, seq, st.Digest())})
	}
}

func recoveryResponse(n *Node, seq int, st msg.State, from string) {
	r := &msg.StateResponse{Seq: seq, Digest: st.Digest(), State: st, From: from}
	r.Sig = keys.SignAs(from, r)
	n.Deliver(&msg.Envelope{Kind: msg.KindStateResponse, StateResponse: r})
}

func TestCheckpointRecoveryRequiresFiveMatchingAuthenticatedVotes(t *testing.T) {
	src, _ := newCheckpointingNode(t, "n2", 1)
	drive(t, src, 1, transferRequest("A", "A", "B", 1, 1))
	st := recoveryState(t, src, 1)
	dst, _ := newCheckpointingNode(t, "n6", 1)
	observed := &recoveryTransport{Transport: dst.tr}
	dst.mu.Lock()
	dst.tr = observed
	dst.mu.Unlock()
	deliver := func(cp *msg.Checkpoint) {
		dst.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: cp})
	}
	assertWaiting := func(label string) {
		t.Helper()
		// Even a correctly signed, digest-matching response cannot replace
		// local state without a complete checkpoint certificate.
		recoveryResponse(dst, 1, st, "n2")
		dst.mu.Lock()
		defer dst.mu.Unlock()
		if dst.lastExec != 0 || dst.balances["A"] != 10 || dst.stats.StateTransfers != 0 ||
			dst.chk.stableSeq != 0 || dst.chk.own[1] != nil || dst.chk.snaps[1] != nil ||
			len(dst.chk.fetching) != 0 || observed.count(msg.KindStateRequest, "") != 0 {
			t.Fatalf("%s: incomplete evidence started recovery or changed local state", label)
		}
	}
	for _, id := range []string{"n1", "n2", "n3"} {
		deliver(checkpointFrom(id, 1, st.Digest()))
	}
	assertWaiting("three votes")
	deliver(checkpointFrom("n4", 1, st.Digest()))
	assertWaiting("four votes")

	badSignature := checkpointFrom("n5", 1, st.Digest())
	badSignature.Sig = keys.Corrupt(badSignature.Sig)
	foreignEpoch := checkpointFrom("n5", 1, st.Digest())
	foreignEpoch.Epoch = 1
	foreignEpoch.Sig = keys.SignAs("n5", foreignEpoch)
	for _, invalid := range []struct {
		name string
		cp   *msg.Checkpoint
	}{
		{"duplicate signer", checkpointFrom("n4", 1, st.Digest())},
		{"bad signature", badSignature},
		{"client signer", checkpointFrom("A", 1, st.Digest())},
		{"wrong sequence", checkpointFrom("n5", 2, st.Digest())},
		{"foreign epoch", foreignEpoch},
		{"different digest", checkpointFrom("n5", 1, "different-state")},
	} {
		deliver(invalid.cp)
		assertWaiting(invalid.name)
	}

	deliver(checkpointFrom("n5", 1, st.Digest()))
	if got := observed.count(msg.KindStateRequest, ""); got != msg.Quorum {
		t.Fatalf("five valid checkpoints sent %d state requests, want %d", got, msg.Quorum)
	}
	badResponse := &msg.StateResponse{Seq: 1, Digest: st.Digest(), State: st, From: "n2"}
	badResponse.Sig = keys.Corrupt(keys.SignAs("n2", badResponse))
	dst.Deliver(&msg.Envelope{Kind: msg.KindStateResponse, StateResponse: badResponse})
	if got := balanceOf(dst, "A"); got != 10 {
		t.Fatal("five checkpoints bypassed the state-response signature check")
	}
	recoveryResponse(dst, 1, st, "n2")
	dst.mu.Lock()
	defer dst.mu.Unlock()
	if dst.lastExec != 1 || dst.balances["A"] != 9 || dst.balances["B"] != 11 ||
		dst.stats.StateTransfers != 1 || dst.chk.stableSeq != 1 || len(dst.chk.fetching) != 0 {
		t.Fatal("five valid checkpoints and a verified snapshot did not complete recovery")
	}
}

func TestCheckpointRecoverySuppressesLatestReplay(t *testing.T) {
	src, _ := newCheckpointingNode(t, "n2", 1)
	dst, _ := newCheckpointingNode(t, "n6", 1)
	r := transferRequest("A", "A", "B", 1, 1)
	drive(t, src, 1, r)
	st := recoveryState(t, src, 1)
	recoveryVotes(dst, 1, st)
	recoveryResponse(dst, 1, st, "n2")

	observed := &recoveryTransport{Transport: dst.tr}
	dst.mu.Lock()
	dst.tr = observed
	dst.mu.Unlock()
	dst.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: r})
	if got := observed.count(msg.KindReply, ""); got != 1 {
		t.Fatalf("latest retry produced %d cached replies, want 1", got)
	}
	dst.mu.Lock()
	if len(dst.pending) != 0 {
		t.Error("latest retry created pending work after recovery")
	}
	dst.mu.Unlock()

	// A Byzantine leader can put the identical signed request in a later
	// slot even after a normal client retry was answered from the cache.
	drive(t, src, 2, r)
	drive(t, dst, 2, r)
	for _, id := range []string{"A", "B"} {
		if got, want := balanceOf(dst, id), balanceOf(src, id); got != want {
			t.Fatalf("latest request re-executed after transfer: %s=%d, source=%d", id, got, want)
		}
	}
	if got := balanceOf(dst, "A"); got != 9 {
		t.Fatalf("A=%d, want 9 after exactly one transfer", got)
	}
}

func TestCheckpointRecoveryRejectsMalformedSnapshots(t *testing.T) {
	src, _ := newCheckpointingNode(t, "n2", 1)
	drive(t, src, 1, transferRequest("J", "J", "A", 10, 1))
	good := recoveryState(t, src, 1)
	tests := []struct {
		name string
		edit func(*msg.State)
	}{
		{"missing zero balance", func(st *msg.State) { st.Balances = st.Balances[:len(st.Balances)-1] }},
		{"extra balance", func(st *msg.State) { st.Balances = append(st.Balances, 99) }},
		{"duplicate account", func(st *msg.State) { st.Clients[1] = st.Clients[0] }},
		{"unsorted accounts", func(st *msg.State) { st.Clients[0], st.Clients[1] = st.Clients[1], st.Clients[0] }},
		{"empty account", func(st *msg.State) { st.Clients[0] = "" }},
		{"duplicate reply", func(st *msg.State) { st.Replies = append(st.Replies, st.Replies[0]) }},
		{"unsorted replies", func(st *msg.State) { st.Replies = append(st.Replies, msg.ClientState{Client: "A"}) }},
		{"empty reply identity", func(st *msg.State) { st.Replies[0].Client = "" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst, _ := newCheckpointingNode(t, "n6", 1)
			st := cloneState(good)
			tt.edit(&st)
			// Even a certificate and a valid signature over the malformed
			// representation do not authorize an ambiguous map installation.
			recoveryVotes(dst, 1, st)
			recoveryResponse(dst, 1, st, "n2")
			dst.mu.Lock()
			defer dst.mu.Unlock()
			if dst.lastExec != 0 || dst.stats.StateTransfers != 0 || dst.balances["J"] != 10 {
				t.Fatal("malformed snapshot changed live state")
			}
			if dst.chk.fetching[1] == nil {
				t.Fatal("invalid response cancelled the outstanding recovery attempt")
			}
		})
	}

	// This malformed wire form used to preserve the honest signature because
	// the encoder supplies zero for a missing balance. It must still be rejected.
	dst, _ := newCheckpointingNode(t, "n6", 1)
	recoveryVotes(dst, 1, good)
	r := &msg.StateResponse{Seq: 1, Digest: good.Digest(), State: cloneState(good), From: "n2"}
	r.Sig = keys.SignAs("n2", r)
	r.State.Balances = r.State.Balances[:len(r.State.Balances)-1]
	dst.Deliver(&msg.Envelope{Kind: msg.KindStateResponse, StateResponse: r})
	dst.mu.Lock()
	defer dst.mu.Unlock()
	if dst.lastExec != 0 {
		t.Fatal("truncated zero balance advanced execution")
	}
}

func TestCheckpointRecoveryReplacesStateAndPreservesHistory(t *testing.T) {
	src, _ := newCheckpointingNode(t, "n2", 1)
	dst, _ := newCheckpointingNode(t, "n6", 1)
	first := transferRequest("A", "A", "B", 1, 1)
	drive(t, src, 1, first)
	drive(t, dst, 1, first)
	drive(t, src, 2, transferRequest("C", "C", "D", 2, 1))
	st := recoveryState(t, src, 2)
	dst.mu.Lock()
	oldSnapshot := dst.chk.snaps[1].state.Digest()
	dst.balances["obsolete-account"] = 999
	dst.lastTS["J"] = 99
	dst.lastReply["J"] = execResult{client: "J", timestamp: 99, result: "obsolete"}
	dst.applied["obsolete-digest"] = dst.lastReply["J"]
	dst.mu.Unlock()
	recoveryVotes(dst, 2, st)
	recoveryResponse(dst, 2, st, "n2")

	dst.mu.Lock()
	defer dst.mu.Unlock()
	installed := dst.stateLocked()
	if installed.Digest() != st.Digest() || dst.lastExec != 2 {
		t.Fatal("installed logical state differs from the certified snapshot")
	}
	if _, exists := dst.balances["obsolete-account"]; exists {
		t.Error("installation merged an old account into replacement state")
	}
	if _, exists := dst.lastTS["J"]; exists || len(dst.applied) != 0 {
		t.Error("installation retained stale deduplication state")
	}
	if dst.seqCounter < 2 {
		t.Error("leader sequence allocation remains below the transferred prefix")
	}
	if dst.log[1] == nil || dst.chk.snaps[1].state.Digest() != oldSnapshot {
		t.Error("installation discarded consensus history or changed a frozen snapshot")
	}
	st.Balances[0] = 777
	if dst.chk.snaps[2].state.Digest() != installed.Digest() {
		t.Error("installed historical snapshot aliases the received message")
	}
}

func TestCheckpointRecoveryRequiresReplicaRoles(t *testing.T) {
	dst, _ := newCheckpointingNode(t, "n6", 1)
	dst.mu.Lock()
	st := dst.stateLocked()
	dst.mu.Unlock()
	var cert []*msg.Checkpoint
	for _, client := range []string{"A", "B", "C", "D", "E"} {
		cp := checkpointFrom(client, 1, st.Digest())
		cert = append(cert, cp)
		dst.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: cp})
	}
	dst.mu.Lock()
	if dst.validCheckpointCert(1, st.Digest(), cert) || dst.chk.stableSeq != 0 || len(dst.chk.msgs[1]) != 0 {
		t.Error("client identities counted toward a replica checkpoint certificate")
	}
	dst.mu.Unlock()
	recoveryVotes(dst, 1, st)
	recoveryResponse(dst, 1, st, "A")
	dst.mu.Lock()
	if dst.lastExec != 0 {
		t.Error("a client acted as a state donor")
	}
	dst.mu.Unlock()

	src, _ := newCheckpointingNode(t, "n2", 1)
	drive(t, src, 1, transferRequest("A", "A", "B", 1, 1))
	req := &msg.StateRequest{Seq: 1, Digest: ownCheckpoint(t, src, 1).Digest, From: "A"}
	req.Sig = keys.SignAs("A", req)
	src.Deliver(&msg.Envelope{Kind: msg.KindStateRequest, StateRequest: req})
	src.mu.Lock()
	defer src.mu.Unlock()
	if src.stats.StatesServed != 0 {
		t.Error("client identity requested replica state transfer")
	}
}

func TestCheckpointRecoveryRetriesDroppedTraffic(t *testing.T) {
	for _, loss := range []string{"requests", "response", "invalid response"} {
		t.Run(loss, func(t *testing.T) {
			src, _ := newCheckpointingNode(t, "n2", 1)
			drive(t, src, 1, transferRequest("A", "A", "B", 1, 1))
			st := recoveryState(t, src, 1)
			dst, net := newCheckpointingNode(t, "n6", 1)
			observed := &recoveryTransport{Transport: dst.tr}
			if loss == "requests" {
				observed.dropRequests = msg.Quorum
			}
			dst.mu.Lock()
			dst.tr = observed
			dst.baseTO = 100 * time.Millisecond
			dst.mu.Unlock()
			donor := net.Endpoint("n2")
			responses := 0 // the donor transport invokes its handler serially
			donor.SetHandler(func(env *msg.Envelope) {
				if env.Kind != msg.KindStateRequest {
					return
				}
				responses++
				if responses == 1 && loss == "response" {
					return
				}
				r := &msg.StateResponse{Seq: 1, Digest: st.Digest(), State: cloneState(st), From: "n2"}
				if responses == 1 && loss == "invalid response" {
					r.State.Balances[0]++
				}
				r.Sig = keys.SignAs("n2", r)
				donor.Send("n6", &msg.Envelope{Kind: msg.KindStateResponse, StateResponse: r})
			})
			recoveryVotes(dst, 1, st)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) && balanceOf(dst, "A") != 9 {
				time.Sleep(5 * time.Millisecond)
			}
			if balanceOf(dst, "A") != 9 {
				t.Fatal("recovery did not retry the final checkpoint after transient loss")
			}
			if observed.count(msg.KindStateRequest, "") < 2*msg.Quorum {
				t.Fatal("recovery completed without retrying the lost attempt")
			}
			dst.mu.Lock()
			defer dst.mu.Unlock()
			if len(dst.chk.fetching) != 0 {
				t.Error("completed transfer left a retry timer outstanding")
			}
		})
	}
}

func TestCheckpointRecoveryAddsNewDonorsDuringAttempt(t *testing.T) {
	dst, _ := newCheckpointingNode(t, "n6", 1)
	observed := &recoveryTransport{Transport: dst.tr}
	dst.mu.Lock()
	dst.tr = observed
	st := dst.stateLocked()
	dst.mu.Unlock()
	recoveryVotes(dst, 1, st)
	dst.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom("n7", 1, st.Digest())})
	if got := observed.count(msg.KindStateRequest, "n7"); got != 1 {
		t.Fatalf("new donor received %d requests before the attempt timeout, want 1", got)
	}
	dst.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom("n7", 1, st.Digest())})
	if got := observed.count(msg.KindStateRequest, "n7"); got != 1 {
		t.Fatalf("duplicate evidence produced a request storm: %d requests to n7", got)
	}
}

func TestCheckpointRecoveryStableWindowResumesPending(t *testing.T) {
	n, _ := newCheckpointingNode(t, "n1", 1)
	n.mu.Lock()
	n.seqCounter = sequenceWindow
	st := n.stateLocked()
	n.mu.Unlock()
	req := transferRequest("A", "A", "B", 1, 1)
	n.Deliver(&msg.Envelope{Kind: msg.KindRequest, Request: req})
	n.mu.Lock()
	_, assigned := n.assigned[req.Digest()]
	n.mu.Unlock()
	if assigned {
		t.Fatal("leader assigned beyond the current admission window")
	}
	for _, id := range []string{"n2", "n3", "n4", "n5", "n7"} {
		n.Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, Checkpoint: checkpointFrom(id, 1, st.Digest())})
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if got := n.assigned[req.Digest()]; got != sequenceWindow+1 {
		t.Fatalf("stable checkpoint left pending request unassigned: seq=%d", got)
	}
}

func TestCheckpointRecoveryCallbacksCannotCrossLifecycle(t *testing.T) {
	for _, op := range []string{msg.OpFlush, msg.OpQuiesce, msg.OpShutdown} {
		t.Run(op, func(t *testing.T) {
			dst, _ := newCheckpointingNode(t, "n6", 1)
			observed := &recoveryTransport{Transport: dst.tr}
			dst.mu.Lock()
			dst.tr = observed
			st := dst.stateLocked()
			dst.mu.Unlock()
			recoveryVotes(dst, 1, st)
			dst.mu.Lock()
			old, epoch, attempt := dst.chk, dst.epoch, dst.chk.fetching[1]
			dst.mu.Unlock()
			dst.Control(msg.ControlReq{Op: op, Cfg: msg.SetConfig{Alive: true, Epoch: 1, CheckpointPeriod: 1}})
			before := observed.count(msg.KindStateRequest, "")
			// A timer callback might already be waiting on the node mutex
			// when lifecycle control stops it. Exercise that exact stale call.
			dst.retryStateTransfer(old, epoch, 1, attempt)
			if observed.count(msg.KindStateRequest, "") != before {
				t.Error("stale recovery callback sent requests after lifecycle control")
			}
			dst.mu.Lock()
			defer dst.mu.Unlock()
			if len(dst.chk.fetching) != 0 || len(old.fetching) != 0 {
				t.Error("lifecycle control left recovery attempts outstanding")
			}
		})
	}
}

type recoverySend struct {
	kind msg.Kind
	to   string
}

type recoveryTransport struct {
	transport.Transport
	mu           sync.Mutex
	sends        []recoverySend
	dropRequests int
}

func (tr *recoveryTransport) Send(to string, env *msg.Envelope) {
	tr.mu.Lock()
	tr.sends = append(tr.sends, recoverySend{kind: env.Kind, to: to})
	drop := env.Kind == msg.KindStateRequest && tr.dropRequests > 0
	if drop {
		tr.dropRequests--
	}
	tr.mu.Unlock()
	if !drop {
		tr.Transport.Send(to, env)
	}
}

func (tr *recoveryTransport) count(kind msg.Kind, to string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	total := 0
	for _, send := range tr.sends {
		if send.kind == kind && (to == "" || send.to == to) {
			total++
		}
	}
	return total
}
