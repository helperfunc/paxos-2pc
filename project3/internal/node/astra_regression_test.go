package node

import (
	"testing"
	"time"

	"shardbank/internal/msg"
)

// These schedules were found by the independent joint Go/C++ review. They
// drive the ordinary handlers with delayed messages and elapsed timers.
type astraRecorder struct{ messages []msg.Message }

func (r *astraRecorder) Send(_ string, m *msg.Message) { r.messages = append(r.messages, *m) }
func (r *astraRecorder) Addr() string                  { return "astra-recorder" }
func (r *astraRecorder) Close() error                  { return nil }
func (r *astraRecorder) count(k msg.Kind) int {
	n := 0
	for _, m := range r.messages {
		if m.Kind == k {
			n++
		}
	}
	return n
}

func TestAstraRegressionReadDeadlineKeepsPreparedBalanceHidden(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startCross(txn("astra-prepared", 1, 21, 2), 3)
	for _, level := range []string{msg.Unspecified, msg.Linearizable} {
		r := msg.Txn{ID: "astra-read-" + level, Sender: 1, ReadOnly: true, Level: level, Client: "client"}
		n.startRead(r)
		n.tickReads(time.Now().Add(2 * n.tm.ReadWait))
		if got, ok := n.done[r.ID]; ok {
			t.Errorf("level %s replied %s balance=%d while unresolved prepare owns lock %q", level, got.status, got.balance, n.locks[1])
		}
	}
}

func TestAstraRegressionSelfTransferPreservesMoney(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startIntra(txn("astra-self", 1, 1, 2))
	if got := balance(t, n, 1); got != 10 {
		t.Fatalf("self transfer changed balance to %d", got)
	}
	if n.done["astra-self"].status != msg.StatusSuccess || n.lastExec != 1 {
		t.Fatal("self transfer should finish through the ordinary consensus path")
	}
}

func TestAstraRegressionAdoptedTransactionExecutesOnce(t *testing.T) {
	n := newTestNode(t, "n2")
	n.quor = 2
	n.promised, n.ballot = msg.Ballot{}, msg.Ballot{}
	old := msg.Ballot{Round: 1, Node: 1}
	x := txn("astra-retry", 1, 2, 2)
	e := msg.Entry{Seq: 1, Phase: msg.Intra, Ballot: old, Txn: x}
	n.onAccept(&msg.Message{From: "n1", Ballot: old, Seq: 1, Phase: msg.Intra, Entries: []msg.Entry{e}})
	n.startElection()
	n.onPromise(&msg.Message{From: "n3", Ballot: n.promised})
	n.onRequest(&msg.Message{Kind: msg.Request, Txn: x, From: "client"})
	for _, seq := range []int{1, 2} {
		n.onAccepted(&msg.Message{From: "n3", Ballot: n.ballot, Seq: seq, Phase: msg.Intra, Txn: x})
	}
	if got := balance(t, n, 1); got != 8 {
		t.Fatalf("retried inherited transfer changed sender to %d, want one debit to8", got)
	}
	if len(n.seqLog) != 1 {
		t.Fatalf("retry of adopted transaction allocated another slot: %d entries", len(n.seqLog))
	}
}

func TestAstraRegressionNewViewExecutesInstalledDecision(t *testing.T) {
	for _, lead := range []bool{false, true} {
		name := "follower"
		if lead {
			name = "leader"
		}
		t.Run(name, func(t *testing.T) {
			n := newTestNode(t, "n2")
			n.quor = 2
			n.promised, n.ballot = msg.Ballot{}, msg.Ballot{}
			old := msg.Ballot{Round: 1, Node: 1}
			x := txn("astra-ca", 1, 21, 2)
			prep := msg.Entry{Seq: 1, Phase: msg.Prep, Ballot: old, Committed: true, Txn: x}
			n.onCommit(&msg.Message{From: "n1", Ballot: old, Entries: []msg.Entry{prep}})
			if balance(t, n, 1) != 8 || n.lastExec != 1 {
				t.Fatal("schedule must first execute the prepare")
			}
			ca := msg.Entry{Seq: 1, Phase: msg.Abrt, Second: true, Ballot: old, Committed: true, Txn: x}
			if lead {
				n.startElection()
				n.onPromise(&msg.Message{From: "n3", Ballot: n.promised, Entries: []msg.Entry{prep, ca}})
			} else {
				n.onNewView(&msg.Message{From: "n3", Ballot: msg.Ballot{Round: 2, Node: 3}, Entries: []msg.Entry{prep, ca}})
			}
			if got := balance(t, n, 1); got != 10 || n.locked(1) || !n.caDone[1] {
				t.Fatalf("learned abort left balance=%d lock=%q applied=%v", got, n.locks[1], n.caDone[1])
			}
		})
	}
}

func TestAstraRegressionAdoptedParticipantPrepareDoesNotAllocateAbort(t *testing.T) {
	n := newTestNode(t, "n5")
	n.quor = 2
	n.promised, n.ballot = msg.Ballot{}, msg.Ballot{}
	old := msg.Ballot{Round: 1, Node: 4}
	x := txn("astra-part-retry", 1, 11, 2)
	e := msg.Entry{Seq: 1, Phase: msg.Prep, Ballot: old, Txn: x}
	n.onAccept(&msg.Message{From: "n4", Ballot: old, Seq: 1, Phase: msg.Prep, Entries: []msg.Entry{e}})
	n.startElection()
	n.onPromise(&msg.Message{From: "n6", Ballot: n.promised})
	n.onPrepareRequest(x)
	if len(n.seqLog) != 1 || n.nextSeq != 2 {
		t.Fatalf("same-ID participant PREPARE allocated another slot: nextSeq=%d entries=%d", n.nextSeq, len(n.seqLog))
	}
	n.onAccepted(&msg.Message{From: "n6", Ballot: n.ballot, Seq: 1, Phase: msg.Prep, Txn: x})
	if got := balance(t, n, 11); got != 12 || !n.parts[x.ID].prepared || n.parts[x.ID].voteAbort {
		t.Fatalf("adopted prepare should credit once and vote prepared: balance=%d state=%+v", got, n.parts[x.ID])
	}
}

func TestAstraRegressionReadRequiresItsOwnQuorumReplies(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 2
	first := msg.Txn{ID: "astra-read-expired", Sender: 1, ReadOnly: true, Client: "client"}
	n.startRead(first)
	oldProbe := n.reads[0].probeID
	n.tickReads(time.Now().Add(2 * n.tm.ReadWait))
	second := msg.Txn{ID: "astra-read-current", Sender: 1, ReadOnly: true, Client: "client"}
	n.startRead(second)
	currentProbe := n.reads[0].probeID
	for _, oldAck := range []*msg.Message{
		{From: "n2", Ballot: n.ballot},
		{From: "n2", Ballot: n.ballot, ReqID: oldProbe},
		{From: "n2", Ballot: msg.Ballot{}, ReqID: currentProbe},
	} {
		n.onHeartbeatAck(oldAck)
		if _, replied := n.done[second.ID]; replied {
			t.Fatal("a stale heartbeat acknowledgement completed the new read")
		}
	}
	n.onHeartbeatAck(&msg.Message{From: "n2", Ballot: n.ballot, ReqID: currentProbe})
	if r, ok := n.done[second.ID]; !ok || r.status != msg.StatusReadOK || r.balance != 10 {
		t.Fatalf("fresh quorum did not serve current committed balance: %+v present=%v", r, ok)
	}
}

func TestAstraRegressionDemotedLeaderDropsQueuedRead(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("astra-demotion-transfer", 1, 21, 2)
	n.startCross(x, 3)
	n.quor = 2
	r := msg.Txn{ID: "astra-demotion-read", Sender: 1, ReadOnly: true, Client: "client"}
	n.startRead(r)
	n.onHeartbeatAck(&msg.Message{From: "n2", Ballot: n.ballot, ReqID: n.reads[0].probeID})
	if _, replied := n.done[r.ID]; replied {
		t.Fatal("read must wait for the prepare's outcome")
	}
	b := msg.Ballot{Round: 2, Node: 2}
	ca := msg.Entry{Seq: 1, Phase: msg.Abrt, Second: true, Ballot: b, Committed: true, Txn: x}
	n.onCommit(&msg.Message{From: "n2", Ballot: b, Entries: []msg.Entry{ca}})
	n.tickReads(time.Now().Add(2 * n.tm.ReadWait))
	if _, replied := n.done[r.ID]; replied {
		t.Fatal("old leader served a queued read after learning a higher-ballot decision")
	}
	if n.isLeader || n.locked(1) || balance(t, n, 1) != 10 {
		t.Fatal("higher-ballot abort should demote and restore the local record")
	}
}

func TestAstraRegressionPrepareWaitsAndChoosesHighestDeferredBallot(t *testing.T) {
	n := newTestNode(t, "n2")
	n.quor = 2
	n.promised, n.ballot = msg.Ballot{}, msg.Ballot{}
	old := msg.Ballot{Round: 1, Node: 1}
	n.onHeartbeat(&msg.Message{From: "n1", Ballot: old})
	r := &astraRecorder{}
	n.SetTransport(r)
	n.onPrepare(&msg.Message{From: "n1", Ballot: msg.Ballot{Round: 2, Node: 1}})
	high := msg.Ballot{Round: 3, Node: 3}
	n.onPrepare(&msg.Message{From: "n3", Ballot: high})
	if n.promised != old || r.count(msg.Promise) != 0 {
		t.Fatal("replica promised while its leader timer was still running")
	}
	n.lastLeader = time.Now().Add(-2 * n.tm.Election)
	n.tick()
	if n.promised != high || r.count(msg.Promise) != 1 {
		t.Fatalf("timer expiry should promise once to highest deferred candidate: promised=%+v messages=%+v", n.promised, r.messages)
	}
}

func TestAstraRegressionLostPhaseOneRetriesWithoutAnotherRequest(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 2
	n.isLeader = false
	n.leader = ""
	r := &astraRecorder{}
	n.SetTransport(r)
	n.startElection()
	first := n.promised
	if r.count(msg.Prepare) != 2 {
		t.Fatal("first election should contact both other replicas")
	}
	// No response arrives. Advance only the election timeout; no new client
	// request, follower message, or recovery command prompts the retry.
	n.lastLeader = time.Now().Add(-2 * n.tm.Election)
	n.tick()
	if n.electAt.IsZero() {
		t.Fatal("expired phase1 did not schedule a retry without another request")
	}
	// Expire the retry that the node scheduled. Windows clock resolution need
	// not distinguish the two immediate tick calls.
	n.electAt = time.Now().Add(-time.Millisecond)
	n.tick()
	if !first.Less(n.promised) || r.count(msg.Prepare) < 4 {
		t.Fatalf("lost phase1 did not retry: first=%+v now=%+v prepares=%d", first, n.promised, r.count(msg.Prepare))
	}
	if n.isLeader || n.lastExec != 0 {
		t.Fatal("retrying without a quorum must not elect or execute")
	}
}

func TestAstraRegressionAbortVoteWaitsForItsConsensus(t *testing.T) {
	n := newTestNode(t, "n4")
	n.onPrepareRequest(txn("astra-lock-holder", 1, 11, 1))
	n.quor = 2
	r := &astraRecorder{}
	n.SetTransport(r)
	x := txn("astra-abort-vote", 2, 11, 1)
	n.onPrepareRequest(x)
	n.onPrepareRequest(x)
	n.onDecision(&msg.Message{Kind: msg.TPCAbort, From: "n1", Txn: x})
	if r.count(msg.TPCAbortVote) != 0 || r.count(msg.TPCAck) != 0 {
		t.Fatal("duplicate PREPARE or early decision published an unchosen abort")
	}
	n.onAccepted(&msg.Message{From: "n5", Ballot: n.ballot, Seq: n.parts[x.ID].seq, Phase: msg.Abrt, Txn: x})
	if r.count(msg.TPCAbortVote) == 0 || !n.parts[x.ID].decided {
		t.Fatal("chosen standalone abort should now publish its vote")
	}
}

func TestAstraRegressionLocalRefusalDoesNotSuppressChosenExecution(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("astra-refused-then-chosen", 1, 21, 11)
	n.startCross(x, 3)
	if n.done[x.ID].status != msg.StatusFailed || len(n.seqLog) != 0 {
		t.Fatal("old leader must first refuse locally, without a consensus entry")
	}
	// The old leader's reply and the client's retry cross in flight. A new
	// leader's quorum has a deposit before the retried transfer, so the sender
	// now has enough money and the transfer can be chosen there.
	b := msg.Ballot{Round: 2, Node: 2}
	deposit := msg.Entry{Seq: 1, Phase: msg.Intra, Ballot: b, Committed: true, Txn: txn("astra-deposit", 2, 1, 2)}
	prep := msg.Entry{Seq: 2, Phase: msg.Prep, Ballot: b, Committed: true, Txn: x}
	n.onCommit(&msg.Message{From: "n2", Ballot: b, Entries: []msg.Entry{deposit, prep}})
	decision := msg.Entry{Seq: 2, Phase: msg.Cmt, Second: true, Ballot: b, Committed: true, Txn: x}
	n.onCommit(&msg.Message{From: "n2", Ballot: b, Entries: []msg.Entry{decision}})
	if got := balance(t, n, 1); got != 1 {
		t.Fatalf("local refusal suppressed a later chosen debit: balance=%d, want1", got)
	}
}

func TestAstraRegressionLocalRefusalCannotAnswerDecisionInquiry(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("astra-refusal-inquiry", 1, 21, 11)
	n.startCross(x, 3)
	if n.done[x.ID].status != msg.StatusFailed || len(n.seqLog) != 0 {
		t.Fatal("schedule requires a refusal that never entered consensus")
	}
	r := &astraRecorder{}
	n.SetTransport(r)
	inquiry := &msg.Message{Kind: msg.TPCDecisionReq, From: "n7", Txn: x}
	n.onDecisionRequest(inquiry)
	if r.count(msg.TPCDecision) != 0 {
		t.Fatal("local refusal authorized a participant to abort without a chosen outcome")
	}
	// The replica can answer once it learns the other quorum's chosen C,
	// including when it is now a follower of that quorum's leader.
	b := msg.Ballot{Round: 2, Node: 2}
	deposit := msg.Entry{Seq: 1, Phase: msg.Intra, Ballot: b, Committed: true, Txn: txn("astra-inquiry-deposit", 2, 1, 2)}
	prep := msg.Entry{Seq: 2, Phase: msg.Prep, Ballot: b, Committed: true, Txn: x}
	decision := msg.Entry{Seq: 2, Phase: msg.Cmt, Second: true, Ballot: b, Committed: true, Txn: x}
	n.onCommit(&msg.Message{From: "n2", Ballot: b, Entries: []msg.Entry{deposit, prep, decision}})
	n.onDecisionRequest(inquiry)
	if r.count(msg.TPCDecision) != 1 || r.messages[len(r.messages)-1].Outcome != "C" {
		t.Fatalf("known chosen decision was not returned: %+v", r.messages)
	}
}

func TestAstraRegressionFollowerRecoversEntireMissingDecisionRound(t *testing.T) {
	t.Run("same-view", func(t *testing.T) { astraMissingDecisionRound(t, false) })
	t.Run("new-view-and-lost-first-sync", func(t *testing.T) { astraMissingDecisionRound(t, true) })
}

func astraMissingDecisionRound(t *testing.T, changeView bool) {
	t.Helper()
	nodes := map[string]*Node{}
	recorders := map[string]*astraRecorder{}
	positions := map[string]int{}
	for _, id := range []string{"n1", "n2", "n3"} {
		n := newTestNode(t, id)
		n.quor = 2
		n.tm.Heartbeat = 5 * time.Millisecond
		n.tm.Retransmit = 20 * time.Millisecond
		n.tm.Election = time.Second
		if id != "n1" {
			n.isLeader = false
			n.leader = "n1"
			n.ballot, n.promised = msg.Ballot{}, msg.Ballot{}
		}
		r := &astraRecorder{}
		n.SetTransport(r)
		nodes[id], recorders[id] = n, r
	}
	lossEnabled := false
	lostDecisionMessages := 0
	deliveredHeartbeats := 0
	dropFirstSync := changeView
	lostSyncRequests := 0
	pump := func() {
		for {
			progress := false
			for _, id := range []string{"n1", "n2", "n3"} {
				r := recorders[id]
				for positions[id] < len(r.messages) {
					m := r.messages[positions[id]]
					positions[id]++
					progress = true
					if lossEnabled && m.To == "n3" && m.Second && (m.Kind == msg.Accept || m.Kind == msg.Commit) {
						lostDecisionMessages++
						continue
					}
					if dropFirstSync && m.From == "n3" && m.Kind == msg.Sync {
						dropFirstSync = false
						lostSyncRequests++
						continue
					}
					if dst := nodes[m.To]; dst != nil {
						if m.To == "n3" && m.Kind == msg.Heartbeat {
							deliveredHeartbeats++
						}
						dst.Handle(&m)
					}
				}
			}
			if !progress {
				return
			}
		}
	}
	leader, follower := nodes["n1"], nodes["n3"]
	x := txn("astra-missing-whole-decision", 1, 21, 2)
	leader.startCross(x, 3)
	pump()
	if follower.lastExec != 1 || balance(t, follower, 1) != 8 || !follower.locked(1) {
		t.Fatal("all replicas must execute chosen P before the finite message loss")
	}
	if changeView {
		// Elect n2 while P is unresolved, before any A is chosen. This valid
		// NEW-VIEW carries P alone and must rebuild its missing-decision watch.
		for _, n := range nodes {
			n.lastLeader = time.Now().Add(-2 * n.tm.Election)
		}
		leader = nodes["n2"]
		leader.startElection()
		pump()
		if !leader.canPropose() || follower.ballot != leader.ballot || len(follower.views) != 1 || follower.lastExec != 1 {
			t.Fatal("schedule must install a real quorum's new view with already-executed P")
		}
	}
	// The participant does not vote. The coordinator's ordinary timeout chooses
	// A with the other replica; n3 loses both second-round messages. The variant
	// also loses the first subsequent SYNC, then every later message arrives.
	lossEnabled = true
	leader.coords[x.ID].deadline = time.Now().Add(-time.Millisecond)
	leader.tickCoordinators(time.Now())
	pump()
	lossEnabled = false
	if lostDecisionMessages != 2 || balance(t, leader, 1) != 10 || !leader.caDone[1] || follower.caLog[1] != nil {
		t.Fatalf("invalid loss schedule: dropped=%d leader=%d followerCA=%+v", lostDecisionMessages, balance(t, leader, 1), follower.caLog[1])
	}
	// Deliver every later message, including regular heartbeats and any SYNC
	// the follower initiates. There is no new request, election, or F/R command.
	until := time.Now().Add(12 * follower.tm.Retransmit)
	for time.Now().Before(until) && follower.locked(1) {
		for _, id := range []string{"n1", "n2", "n3"} {
			nodes[id].tick()
		}
		pump()
		time.Sleep(2 * time.Millisecond)
	}
	if deliveredHeartbeats == 0 {
		t.Fatal("schedule must restore and deliver regular leader traffic")
	}
	if got := balance(t, follower, 1); got != 10 || follower.locked(1) || !follower.caDone[1] {
		t.Fatalf("finite loss of the whole decision round stranded follower: balance=%d lock=%q applied=%v heartbeats=%d syncRequests=%d", got, follower.locks[1], follower.caDone[1], deliveredHeartbeats, recorders["n3"].count(msg.Sync))
	}
	if changeView && (lostSyncRequests != 1 || recorders["n3"].count(msg.Sync) < 2) {
		t.Fatal("view-change variant must recover by retrying the lost first SYNC")
	}
}
