package node

import (
	"reflect"
	"testing"
	"time"

	"shardbank/internal/msg"
)

func TestAuditNewViewRetainsPayloadAndAcknowledgesEveryEntry(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("full-view-payload", 1, 11, 1)
	n.startCross(x, 2)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepared, Txn: x})
	r := &auditRecorder{}
	n.tr = r
	n.startElection()
	var wire *msg.Message
	for _, m := range r.messages {
		if m.Kind == msg.NewView {
			wire = m
			break
		}
	}
	if wire == nil || len(wire.Entries) != 2 {
		t.Fatal("expected P and C in transmitted NEW-VIEW")
	}
	v := n.views[len(n.views)-1]
	if !reflect.DeepEqual(v.Log, wire.Entries) || v.CommitUpto != wire.CommitUpto {
		t.Fatal("PrintView lost or changed transmitted entry parameters")
	}
	f := newTestNode(t, "n2")
	acks := &auditRecorder{}
	f.tr = acks
	f.onNewView(wire)
	for _, entry := range wire.Entries {
		found := false
		for _, m := range acks.messages {
			if m.Kind == msg.Accepted && m.Seq == entry.Seq && m.Second == entry.Second &&
				m.Phase == entry.Phase && m.Ballot == wire.Ballot && m.Txn == entry.Txn {
				found = true
			}
		}
		if !found {
			t.Fatalf("NEW-VIEW entry was not acknowledged: %+v", entry)
		}
	}
}

// auditRecorder lets a test deliver actual protocol messages in a chosen order.
// Missing deliveries model fail-stop nodes or delayed messages, not bad replicas.
type auditRecorder struct{ messages []*msg.Message }

func (r *auditRecorder) Send(_ string, m *msg.Message) {
	c := *m
	c.Entries = append([]msg.Entry(nil), m.Entries...)
	r.messages = append(r.messages, &c)
}
func (*auditRecorder) Addr() string { return "audit" }
func (*auditRecorder) Close() error { return nil }

func auditElection(t *testing.T, candidate, voter *Node) {
	t.Helper()
	candidate.lastPrepare = time.Time{}
	voter.lastLeader = time.Now().Add(-2 * voter.tm.Election)
	candidate.startElection()
	voter.onPrepare(&msg.Message{From: candidate.id, Ballot: candidate.promised})
	candidate.onPromise(&msg.Message{From: voter.id, Ballot: candidate.promised, Entries: voter.snapshotEntries()})
	if !candidate.isLeader {
		t.Fatal("the real two-replica promise quorum did not elect a leader")
	}
}

func auditInstall(leader, follower *Node) {
	follower.onNewView(&msg.Message{From: leader.id, Ballot: leader.ballot, Entries: leader.snapshotEntries()})
}

func auditAccept(leader, follower *Node, e msg.Entry) {
	follower.onAccept(&msg.Message{From: leader.id, Ballot: e.Ballot, Seq: e.Seq, Phase: e.Phase, Second: e.Second, Entries: []msg.Entry{e}})
}

func auditAccepted(leader, follower *Node, e msg.Entry) {
	leader.onAccepted(&msg.Message{From: follower.id, Ballot: e.Ballot, Seq: e.Seq, Phase: e.Phase, Second: e.Second})
}

func TestAuditDelayedParticipantVoteCannotMakeFormerLeaderPropose(t *testing.T) {
	n1, n2, n3 := newTestNode(t, "n1"), newTestNode(t, "n2"), newTestNode(t, "n3")
	for _, n := range []*Node{n1, n2, n3} {
		n.quor = 2
	}
	r := &auditRecorder{}
	n1.tr = r
	auditElection(t, n1, n2)
	auditInstall(n1, n2)
	auditInstall(n1, n3)
	x := txn("delayed-vote", 1, 11, 1)
	n1.onRequest(&msg.Message{Kind: msg.Request, Txn: x})
	p := *n1.seqLog[1]
	auditAccept(n1, n2, p)
	auditAccept(n1, n3, p)
	auditAccepted(n1, n2, p)
	p = *n1.seqLog[1]
	for _, n := range []*Node{n2, n3} {
		n.onCommit(&msg.Message{From: n1.id, Ballot: n1.ballot, Entries: []msg.Entry{p}})
	}
	// n2 replaces n1, then its own quorum chooses ABORT. n1 misses that COMMIT.
	auditElection(t, n2, n1)
	auditInstall(n2, n1)
	auditInstall(n2, n3)
	n2.tickCoordinators(time.Now().Add(time.Second))
	a := *n2.caLog[1]
	auditAccept(n2, n3, a)
	auditAccepted(n2, n3, a)
	if n2.done[x.ID].status != msg.StatusAborted {
		t.Fatal("replacement leader did not commit ABORT")
	}
	r.messages = nil
	n1.onTwoPC(&msg.Message{Kind: msg.TPCPrepared, From: "n4", Txn: x})
	for _, m := range r.messages {
		if m.Kind == msg.Accept {
			t.Fatalf("former leader emitted ACCEPT at the new leader's ballot: %+v", m)
		}
	}
	if e := n1.caLog[1]; e != nil && e.Phase == msg.Cmt {
		t.Fatal("delayed vote installed a competing COMMIT on the former leader")
	}
	// The actual chosen decision eventually arrives and all replicas undo once.
	for _, n := range []*Node{n1, n3} {
		n.onCommit(&msg.Message{From: n2.id, Ballot: n2.ballot, Entries: []msg.Entry{*n2.caLog[1]}})
		if balance(t, n, 1) != 10 || n.done[x.ID].status != msg.StatusAborted {
			t.Fatalf("%s did not converge to the chosen abort", n.id)
		}
	}
}

func TestAuditDecisionRetransmitsBeyondTwentyUntilAck(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("lost-ack", 1, 11, 1)
	n.startCross(x, 2)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepared, Txn: x})
	c := n.coords[x.ID]
	if !c.decided {
		t.Fatal("test transaction did not commit")
	}
	for i := 0; i < 25; i++ {
		n.tickCoordinators(c.lastSend.Add(n.tm.Resend))
	}
	if c.sends != 26 {
		t.Fatalf("decision retries stopped without ACK: sends=%d, want 26", c.sends)
	}
	n.onTwoPC(&msg.Message{Kind: msg.TPCAck, Txn: x})
	n.tickCoordinators(c.lastSend.Add(2 * n.tm.Resend))
	if c.sends != 26 {
		t.Fatal("decision retransmitted after ACK")
	}
}

func TestAuditNewViewAppliesDecisionAfterAlreadyExecutedPrepare(t *testing.T) {
	for _, id := range []string{"n1", "n4"} {
		for _, phase := range []msg.Phase{msg.Cmt, msg.Abrt} {
			for _, elected := range []bool{false, true} {
				name := id + "/" + phase.String()
				if elected {
					name += "/candidate"
				} else {
					name += "/backup"
				}
				t.Run(name, func(t *testing.T) {
					n := newTestNode(t, id)
					x := txn("recovered-decision", 1, 11, 1)
					p := msg.Entry{Seq: 1, Phase: msg.Prep, Ballot: n.ballot, Txn: x, Committed: true}
					n.storeEntry(&p)
					n.advance()
					if n.lastExec != 1 || len(n.wal) != 1 {
						t.Fatal("prepare did not execute")
					}
					ca := msg.Entry{Seq: 1, Phase: phase, Second: true, Ballot: n.ballot, Txn: x, Committed: true}
					b := msg.Ballot{Round: n.ballot.Round + 1, Node: n.idx}
					if elected {
						n.quor = 2
						n.candidate = true
						n.promised = b
						n.promises = map[string][]msg.Entry{n.id: {p}, "peer": {p, ca}}
						n.checkPromises(b)
					} else {
						b.Node++
						p.Ballot, ca.Ballot = b, b
						n.onNewView(&msg.Message{From: msg.NodeID(b.Node), Ballot: b, Entries: []msg.Entry{p, ca}})
					}
					if !n.caDone[1] || len(n.wal) != 0 || len(n.locks) != 0 {
						t.Fatalf("recovered decision was not applied: done=%v WAL=%v locks=%v", n.caDone, n.wal, n.locks)
					}
					item, want := 1, int64(9)
					if id == "n4" {
						item, want = 11, 11
					}
					if phase == msg.Abrt {
						want = 10
					}
					if balance(t, n, item) != want {
						t.Fatalf("wrong recovered balance, want %d", want)
					}
					n.onCommit(&msg.Message{From: n.leader, Ballot: n.ballot, Entries: []msg.Entry{*n.caLog[1]}})
					if balance(t, n, item) != want {
						t.Fatal("duplicate decision was executed twice")
					}
				})
			}
		}
	}
}
