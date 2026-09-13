package node

import (
	"testing"

	"paxosbank/internal/msg"
)

// This is an alternative message schedule, not a replay of the report:
// n1+n2 hold minority values at 12/13, while n3+n4+n5 recover only 1..11.
// All accepted/committed state is produced by actual replica messages.
func TestMinoritySlots12And13CanBeReusedAfterPrefix11(t *testing.T) {
	r := &recoveryQuorumNetwork{nodes: make(map[string]*Node)}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		r.nodes[id] = newTestNode(t, id)
		r.nodes[id].SetTransport(r)
	}
	old := r.elect(t, "n1", "n2", "n3")
	// Establish an executed prefix on all five nodes without seeding log entries.
	for seq := 1; seq <= 11; seq++ {
		from, to := "E", "F"
		if seq%2 == 0 {
			from, to = to, from
		}
		x := req(from, int64(seq), from, to, 1)
		r.nodes["n1"].Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: x})
		for _, id := range []string{"n2", "n3", "n4", "n5"} {
			r.deliver(t, msg.KAccept, "n1", id, old)
			r.deliver(t, msg.KAccepted, id, "n1", old)
		}
		for _, id := range []string{"n2", "n3", "n4", "n5"} {
			r.deliver(t, msg.KCommit, "n1", id, old)
		}
		for id, n := range r.nodes {
			if n.lastExec != seq {
				t.Fatalf("%s did not execute generated prefix through %d", id, seq)
			}
		}
	}
	oldRequests := []msg.Request{req("D", 12, "D", "F", 2), req("C", 13, "C", "B", 1)}
	for i, x := range oldRequests {
		seq := 12 + i
		r.nodes["n1"].Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: x})
		r.deliver(t, msg.KAccept, "n1", "n2", old)
		r.deliver(t, msg.KAccepted, "n2", "n1", old)
		for _, id := range []string{"n1", "n2"} {
			e := r.nodes[id].log[seq]
			if e == nil || e.Req != x || e.Committed || e.Executed {
				t.Fatalf("%s has incorrect minority entry %d: %+v", id, seq, e)
			}
		}
	}
	for _, id := range []string{"n3", "n4", "n5"} {
		if n := r.nodes[id]; n.maxSeq != 11 || len(n.log) != 11 {
			t.Fatalf("%s unexpectedly learned the minority suffix", id)
		}
	}
	// Delay old leader messages and its pending-request relays. The next actual
	// promise quorum is exactly n3+n4+n5, each reporting only the prefix 1..11.
	hi := r.elect(t, "n3", "n4", "n5")
	n := r.nodes["n3"]
	if len(n.acks) != 3 || n.nextSeq != 12 || hi.Cmp(old) <= 0 {
		t.Fatalf("expected higher-ballot recovery to resume at 12, got nextSeq=%d ballot=%v", n.nextSeq, hi)
	}
	for id, a := range n.acks {
		if len(a.entries) != 11 {
			t.Fatalf("%s reported unexpected recovery input", id)
		}
	}
	v := n.views[len(n.views)-1]
	if len(v.Entries) != 11 || v.Entries[10].Seq != 11 {
		t.Fatalf("new view must end at recovered seq 11: %+v", v)
	}
	newRequests := []msg.Request{req("A", 14, "A", "B", 4), req("I", 15, "I", "D", 2)}
	for i, x := range newRequests {
		seq := 12 + i
		n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: x})
		if e := n.log[seq]; e == nil || e.Req != x || e.AcceptB != hi {
			t.Fatalf("new request did not reuse seq %d: %+v", seq, e)
		}
		for _, id := range []string{"n4", "n5"} {
			r.deliver(t, msg.KAccept, "n3", id, hi)
			r.deliver(t, msg.KAccepted, id, "n3", hi)
			if n.log[seq].Committed != (id == "n5") {
				t.Fatalf("incorrect fresh acceptance threshold at seq %d", seq)
			}
		}
		for _, id := range []string{"n1", "n2"} {
			r.deliver(t, msg.KAccept, "n3", id, hi)
			if e := r.nodes[id].log[seq]; e.Req != x || e.AcceptB != hi || e.Executed {
				t.Fatalf("%s did not replace old minority value at %d: %+v", id, seq, e)
			}
		}
	}
	if n.lastExec != 13 || n.nextSeq != 14 || n.seqOf(oldRequests[0].Key()) != 0 || n.seqOf(oldRequests[1].Key()) != 0 {
		t.Fatal("unexpected final prefix or recovery of displaced requests")
	}
	t.Log("prefix 1..11; n1+n2 accept old 12/13; quorum n3+n4+n5 recovers max=11; new transactions reuse 12/13 and overwrite both old copies")
}
