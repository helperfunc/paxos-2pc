package driver

import (
	"reflect"
	"testing"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/node"
)

// Exercise real election/replication first, then use the driver's control
// methods while the replica is disconnected. Replaying messages synchronously
// through Deliver avoids mistaking an undrained transport queue for rejection.
func TestOfflineQueriesRemainAvailableAndProtocolStateFrozen(t *testing.T) {
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	c := NewMemCluster(node.Config{
		Clients:         []string{"A", "B"},
		InitialBalance:  10,
		ElectionTimeout: 300 * time.Millisecond,
	}, ids)
	t.Cleanup(func() {
		c.Net().SetHook(nil)
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	first := msg.Request{Client: "A", TS: 1, Txn: msg.Txn{From: "A", To: "B", Amt: 2}}
	c.Send("n1", msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: first})
	offlineQueryWait(t, "first transaction executed on every replica", func() bool {
		for _, id := range ids {
			st, err := c.Status(id)
			if err != nil {
				t.Fatalf("Status(%s): %v", id, err)
			}
			if st.LastExec != 1 {
				return false
			}
		}
		return true
	})

	const target = "n5"
	if err := c.SetLive(target, false); err != nil {
		t.Fatalf("disconnect: %v", err)
	}
	before := readOfflineQueries(t, c, target)
	if before.status.Live || before.status.LastExec != 1 || before.seq1 != "E" || before.seq2 != "X" {
		t.Fatalf("unexpected disconnected state: %+v", before)
	}
	if !reflect.DeepEqual(before.db, map[string]int{"A": 8, "B": 12}) ||
		len(before.log) != 1 || before.log[0].Req != first || len(before.views) == 0 {
		t.Fatalf("election and executed record missing from offline queries: %+v", before)
	}

	// Preserve the actual leader's messages for the second transaction. Holding
	// every inbound message to n5 also makes the reconnect control below precise:
	// it cannot catch up via a competing SYNC response before our replay.
	held := make(chan msg.Envelope, 16)
	c.Net().SetHook(func(to string, e msg.Envelope) bool {
		if to != target {
			return true
		}
		if e.Seq == 2 && (e.Kind == msg.KAccept || e.Kind == msg.KCommit) {
			select {
			case held <- e:
			default:
			}
		}
		return false
	})
	leader := ""
	for _, id := range ids {
		st, err := c.Status(id)
		if err != nil {
			t.Fatalf("Status(%s): %v", id, err)
		}
		if st.Live && st.IsLeader {
			leader = id
			break
		}
	}
	if leader == "" {
		t.Fatal("no live leader after first transaction")
	}
	second := msg.Request{Client: "B", TS: 1, Txn: msg.Txn{From: "B", To: "A", Amt: 3}}
	c.Send(leader, msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: second})
	var accept, commit msg.Envelope
	var gotAccept, gotCommit bool
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for !gotAccept || !gotCommit {
		select {
		case e := <-held:
			if e.Req != second {
				t.Fatalf("unexpected second proposal: %+v", e)
			}
			if e.Kind == msg.KAccept {
				accept = e
				gotAccept = true
			} else {
				commit = e
				gotCommit = true
			}
		case <-timeout.C:
			t.Fatal("live quorum did not produce ACCEPT and COMMIT for second transaction")
		}
	}

	// These calls finish before querying: both messages reach the real protocol
	// entry point while SetLive(false) is already confirmed.
	c.nodes[target].Deliver(accept)
	c.nodes[target].Deliver(commit)
	after := readOfflineQueries(t, c, target)
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("protocol messages changed disconnected state:\nbefore: %+v\nafter: %+v", before, after)
	}

	// Positive control: the same valid messages must take effect once the
	// replica reconnects, first as accepted and then as executed.
	if err := c.SetLive(target, true); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	c.nodes[target].Deliver(accept)
	accepted := readOfflineQueries(t, c, target)
	if !accepted.status.Live || accepted.seq2 != "A" || accepted.status.LastExec != 1 ||
		len(accepted.log) != 2 || !reflect.DeepEqual(accepted.db, before.db) {
		t.Fatalf("reconnected replica did not accept without executing: %+v", accepted)
	}
	c.nodes[target].Deliver(commit)
	executed := readOfflineQueries(t, c, target)
	if executed.seq2 != "E" || executed.status.LastExec != 2 ||
		!reflect.DeepEqual(executed.db, map[string]int{"A": 11, "B": 9}) {
		t.Fatalf("reconnected replica did not execute committed transaction: %+v", executed)
	}
}

type offlineQuerySnapshot struct {
	status      msg.NodeStatus
	db          map[string]int
	log         []msg.LogLine
	seq1, seq2  string
	views       []msg.ViewRecord
	checkpoints []msg.CheckpointRecord
}

func readOfflineQueries(t *testing.T, c Cluster, id string) offlineQuerySnapshot {
	t.Helper()
	var s offlineQuerySnapshot
	var err error
	check := func(query string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s(%s): %v", query, id, err)
		}
	}
	s.status, err = c.Status(id)
	check("Status")
	s.db, err = c.DB(id)
	check("DB")
	s.log, err = c.Log(id)
	check("Log")
	s.seq1, err = c.SeqStatus(id, 1)
	check("SeqStatus(1)")
	s.seq2, err = c.SeqStatus(id, 2)
	check("SeqStatus(2)")
	s.views, err = c.Views(id)
	check("Views")
	s.checkpoints, err = c.Checkpoints(id)
	check("Checkpoints")
	return s
}

func offlineQueryWait(t *testing.T, what string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
