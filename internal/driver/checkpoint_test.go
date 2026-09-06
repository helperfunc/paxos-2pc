package driver_test

import (
	"sync"
	"testing"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/testcase"
)

func txn(from, to string, amt int) msg.Txn { return msg.Txn{From: from, To: to, Amt: amt} }

// TestCheckpointsAgreeAcrossReplicas runs one period's worth of transactions
// and checks that the leader published a checkpoint and that every backup
// verified the digest against the state it had executed itself.
func TestCheckpointsAgreeAcrossReplicas(t *testing.T) {
	h := newHarnessPeriod(t, 3)
	h.runSet(set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1)))
	h.checkAgreement(1)

	waitFor(t, "every replica to hold the checkpoint at 3", 10*time.Second, func() bool {
		for _, id := range nodeIDs {
			cps, err := h.cluster.Checkpoints(id)
			if err != nil || len(cps) == 0 || cps[len(cps)-1].Seq != 3 {
				return false
			}
		}
		return true
	})

	made, verified := 0, 0
	var digest string
	for _, id := range nodeIDs {
		cps, err := h.cluster.Checkpoints(id)
		if err != nil {
			t.Fatalf("Checkpoints(%s): %v", id, err)
		}
		last := cps[len(cps)-1]
		if digest == "" {
			digest = last.Digest
		} else if last.Digest != digest {
			t.Errorf("%s holds digest %s at seq %d, but another replica holds %s",
				id, last.Digest, last.Seq, digest)
		}
		switch last.How {
		case "made":
			made++
		case "verified":
			verified++
		}
	}
	if made != 1 {
		t.Errorf("%d replicas made the checkpoint, want exactly the leader", made)
	}
	if verified != len(nodeIDs)-1 {
		t.Errorf("%d replicas verified the digest against their own state, want %d",
			verified, len(nodeIDs)-1)
	}
	// The instances the checkpoint covers are gone from every log, but their
	// status is still reported as executed.
	for _, id := range nodeIDs {
		lines, err := h.cluster.Log(id)
		if err != nil {
			t.Fatalf("Log(%s): %v", id, err)
		}
		for _, l := range lines {
			if l.Seq <= 3 {
				t.Errorf("%s still holds seq %d below the checkpoint", id, l.Seq)
			}
		}
		if s, err := h.cluster.SeqStatus(id, 2); err != nil || s != msg.StatusExecuted {
			t.Errorf("%s reports status %q for a checkpointed sequence number, want E", id, s)
		}
	}
}

// TestBehindReplicaCatchesUpWithStateTransfer disconnects one replica for a
// whole set. When it comes back its peers have checkpointed the instances it
// missed away, so it has to fetch the state rather than replay the log.
func TestBehindReplicaCatchesUpWithStateTransfer(t *testing.T) {
	h := newHarnessPeriod(t, 3)
	var mu sync.Mutex
	stateResponses, oldSyncEntries := 0, 0
	h.cluster.Net().SetHook(func(to string, e msg.Envelope) bool {
		if to != "n5" {
			return true
		}
		mu.Lock()
		defer mu.Unlock()
		switch e.Kind {
		case msg.KStateResp:
			stateResponses++
		case msg.KSyncResp:
			for _, en := range e.Entries {
				if en.Seq <= 3 {
					oldSyncEntries++
				}
			}
		}
		return true
	})

	h.runSet(set(1, []string{"n1", "n2", "n3", "n4"},
		txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1),
		txn("G", "H", 1), txn("I", "J", 1), txn("B", "A", 1)))
	h.runSet(set(2, nodeIDs, txn("D", "C", 1)))
	h.checkAgreement(2)

	waitFor(t, "n5 to catch up", 15*time.Second, func() bool {
		a, err1 := h.cluster.Status("n1")
		b, err2 := h.cluster.Status("n5")
		return err1 == nil && err2 == nil && a.LastExec == b.LastExec && b.LastExec >= 7
	})

	mu.Lock()
	got, old := stateResponses, oldSyncEntries
	mu.Unlock()
	if got == 0 {
		t.Errorf("n5 never received a STATE-RESPONSE; it did not catch up by state transfer")
	}
	if old != 0 {
		t.Errorf("n5 received %d log entries at or below the checkpoint; those are discarded", old)
	}

	cps, err := h.cluster.Checkpoints("n5")
	if err != nil || len(cps) == 0 {
		t.Fatalf("n5 holds no checkpoint (%v, %v)", cps, err)
	}
	last := cps[len(cps)-1]
	if last.Seq < 6 {
		t.Errorf("n5's checkpoint is at %d, want at least 6", last.Seq)
	}
	lines, err := h.cluster.Log("n5")
	if err != nil {
		t.Fatalf("Log(n5): %v", err)
	}
	for _, l := range lines {
		if l.Seq <= last.Seq {
			t.Errorf("n5 holds seq %d at or below its checkpoint %d", l.Seq, last.Seq)
		}
	}
	want := balances("A", 10, "B", 10, "C", 10, "D", 10, "E", 9, "F", 11,
		"G", 9, "H", 11, "I", 9, "J", 11)
	for _, id := range nodeIDs {
		db, err := h.cluster.DB(id)
		if err != nil {
			t.Fatalf("DB(%s): %v", id, err)
		}
		for _, c := range clients {
			if db[c] != want[c] {
				t.Errorf("%s balances = %v, want %v", id, db, want)
				break
			}
		}
	}
}

// TestNewViewAfterCheckpointStartsAboveIt fails the leader once a checkpoint
// is in place: the new leader must build its new-view from the highest
// checkpoint in its promise quorum upwards, not from sequence number 1.
func TestNewViewAfterCheckpointStartsAboveIt(t *testing.T) {
	h := newHarnessPeriod(t, 3)
	h.runSet(set(1, nodeIDs, txn("A", "B", 1), txn("C", "D", 1), txn("E", "F", 1)))
	waitFor(t, "the checkpoint at 3", 10*time.Second, func() bool {
		for _, id := range nodeIDs {
			cps, err := h.cluster.Checkpoints(id)
			if err != nil || len(cps) == 0 || cps[len(cps)-1].Seq != 3 {
				return false
			}
		}
		return true
	})

	s := set(2, nodeIDs, txn("G", "H", 1))
	s.Steps = append([]testcase.Step{{FailLead: true}}, s.Steps...)
	h.runSet(s)
	h.checkAgreement(2)

	var newest msg.ViewRecord
	for _, id := range nodeIDs {
		vs, err := h.cluster.Views(id)
		if err != nil {
			continue
		}
		for _, v := range vs {
			if v.Ballot.Cmp(newest.Ballot) > 0 {
				newest = v
			}
		}
	}
	if newest.Ballot.IsZero() {
		t.Fatal("no new-view was recorded")
	}
	if newest.ChkSeq != 3 {
		t.Errorf("the new-view was built above checkpoint %d, want 3", newest.ChkSeq)
	}
	for _, e := range newest.Entries {
		if e.Seq <= 3 {
			t.Errorf("the new-view %s still carries seq %d, which the checkpoint covers",
				newest.Ballot, e.Seq)
		}
	}
	// The transaction of set 2 lands right above the checkpoint. Ask the new
	// leader: the old one was disconnected by the LF before it saw any of it.
	newLeader := newest.Ballot.LeaderID()
	lines, err := h.cluster.Log(newLeader)
	if err != nil {
		t.Fatalf("Log(%s): %v", newLeader, err)
	}
	found := false
	for _, l := range lines {
		if !l.Req.NoOp && l.Req.Txn == txn("G", "H", 1) {
			found = true
			if l.Seq != 4 {
				t.Errorf("set 2's transaction is at seq %d, want 4 (just above the checkpoint)",
					l.Seq)
			}
		}
	}
	if !found {
		t.Errorf("set 2's transaction is not in n1's log: %v", lines)
	}
}

// TestTestcasesCSVWithCheckpoints runs the whole supplied test file with a
// checkpoint every three requests. Checkpointing must not change a single
// result.
func TestTestcasesCSVWithCheckpoints(t *testing.T) {
	sets, err := testcase.ParseFile("../../tests/testcases.csv")
	if err != nil {
		t.Fatalf("parse testcases.csv: %v", err)
	}
	h := newHarnessPeriod(t, 3)
	for _, s := range sets {
		h.runSet(s)
		h.checkAgreement(s.Number)
		h.checkNoGaps(s.Number)
	}
	want := balances("A", 10, "B", 9, "C", 5, "D", 14, "E", 8, "F", 9,
		"G", 7, "H", 17, "I", 12, "J", 9)
	h.checkBalances(10, want)
	for _, id := range nodeIDs {
		cps, err := h.cluster.Checkpoints(id)
		if err != nil || len(cps) == 0 {
			t.Errorf("%s took no checkpoint during the run (%v)", id, err)
		}
	}
}
