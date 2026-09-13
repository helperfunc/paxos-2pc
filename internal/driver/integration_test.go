package driver_test

import (
	"bytes"
	"testing"
	"time"

	"paxosbank/internal/driver"
	"paxosbank/internal/node"
	"paxosbank/internal/testcase"
)

var clients = []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}
var nodeIDs = []string{"n1", "n2", "n3", "n4", "n5"}

func balances(pairs ...any) map[string]int {
	m := make(map[string]int, len(clients))
	for _, c := range clients {
		m[c] = 10
	}
	for i := 0; i+1 < len(pairs); i += 2 {
		m[pairs[i].(string)] = pairs[i+1].(int)
	}
	return m
}

// harness runs a CSV file end to end on an in-process cluster and checks the
// datastore of every connected replica after each set.
type harness struct {
	t       *testing.T
	buf     *bytes.Buffer
	cluster *driver.MemCluster
	runner  *driver.Runner
	live    map[string]bool
	seen    map[int]map[string]bool // seq -> node -> executed, to catch double execution
}

func newHarness(t *testing.T) *harness { return newHarnessPeriod(t, 0) }

// newHarnessPeriod builds the same harness with an explicit checkpoint period;
// zero, the default, means checkpointing is off.
func newHarnessPeriod(t *testing.T, period int) *harness {
	t.Helper()
	buf := &bytes.Buffer{}
	cluster := driver.NewMemCluster(node.Config{
		Clients:          clients,
		InitialBalance:   10,
		Tick:             10 * time.Millisecond,
		ElectionTimeout:  150 * time.Millisecond,
		PrepareQuiet:     80 * time.Millisecond,
		Retransmit:       100 * time.Millisecond,
		SyncEvery:        200 * time.Millisecond,
		CheckpointPeriod: period,
	}, nodeIDs)
	r := driver.NewRunner(driver.Options{
		Cluster:         cluster,
		Clients:         clients,
		Out:             buf,
		ClientTimeout:   500 * time.Millisecond,
		MaxSends:        4,
		SettleAfterLive: 150 * time.Millisecond,
		ConvergeTimeout: 15 * time.Second,
	})
	h := &harness{t: t, buf: buf, cluster: cluster, runner: r, live: map[string]bool{}}
	t.Cleanup(func() {
		r.Close()
		_ = cluster.Close()
		if t.Failed() {
			t.Logf("driver output:\n%s", buf.String())
		}
	})
	return h
}

func (h *harness) runSet(s testcase.Set) {
	h.t.Helper()
	if err := h.runner.RunSet(s); err != nil {
		h.t.Fatal(err)
	}
	h.live = map[string]bool{}
	for _, id := range s.LiveNodes {
		h.live[id] = true
	}
	// A node failed by LF during the set is no longer connected.
	for _, id := range nodeIDs {
		if !h.live[id] {
			continue
		}
		st, err := h.cluster.Status(id)
		if err != nil || !st.Live {
			h.live[id] = false
		}
	}
}

// checkAgreement asserts that every connected replica has the same datastore,
// that no money was created or destroyed, and that each replica's log has no
// gap below its execution point.
func (h *harness) checkAgreement(setNum int) {
	h.t.Helper()
	var ref map[string]int
	var refID string
	for _, id := range nodeIDs {
		if !h.live[id] {
			continue
		}
		db, err := h.cluster.DB(id)
		if err != nil {
			h.t.Fatalf("set %d: DB(%s): %v", setNum, id, err)
		}
		total := 0
		for _, v := range db {
			total += v
			if v < 0 {
				h.t.Errorf("set %d: %s has a negative balance: %v", setNum, id, db)
			}
		}
		if total != 100 {
			h.t.Errorf("set %d: %s total money is %d, want 100 (%v)", setNum, id, total, db)
		}
		if ref == nil {
			ref, refID = db, id
			continue
		}
		for _, c := range clients {
			if db[c] != ref[c] {
				h.t.Errorf("set %d: %s and %s disagree: %s has %v, %s has %v",
					setNum, refID, id, refID, ref, id, db)
				break
			}
		}
	}
}

// checkBalances asserts the exact datastore of every connected replica.
func (h *harness) checkBalances(setNum int, want map[string]int) {
	h.t.Helper()
	for _, id := range nodeIDs {
		if !h.live[id] {
			continue
		}
		db, err := h.cluster.DB(id)
		if err != nil {
			h.t.Fatalf("set %d: DB(%s): %v", setNum, id, err)
		}
		for _, c := range clients {
			if db[c] != want[c] {
				h.t.Errorf("set %d: %s balances = %v, want %v", setNum, id, db, want)
				return
			}
		}
	}
}

// checkNoGaps asserts that every sequence number below a replica's execution
// point is executed exactly once, i.e. the log has no holes.
func (h *harness) checkNoGaps(setNum int) {
	h.t.Helper()
	for _, id := range nodeIDs {
		st, err := h.cluster.Status(id)
		if err != nil {
			continue
		}
		lines, err := h.cluster.Log(id)
		if err != nil {
			continue
		}
		executed := map[int]int{}
		for _, l := range lines {
			if l.Status == "E" {
				executed[l.Seq]++
			}
		}
		// Sequence numbers a checkpoint covers are no longer in the log; their
		// execution is in the state instead.
		for s := st.Checkpoint + 1; s <= st.LastExec; s++ {
			if executed[s] != 1 {
				h.t.Errorf("set %d: %s seq %d executed %d times (lastExec=%d)",
					setNum, id, s, executed[s], st.LastExec)
			}
		}
	}
}

func TestDemoCSV(t *testing.T) {
	sets, err := testcase.ParseFile("../../tests/demo.csv")
	if err != nil {
		t.Fatalf("parse demo.csv: %v", err)
	}
	if len(sets) != 4 {
		t.Fatalf("demo.csv: got %d sets, want 4", len(sets))
	}
	want := map[int]map[string]int{
		1: balances("A", 9, "B", 11, "C", 9, "D", 11),
		2: balances("A", 9, "B", 11, "C", 9, "D", 11, "E", 9, "F", 11, "G", 9, "H", 11),
		3: balances("C", 9, "D", 11, "E", 9, "F", 11, "G", 9, "H", 11, "I", 9, "J", 11),
		// Set 4's two LFs leave only two connected nodes, so its last
		// transaction (J, I, 1) cannot reach a quorum during the set.
		4: balances("I", 9, "J", 11),
	}
	h := newHarness(t)
	for _, s := range sets {
		h.runSet(s)
		h.checkAgreement(s.Number)
		h.checkNoGaps(s.Number)
		if w, ok := want[s.Number]; ok {
			h.checkBalances(s.Number, w)
		}
	}
}

func TestTestcasesCSV(t *testing.T) {
	sets, err := testcase.ParseFile("../../tests/testcases.csv")
	if err != nil {
		t.Fatalf("parse testcases.csv: %v", err)
	}
	if len(sets) != 10 {
		t.Fatalf("testcases.csv: got %d sets, want 10", len(sets))
	}
	s1 := balances("A", 7, "B", 6, "C", 9, "D", 11, "E", 14, "F", 8, "G", 12, "H", 8, "I", 12, "J", 13)
	s2 := balances("A", 7, "B", 4, "C", 13, "D", 11, "E", 14, "F", 8, "G", 12, "H", 8, "I", 14, "J", 9)
	s3 := balances("A", 9, "B", 1, "C", 11, "D", 11, "E", 14, "F", 11, "G", 12, "H", 8, "I", 14, "J", 9)
	s4 := balances("A", 6, "B", 1, "C", 11, "D", 11, "E", 14, "F", 11, "G", 12, "H", 11, "I", 14, "J", 9)
	s6 := balances("A", 2, "B", 6, "C", 10, "D", 11, "E", 12, "F", 13, "G", 12, "H", 11, "I", 12, "J", 11)
	s7 := balances("A", 6, "B", 6, "C", 10, "D", 11, "E", 12, "F", 11, "G", 11, "H", 12, "I", 12, "J", 9)
	s8 := balances("A", 9, "B", 8, "C", 8, "D", 13, "E", 9, "F", 11, "G", 9, "H", 14, "I", 10, "J", 9)
	s9 := balances("A", 10, "B", 9, "C", 5, "D", 14, "E", 8, "F", 9, "G", 7, "H", 17, "I", 12, "J", 9)
	want := map[int]map[string]int{
		1: s1,
		2: s2,
		3: s3,
		4: s4,
		5: s4, // no quorum: nothing can commit during set 5
		6: s6, // the set 5 transactions complete here, plus set 6's own
		7: s7,
		8: s8,
		9: s9,
		// Set 10 is five rotations of a ten-transaction cycle whose net effect
		// on every client is zero.
		10: s9,
	}
	h := newHarness(t)
	for _, s := range sets {
		h.runSet(s)
		h.checkAgreement(s.Number)
		h.checkNoGaps(s.Number)
		if w, ok := want[s.Number]; ok {
			h.checkBalances(s.Number, w)
		}
	}
}
