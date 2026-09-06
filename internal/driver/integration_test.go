package driver

import (
	"io"
	"testing"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// expectation describes what a test set must produce.
type expectation struct {
	// balances maps a replica to the balances it must end the set with, in
	// client order A..J. Replicas that are absent are not checked.
	balances map[string][]int
	// noReply is the number of transactions that must end without a reply.
	noReply int
	// installed is the number of views a quorum of replicas installed.
	installed int
	// rounds, when non-zero, is the number of view-change rounds that must
	// have been started.
	rounds int
}

var (
	fresh    = []int{10, 10, 10, 10, 10, 10, 10, 10, 10, 10}
	all      = []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7"}
	testTune = func() Config {
		c := DefaultConfig()
		c.ReplicaTimeout = timeScale * 700 * time.Millisecond
		c.ClientTimeout = timeScale * 1200 * time.Millisecond
		c.Delay = timeScale * 80 * time.Millisecond
		c.MinAttempts = 3
		c.Stagger = timeScale * 15 * time.Millisecond
		// The fast-path wait scales with everything else: under the race
		// detector all seven prepares take an order of magnitude longer to
		// arrive, and an unscaled wait would make every instance fall back.
		c.FastPathWait = timeScale * 100 * time.Millisecond
		// The test suite runs on ed25519 votes. Threshold signatures are the
		// shipped default and are exercised by the tests in
		// threshold_test.go, but three modular exponentiations per vote across
		// every set of every run would multiply the suite's cost by an order of
		// magnitude for no extra coverage.
		c.ThresholdSignatures = false
		c.SetDeadline = timeScale * 60 * time.Second
		return c
	}
)

func same(nodes []string, bal []int) map[string][]int {
	m := map[string][]int{}
	for _, n := range nodes {
		m[n] = bal
	}
	return m
}

func merge(ms ...map[string][]int) map[string][]int {
	out := map[string][]int{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// A   B   C   D   E   F   G   H   I   J
var testcasesExpected = map[int]expectation{
	1: {balances: same(all, []int{9, 9, 9, 9, 14, 10, 10, 10, 10, 10})},
	2: {balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5"}, []int{10, 10, 10, 10, 10, 10, 9, 0, 10, 21}),
		same([]string{"n6", "n7"}, fresh))},
	3: {balances: merge(
		same([]string{"n1", "n3", "n4", "n5", "n6"}, []int{9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
		same([]string{"n2", "n7"}, fresh))},
	4: {balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5"}, []int{9, 10, 10, 10, 11, 10, 10, 10, 10, 10}),
		same([]string{"n6", "n7"}, fresh)),
		installed: 0},
	5: {balances: same(all, []int{9, 9, 9, 9, 10, 10, 11, 11, 11, 11}), installed: 1, rounds: 1},
	6: {balances: same(all, []int{9, 9, 9, 9, 14, 10, 10, 10, 10, 10}), installed: 1, rounds: 1},
	7: {balances: same(all, fresh), noReply: 5, installed: 0},
	8: {balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5", "n6"}, []int{9, 11, 8, 12, 7, 13, 6, 14, 10, 10}),
		same([]string{"n7"}, fresh)),
		installed: 1, rounds: 1},
	9: {balances: merge(
		same([]string{"n3", "n4", "n5", "n6", "n7"}, []int{9, 11, 9, 11, 9, 11, 9, 11, 10, 10}),
		same([]string{"n1", "n2"}, fresh)),
		installed: 1, rounds: 2},
	10: {balances: same(all, fresh), installed: 0},
}

var demoExpected = map[int]expectation{
	1: {balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5"}, []int{9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
		same([]string{"n6", "n7"}, fresh))},
	2: {balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5"}, []int{9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
		same([]string{"n6", "n7"}, fresh)),
		installed: 0},
	3: {balances: same(all, []int{9, 11, 9, 11, 9, 11, 9, 11, 9, 11}), installed: 1, rounds: 1},
	4: {balances: merge(
		same([]string{"n3", "n4", "n5", "n6", "n7"}, []int{9, 11, 9, 11, 9, 11, 9, 11, 9, 11}),
		same([]string{"n1", "n2"}, fresh)),
		installed: 1, rounds: 2},
	5: {balances: same(all, fresh), installed: 0},
}

func runFile(t *testing.T, path string, want map[int]expectation) {
	t.Helper()
	sets, err := testcase.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testTune()
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)

	for _, s := range sets {
		res, err := d.RunSet(s)
		if err != nil {
			t.Fatalf("set %d: %v", s.Number, err)
		}
		exp, ok := want[s.Number]
		if !ok {
			t.Fatalf("set %d has no expectation", s.Number)
		}
		// Invariants that hold for every set.
		if !res.Conserved {
			t.Errorf("set %d: money is not conserved", s.Number)
		}
		if !res.Consistent {
			t.Errorf("set %d: honest live replicas disagree", s.Number)
		}
		if res.NoReply != exp.noReply {
			t.Errorf("set %d: %d transactions without a reply, want %d", s.Number, res.NoReply, exp.noReply)
		}
		if res.Executed != len(s.Txns)-exp.noReply {
			t.Errorf("set %d: %d replies, want %d", s.Number, res.Executed, len(s.Txns)-exp.noReply)
		}
		if res.Installed != exp.installed {
			t.Errorf("set %d: %d views installed, want %d", s.Number, res.Installed, exp.installed)
		}
		if exp.rounds != 0 && res.Rounds != exp.rounds {
			t.Errorf("set %d: %d view-change rounds, want %d", s.Number, res.Rounds, exp.rounds)
		}
		for node, wantBal := range exp.balances {
			got := res.Balances[node]
			if !equalInts(got, wantBal) {
				t.Errorf("set %d: %s balances = %v, want %v", s.Number, node, got, wantBal)
			}
		}
		// A replica that is not live must not have touched its state at all.
		for _, id := range msg.NodeIDs() {
			if s.IsLive(id) {
				continue
			}
			if !equalInts(res.Balances[id], fresh) {
				t.Errorf("set %d: disconnected replica %s changed its datastore", s.Number, id)
			}
		}
	}
}

func TestTestcasesCSV(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the full test file in short mode")
	}
	runFile(t, "../../tests/testcases.csv", testcasesExpected)
}

func TestDemoCSV(t *testing.T) {
	runFile(t, "../../tests/demo.csv", demoExpected)
}

func TestSegments(t *testing.T) {
	txns := []testcase.Txn{
		{Type: msg.OpTransfer}, {Type: msg.OpTransfer},
		{Type: msg.OpRead},
		{Type: msg.OpTransfer},
	}
	got := segments(txns)
	if len(got) != 3 || len(got[0]) != 2 || len(got[1]) != 1 || len(got[2]) != 1 {
		t.Fatalf("segments = %v", got)
	}
}

// TestNoSequenceNumberExecutesTwice replays set 5, where the equivocating
// leader assigns the same request two sequence numbers, and checks that every
// replica applied each transfer exactly once.
func TestNoDoubleExecution(t *testing.T) {
	sets, err := testcase.Load("../../tests/testcases.csv")
	if err != nil {
		t.Fatal(err)
	}
	var set testcase.Set
	for _, s := range sets {
		if s.Number == 5 {
			set = s
		}
	}
	cfg := testTune()
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	// Four transfers of one unit each: exactly four senders lost a unit.
	for node, bal := range res.Balances {
		lost := 0
		for _, b := range bal {
			if b < 10 {
				lost += 10 - b
			}
		}
		if lost != 4 {
			t.Errorf("%s: %d units left their senders, want 4 (balances %v)", node, lost, bal)
		}
	}
}
