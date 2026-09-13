package driver

import (
	"io"
	"strings"
	"testing"
	"time"

	"shardbank/internal/msg"
	"shardbank/internal/node"
	"shardbank/internal/testcase"
)

func fastTimers() node.Timers {
	return node.Timers{
		Tick:       5 * time.Millisecond,
		Election:   150 * time.Millisecond,
		ElectDelay: 20 * time.Millisecond,
		Heartbeat:  30 * time.Millisecond,
		Retransmit: 100 * time.Millisecond,
		Prepared:   700 * time.Millisecond,
		Resend:     200 * time.Millisecond,
		ReadWait:   300 * time.Millisecond,
		Decision:   200 * time.Millisecond,
	}
}

type system struct {
	*InProc
	t   *testing.T
	out *strings.Builder
}

func start(t *testing.T, clusters, perCluster int, serial bool) *system {
	t.Helper()
	return startWith(t, clusters, perCluster, serial, fastTimers())
}

// startWith is start with the protocol timers spelled out, for tests that need
// to widen one of them (the in-doubt tests hold the coordinator's PREPARED
// deadline open so that it cannot resolve the transaction by timing out).
func startWith(t *testing.T, clusters, perCluster int, serial bool, tm node.Timers) *system {
	t.Helper()
	out := &strings.Builder{}
	p, err := NewInProc(InProcOptions{
		Clusters:    clusters,
		PerCluster:  perCluster,
		Items:       9000,
		Dir:         t.TempDir(),
		Out:         out,
		Window:      16,
		Serial:      serial,
		Timers:      tm,
		Retries:     4,
		Timeout:     400 * time.Millisecond,
		RetryLocked: 8,
		AdminWait:   20 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return &system{InProc: p, t: t, out: out}
}

func (s *system) set(t *testing.T, file string, number int) testcase.Set {
	t.Helper()
	sets, err := testcase.Load(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range sets {
		if x.Number == number {
			return x
		}
	}
	t.Fatalf("set %d not found in %s", number, file)
	return testcase.Set{}
}

func (s *system) run(t *testing.T, set testcase.Set) *SetResult {
	t.Helper()
	r, err := s.Driver.RunSet(set)
	if err != nil {
		t.Fatalf("running set %d: %v\n%s", set.Number, err, s.out.String())
	}
	return r
}

// wantBalance asserts the balance of an item on the named replicas.
func (s *system) wantBalance(t *testing.T, item int, want int64, nodes ...string) {
	t.Helper()
	for _, n := range nodes {
		got, ok := s.Balance(n, item)
		if !ok {
			t.Errorf("%s does not hold item %d", n, item)
			continue
		}
		if got != want {
			t.Errorf("%s: item %d = %d, want %d\n%s", n, item, got, want, s.out.String())
		}
	}
}

// waitBalance waits for an item to reach want on every named replica.  A
// replica applies an entry when its COMMIT arrives, which is after the leader
// has answered the client, so a test that has just been told a transfer
// succeeded has to wait for the followers instead of assuming they are there.
func (s *system) waitBalance(t *testing.T, item int, want int64, timeout time.Duration, nodes ...string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for _, n := range nodes {
		for {
			got, ok := s.Balance(n, item)
			if ok && got == want {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: item %d = %d after %v, want %d\n%s",
					n, item, got, timeout, want, s.out.String())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (s *system) checkInvariants(t *testing.T) {
	t.Helper()
	if !s.Driver.Verify() {
		t.Errorf("invariants violated\n%s", s.out.String())
	}
}

// ------------------------------------------------------------------ tests --

func TestSet1AllNodesLive(t *testing.T) {
	s := start(t, 3, 3, false)
	r := s.run(t, s.set(t, "../../tests/testcases.csv", 1))
	s.wantBalance(t, 1001, 9, "n1", "n2", "n3")
	s.wantBalance(t, 1002, 11, "n1", "n2", "n3")
	s.wantBalance(t, 3001, 9, "n4", "n5", "n6")
	s.wantBalance(t, 3002, 11, "n4", "n5", "n6")
	s.wantBalance(t, 6001, 9, "n7", "n8", "n9")
	s.wantBalance(t, 6002, 11, "n7", "n8", "n9")
	// The two read-only requests must observe the transfers.
	reads := 0
	for _, res := range r.Results {
		if res.Txn.ReadOnly {
			reads++
			if res.Balance != 11 {
				t.Errorf("read of %d returned %d, want 11", res.Txn.Sender, res.Balance)
			}
		}
	}
	if reads != 2 {
		t.Errorf("expected 2 read-only replies, got %d", reads)
	}
	s.checkInvariants(t)
}

func TestSet4Serial(t *testing.T) {
	s := start(t, 3, 3, true)
	r := s.run(t, s.set(t, "../../tests/testcases.csv", 4))
	want := []string{
		msg.StatusSuccess, msg.StatusSuccess, msg.StatusSuccess, msg.StatusFailed,
		msg.StatusReadOK, msg.StatusReadOK, msg.StatusReadOK,
	}
	for i, w := range want {
		if r.Results[i].Status != w {
			t.Errorf("result %d = %q, want %q\n%s", i, r.Results[i].Status, w, s.out.String())
		}
	}
	s.wantBalance(t, 3001, 9, "n4", "n5", "n6")
	s.wantBalance(t, 3002, 11, "n4", "n5", "n6")
	s.wantBalance(t, 3003, 10, "n4", "n5", "n6")
	s.wantBalance(t, 3004, 0, "n4", "n5", "n6")
	s.wantBalance(t, 3005, 11, "n4", "n5", "n6")
	s.wantBalance(t, 3006, 19, "n4", "n5", "n6")
	if r.Results[4].Balance != 9 || r.Results[5].Balance != 11 || r.Results[6].Balance != 10 {
		t.Errorf("reads returned %d %d %d, want 9 11 10",
			r.Results[4].Balance, r.Results[5].Balance, r.Results[6].Balance)
	}
	s.checkInvariants(t)
}

func TestSet5CrossShardWithTwoOfThreeLive(t *testing.T) {
	s := start(t, 3, 3, true)
	s.run(t, s.set(t, "../../tests/testcases.csv", 5))
	s.wantBalance(t, 1001, 9, "n1", "n2")
	s.wantBalance(t, 3001, 11, "n4", "n5")
	s.wantBalance(t, 3002, 9, "n4", "n5")
	s.wantBalance(t, 6001, 11, "n7", "n8")
	s.wantBalance(t, 6002, 9, "n7", "n8")
	s.wantBalance(t, 1002, 11, "n1", "n2")
	// The disconnected replicas never saw anything.
	s.wantBalance(t, 1001, 10, "n3")
	s.wantBalance(t, 3001, 10, "n6")
	s.wantBalance(t, 6001, 10, "n9")
	s.checkInvariants(t)
}

func TestSet9ConcurrentConflictsAreRetriedUntilTheyCommit(t *testing.T) {
	s := start(t, 3, 3, false)
	r := s.run(t, s.set(t, "../../tests/testcases.csv", 9))
	// Seven transfers over the same handful of records, all submitted at once.
	// A leader skips whichever of them finds a record locked, so without the
	// bounded client-side retry most of the set would never execute.
	for i, res := range r.Results {
		if res.Status != msg.StatusSuccess {
			t.Errorf("transfer %d = %q after %d retries, want success\n%s",
				i, res.Status, res.Retries, s.out.String())
		}
	}
	s.wantBalance(t, 1, 11, "n1", "n2", "n3")
	s.wantBalance(t, 2, 12, "n1", "n2", "n3")
	s.wantBalance(t, 3, 9, "n1", "n2", "n3")
	s.wantBalance(t, 4, 9, "n1", "n2", "n3")
	s.wantBalance(t, 5, 9, "n1", "n2", "n3")
	s.wantBalance(t, 6, 9, "n1", "n2", "n3")
	s.wantBalance(t, 3001, 11, "n4", "n5", "n6")
	s.checkInvariants(t)
}

// TestTheSetReportFollowsTheOrderOfTheCSV checks that a failure or recovery
// is printed between the transactions it separates, not before all of them.
func TestTheSetReportFollowsTheOrderOfTheCSV(t *testing.T) {
	s := start(t, 3, 3, true)
	s.out.Reset()
	s.run(t, s.set(t, "../../tests/demo.csv", 2))
	out := s.out.String()
	want := []string{
		"(1001, 4001, 1)", "(1002, 4001, 1)", "-- fail n1 --", "-- fail n4 --",
		"(1003, 4001, 1)", "-- fail n2 --", "(4001, 1004, 1)",
	}
	prev := -1
	for _, w := range want {
		i := strings.Index(out, w)
		if i < 0 {
			t.Fatalf("the report does not mention %q\n%s", w, out)
		}
		if i < prev {
			t.Errorf("%q is reported out of CSV order\n%s", w, out)
		}
		prev = i
	}
}

func TestDemoSet2LeaderFailuresAndCoordinatorTimeout(t *testing.T) {
	s := start(t, 3, 3, true)
	r := s.run(t, s.set(t, "../../tests/demo.csv", 2))
	// The last transfer's coordinator cluster (c2) is healthy but the
	// participant cluster (c1) has lost its majority, so it must abort.
	last := r.Results[len(r.Results)-1]
	if last.Status == msg.StatusSuccess {
		t.Errorf("(4001,1004,1) must not commit: c1 has no majority left\n%s", s.out.String())
	}
	// Each of the first three transfers either committed or was fully undone,
	// so 4001 must show exactly the number of credits the client was told about.
	credits := int64(0)
	for _, res := range r.Results[:3] {
		if res.Status == msg.StatusSuccess {
			credits++
		}
	}
	if v, _ := s.Balance("n5", 4001); v != 10+credits {
		t.Errorf("4001 = %d on n5, want %d (%d committed credits)\n%s",
			v, 10+credits, credits, s.out.String())
	}
	s.checkInvariants(t)
	for _, n := range []string{"n3", "n5", "n6"} {
		if l := s.Locks(n); len(l) != 0 {
			t.Errorf("%s still holds locks %v after the set\n%s", n, l, s.out.String())
		}
	}
}

func TestDemoSet3RecoveryCatchesUp(t *testing.T) {
	s := start(t, 3, 3, true)
	s.run(t, s.set(t, "../../tests/demo.csv", 3))
	// n2 was failed, then recovered; it must agree with n3 on every item the
	// set touched.  n1 fails at the end of the set and is allowed to lag.
	for _, item := range []int{1, 2, 3, 4, 5} {
		a, ok1 := s.Balance("n2", item)
		b, ok2 := s.Balance("n3", item)
		if !ok1 || !ok2 || a != b {
			t.Errorf("after recovery n2 and n3 disagree on item %d: %d vs %d\n%s",
				item, a, b, s.out.String())
		}
	}
	s.checkInvariants(t)
}

func TestFiveClustersOfFiveNodes(t *testing.T) {
	s := start(t, 5, 5, false)
	r := s.run(t, s.set(t, "../../tests/testcases_new.csv", 15))
	for i, res := range r.Results {
		if res.Status != msg.StatusSuccess {
			t.Errorf("transaction %d = %q, want success\n%s", i, res.Status, s.out.String())
		}
	}
	// 1801 lives in c2 when there are five clusters of 1800 items.
	s.wantBalance(t, 1, 9, "n1", "n2", "n3")
	s.wantBalance(t, 1801, 11, "n6", "n7", "n8")
	s.wantBalance(t, 3601, 11, "n11", "n12", "n13")
	s.wantBalance(t, 5401, 11, "n16", "n17", "n18")
	s.wantBalance(t, 7201, 11, "n21", "n22", "n23")
	s.checkInvariants(t)
}

func TestReshardingTurnsACrossShardTransferIntoAnIntraShardOne(t *testing.T) {
	s := start(t, 3, 3, true)
	s.run(t, s.set(t, "../../tests/testcases.csv", 9))
	if s.Client.ClusterOf(3001) != 2 {
		t.Fatal("3001 should start in c2")
	}
	before, ok := s.Balance("n4", 3001)
	if !ok {
		t.Fatal("could not read 3001 before the move")
	}
	s.Driver.PrintReshard(0)
	if s.Client.ClusterOf(3001) != 1 {
		t.Fatalf("3001 should have moved to c1\n%s", s.out.String())
	}
	if !strings.Contains(s.out.String(), "(3001, c2, c1)") {
		t.Errorf("PrintReshard should report the triplet (3001, c2, c1)\n%s", s.out.String())
	}
	// The record and its balance now live on c1's replicas ...
	s.wantBalance(t, 3001, before, "n1", "n2", "n3")
	if _, ok := s.Balance("n4", 3001); ok {
		t.Error("the source cluster should no longer hold the moved record")
	}
	// ... and a transfer that used to be cross-shard is now intra-shard.
	res := s.Client.Do(s.Client.NextTxn(3001, 2, 1, false))
	if res.Status != msg.StatusSuccess {
		t.Fatalf("(3001,2,1) after resharding = %q\n%s", res.Status, s.out.String())
	}
	if got := msg.NodeIndex(res.From); got < 1 || got > 3 {
		t.Errorf("the transfer should have been served by a c1 replica, got %q", res.From)
	}
	s.wantBalance(t, 3001, before-1, "n1", "n2", "n3")
}

func TestBenchmarkRunsAndReports(t *testing.T) {
	s := start(t, 3, 3, false)
	s.Driver.Benchmark(BenchParams{N: 300, ReadPct: 20, CrossPct: 30, Skew: 0.6, Window: 16, Seed: 42})
	out := s.out.String()
	for _, want := range []string{"generated mix", "throughput", "latency mean"} {
		if !strings.Contains(out, want) {
			t.Errorf("the benchmark report is missing %q\n%s", want, out)
		}
	}
	s.checkInvariants(t)
}

func TestPrintFunctionsProduceTheRequiredFormat(t *testing.T) {
	s := start(t, 3, 3, true)
	s.run(t, s.set(t, "../../tests/testcases.csv", 3))
	s.out.Reset()
	s.Driver.PrintBalance(6001)
	line := strings.TrimSpace(s.out.String())
	if !strings.HasPrefix(line, "n7: ") || !strings.Contains(line, ", n8: ") || !strings.Contains(line, ", n9: ") {
		t.Errorf("PrintBalance format = %q, want \"n7: x, n8: y, n9: z\"", line)
	}
	s.out.Reset()
	s.Driver.PrintDB()
	if !strings.Contains(s.out.String(), "modified item") {
		t.Errorf("PrintDB output = %q", s.out.String())
	}
	s.out.Reset()
	s.Driver.PrintView()
	// Set 3 fails the leader twice, so there must be more than one new view.
	if !strings.Contains(s.out.String(), "NEW-VIEW") {
		t.Errorf("PrintView output = %q", s.out.String())
	}
	s.out.Reset()
	s.Driver.Performance()
	if !strings.Contains(s.out.String(), "throughput") {
		t.Errorf("Performance output = %q", s.out.String())
	}
}

// TestEverySetOfEveryFile is the broad regression: run all three test files
// and require the global invariants after each set.
func TestEverySetOfEveryFile(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the full test-file sweep in short mode")
	}
	for _, file := range []string{"../../tests/testcases.csv", "../../tests/demo.csv", "../../tests/testcases_new.csv"} {
		sets, err := testcase.Load(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, set := range sets {
			clusters, perCluster := 3, 3
			if set.Number == 15 {
				clusters, perCluster = 5, 5
			}
			s := start(t, clusters, perCluster, false)
			s.Driver.out = io.Discard
			if _, err := s.Driver.RunSet(set); err != nil {
				t.Fatalf("%s set %d: %v", file, set.Number, err)
			}
			if !s.Driver.Verify() {
				t.Errorf("%s set %d violated the invariants", file, set.Number)
			}
			s.Close()
		}
	}
}
