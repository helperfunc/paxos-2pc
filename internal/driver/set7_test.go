package driver

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// Set 7 is the set that cannot reach agreement: five replicas are live and one
// of them signs everything wrongly, so only four of the five needed votes ever
// verify. Every transfer must time out, every client must give up inside its
// retry budget, the driver must still print the set's report, and the run must
// go on to set 8. These tests drive Driver.Run, the entry point the command
// line uses, rather than RunSet, because everything the report and the
// continuation depend on lives in Run.

func loadSets(t *testing.T, path string) []testcase.Set {
	t.Helper()
	sets, err := testcase.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return sets
}

// section returns the part of the driver's output that belongs to one set.
func section(t *testing.T, out string, set int) string {
	t.Helper()
	start := strings.Index(out, fmt.Sprintf("Running set %d ", set))
	if start < 0 {
		t.Fatalf("the output has no report for set %d:\n%s", set, out)
	}
	rest := out[start:]
	if next := strings.Index(rest, "\n#####"); next > 0 {
		rest = rest[:next]
	}
	return rest
}

// printDBRows returns the balance rows of the PrintDB block inside one set's
// output, keyed by replica.
func printDBRows(t *testing.T, sec string) map[string][]int {
	t.Helper()
	start := strings.Index(sec, "-- PrintDB --")
	if start < 0 {
		t.Fatalf("this set printed no PrintDB block:\n%s", sec)
	}
	block := sec[start:]
	if end := strings.Index(block, "\n--"); end > 0 {
		block = block[:end]
	}
	rows := map[string][]int{}
	for _, line := range strings.Split(block, "\n") {
		f := strings.Fields(line)
		if len(f) != 3+msg.NumClients || !strings.HasPrefix(f[0], "n") {
			continue
		}
		var bal []int
		ok := true
		for _, s := range f[2 : 2+msg.NumClients] {
			v, err := strconv.Atoi(s)
			if err != nil {
				ok = false
				break
			}
			bal = append(bal, v)
		}
		if ok {
			rows[f[0]] = bal
		}
	}
	return rows
}

// TestSet7ReportsAndTheRunContinues is the regression test for a run that
// stopped at set 7 without printing anything.
func TestSet7ReportsAndTheRunContinues(t *testing.T) {
	if testing.Short() {
		t.Skip("set 7 has to wait out the clients' retry budget")
	}
	sets := loadSets(t, "../../tests/testcases.csv")
	cfg := testTune()
	cfg.Auto = true
	cfg.Sets = []int{7, 8}
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)

	if err := d.Run(sets, strings.NewReader("")); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	got := out.String()

	sec := section(t, got, 7)
	for _, want := range []string{
		"=== Set 7 ===",
		"replied: 0, no reply: 5",
		"NO REPLY after",
		"-- PrintDB --",
		"-- PrintStatus (all sequence numbers) --",
		"-- PrintView --",
		"-- PrintLog(n1) --",
	} {
		if !strings.Contains(sec, want) {
			t.Errorf("the report for set 7 does not contain %q:\n%s", want, sec)
		}
	}

	// Nothing ever prepares, so no instance gets past PP anywhere; the two
	// replicas that are not live never log anything and stay at X.
	statuses := 0
	for _, line := range strings.Split(sec, "\n") {
		if !strings.HasPrefix(line, "PrintStatus(") {
			continue
		}
		statuses++
		for _, tok := range strings.Fields(line)[1:] {
			id, status, ok := strings.Cut(tok, "=")
			if !ok {
				t.Fatalf("cannot read %q out of %q", tok, line)
			}
			if status != "PP" && status != "X" {
				t.Errorf("%q: %s reached %s, but set 7 can never agree on anything", line, id, status)
			}
		}
		for _, id := range []string{"n6", "n7"} {
			if !strings.Contains(line, id+"=X") {
				t.Errorf("%q: the disconnected replica %s should be X", line, id)
			}
		}
		for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
			if !strings.Contains(line, id+"=PP") {
				t.Errorf("%q: %s should have logged this instance as PP", line, id)
			}
		}
	}
	if statuses < 4 {
		t.Errorf("set 7 printed %d PrintStatus lines, want one for each of the 4 transfers", statuses)
	}

	// No money moved on any replica.
	rows := printDBRows(t, sec)
	if len(rows) != len(msg.NodeIDs()) {
		t.Errorf("PrintDB listed %d replicas, want %d", len(rows), len(msg.NodeIDs()))
	}
	for id, bal := range rows {
		if !equalInts(bal, fresh) {
			t.Errorf("set 7: %s ends with %v, want %v", id, bal, fresh)
		}
	}

	// The run carried on, and set 8 is unaffected by what set 7 left behind.
	if !strings.Contains(got, "=== Set 8 ===") {
		t.Fatalf("the run did not reach set 8:\n%s", got)
	}
	rows8 := printDBRows(t, section(t, got, 8))
	for id, want := range testcasesExpected[8].balances {
		if got := rows8[id]; !equalInts(got, want) {
			t.Errorf("set 8: %s balances = %v, want %v", id, got, want)
		}
	}
}

// brokenCluster makes chosen control calls fail, the way a replica process that
// has died makes them fail.
type brokenCluster struct {
	Cluster
	mu    sync.Mutex
	node  string
	op    string // "" matches every operation
	times int    // remaining failures, 0 means "no longer"
}

func (b *brokenCluster) Control(id string, req msg.ControlReq) (msg.ControlResp, error) {
	b.mu.Lock()
	broken := id == b.node && (b.op == "" || b.op == req.Op) && b.times != 0
	if broken && b.times > 0 {
		b.times--
	}
	b.mu.Unlock()
	if broken {
		return msg.ControlResp{}, fmt.Errorf("%s on %s: connection is shut down", req.Op, id)
	}
	return b.Cluster.Control(id, req)
}

// TestARemovedReplicaIsReportedNotFatal covers the second half of the same
// failure: a replica that stops answering must cost its row in the report, not
// the report and not the sets that follow.
func TestARemovedReplicaIsReportedNotFatal(t *testing.T) {
	if testing.Short() {
		t.Skip("set 7 has to wait out the clients' retry budget")
	}
	sets := loadSets(t, "../../tests/testcases.csv")
	cfg := testTune()
	cfg.Auto = true
	cfg.Sets = []int{7, 8}
	mem := NewMemCluster(false)
	defer mem.Close()
	cl := &brokenCluster{Cluster: mem, node: "n4", op: msg.OpPrintDB, times: -1}
	hub := client.New(mem.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)

	if err := d.Run(sets, strings.NewReader("")); err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	got := out.String()
	if !strings.Contains(got, "! replica did not answer the inspection calls: n4:") {
		t.Errorf("the report does not name the replica that went away:\n%s", got)
	}
	for _, set := range []int{7, 8} {
		if !strings.Contains(got, fmt.Sprintf("=== Set %d ===", set)) {
			t.Errorf("set %d has no report:\n%s", set, got)
		}
	}
}

// TestASetThatCannotBeSetUpDoesNotAbortTheRun checks the loud-failure rule: a
// set whose flush fails says so where its report would have been, the following
// sets still run, and the run as a whole reports the failure.
func TestASetThatCannotBeSetUpDoesNotAbortTheRun(t *testing.T) {
	sets := loadSets(t, "../../tests/demo.csv")
	cfg := testTune()
	cfg.Auto = true
	cfg.Sets = []int{1, 2}
	mem := NewMemCluster(false)
	defer mem.Close()
	// Flush stops at the first replica that will not answer, so one failure is
	// enough to take out set 1 and leave set 2 alone.
	cl := &brokenCluster{Cluster: mem, node: "n4", op: msg.OpFlush, times: 1}
	hub := client.New(mem.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)

	err := d.Run(sets, strings.NewReader(""))
	if err == nil {
		t.Fatalf("Run reported success even though set 1 could not be set up:\n%s", out.String())
	}
	if !strings.Contains(err.Error(), "[1]") {
		t.Errorf("the error does not name set 1: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, "!! set 1 could not be run: flushing n4 for set 1:") {
		t.Errorf("the driver did not say why set 1 was skipped:\n%s", got)
	}
	if !strings.Contains(got, "=== Set 2 ===") {
		t.Errorf("the run stopped instead of going on to set 2:\n%s", got)
	}
}
