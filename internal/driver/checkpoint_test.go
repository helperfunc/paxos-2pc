package driver

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// The end-to-end side of checkpointing. The unit tests in internal/node pin the
// mechanism; these run the supplied test file with a period small enough that
// checkpoints actually happen, and state what changes when they do.

// runFileWithPeriod is runFile with a checkpoint period installed.
func runSetsWithPeriod(t *testing.T, path string, period int, want map[int]expectation) {
	t.Helper()
	sets, err := testcase.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := testTune()
	cfg.CheckpointPeriod = period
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
		if !res.Conserved {
			t.Errorf("set %d: money is not conserved", s.Number)
		}
		if !res.Consistent {
			t.Errorf("set %d: honest live replicas disagree", s.Number)
		}
		if res.NoReply != exp.noReply {
			t.Errorf("set %d: %d transactions without a reply, want %d", s.Number, res.NoReply, exp.noReply)
		}
		if res.Installed != exp.installed {
			t.Errorf("set %d: %d views installed, want %d", s.Number, res.Installed, exp.installed)
		}
		for node, wantBal := range exp.balances {
			if got := res.Balances[node]; !equalInts(got, wantBal) {
				t.Errorf("set %d: %s balances = %v, want %v", s.Number, node, got, wantBal)
			}
		}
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

// checkpointedExpected is testcasesExpected with the one difference
// checkpointing makes: a replica that a Byzantine leader kept in the dark no
// longer ends the set stale.
//
// Set 4 is the case. Its leader n1 hides from n6, and n7 is not live, so n6
// hears from four replicas -- one short of the 2f+1 a *stable* checkpoint
// needs, which is exactly why a state transfer runs on the f+1 weak
// certificate PBFT uses for it. At a period of 3, and with four transfers
// consensus-ordered in the set, the only checkpoint boundary crossed is
// sequence number 3, so n6 catches up to the state after three transfers:
// A=9, B=10, C=10, D=11 rather than the A=9, E=11 the others reach after four.
// It is a genuine prefix of the agreed history, which is all a checkpoint ever
// promises, and it is four transfers better than the fresh datastore the same
// replica ended with before.
//
// Set 6 has all seven replicas live, so the in-dark n6 there reaches a full
// 2f+1 certificate -- but it already caught up in that set without
// checkpointing, under the honest leader of view 2, so its balances do not
// move.
var checkpointedExpected = func() map[int]expectation {
	m := map[int]expectation{}
	for k, v := range testcasesExpected {
		m[k] = v
	}
	m[4] = expectation{balances: merge(
		same([]string{"n1", "n2", "n3", "n4", "n5"}, []int{9, 10, 10, 10, 11, 10, 10, 10, 10, 10}),
		same([]string{"n6"}, []int{9, 10, 10, 11, 10, 10, 10, 10, 10, 10}),
		same([]string{"n7"}, fresh)),
		installed: 0}
	return m
}()

// TestTestcasesCSVWithCheckpointing runs the whole supplied file at a period of
// three. Every set must still produce the documented balances, views and reply
// counts, except that the in-dark replica of set 4 is restored by a state
// transfer instead of ending the set untouched.
func TestTestcasesCSVWithCheckpointing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the full test file in short mode")
	}
	runSetsWithPeriod(t, "../../tests/testcases.csv", 3, checkpointedExpected)
}

// TestInDarkReplicaCatchesUpWithASmallPeriod is set 4 on its own with a period
// of two, the case the specification names: with a checkpoint every second
// request the in-dark n6 crosses the boundary at sequence number 4 and ends the
// set with exactly the balances the replicas that could see the leader have.
func TestInDarkReplicaCatchesUpWithASmallPeriod(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 4)
	cfg := testTune()
	cfg.CheckpointPeriod = 2
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	want := []int{9, 10, 10, 10, 11, 10, 10, 10, 10, 10}
	if got := res.Balances["n6"]; !equalInts(got, want) {
		t.Errorf("the in-dark n6 ends with %v, want %v -- the whole point of checkpointing is "+
			"that it no longer has to stay behind", got, want)
	}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		if got := res.Balances[id]; !equalInts(got, want) {
			t.Errorf("%s ends with %v, want %v", id, got, want)
		}
	}
	if !res.Conserved {
		t.Error("money is not conserved")
	}
	if res.NoReply != 0 {
		t.Errorf("%d transactions went unanswered", res.NoReply)
	}
	if res.Installed != 0 {
		t.Errorf("%d view changes; set 4 is supposed to finish in view 1", res.Installed)
	}
}

// TestPrintCheckpointsReportsTheCertificates covers the new inspection command.
func TestPrintCheckpointsReportsTheCertificates(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 1)
	cfg := testTune()
	cfg.CheckpointPeriod = 2
	cfg.Auto = true
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)
	if _, err := d.RunSet(set); err != nil {
		t.Fatal(err)
	}
	d.PrintCheckpoints()
	got := out.String()
	if !strings.Contains(got, "-- PrintCheckpoints --") {
		t.Fatalf("PrintCheckpoints printed no block:\n%s", got)
	}
	for _, want := range []string{"period=2", "stable=", "seq=2", "matching="} {
		if !strings.Contains(got, want) {
			t.Errorf("the checkpoint report does not contain %q:\n%s", want, got)
		}
	}
	if !strings.Contains(got, "stable=true") {
		t.Errorf("no checkpoint became stable in a set with seven honest replicas:\n%s", got)
	}
}

// TestOldSequenceNumbersSurviveACheckpoint is the specification's explicit
// requirement that the data of completed instances is not discarded: after a
// checkpoint has gone stable, PrintStatus and PrintLog still answer for the
// sequence numbers below it.
func TestOldSequenceNumbersSurviveACheckpoint(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 1)
	cfg := testTune()
	cfg.CheckpointPeriod = 2
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	var out bytes.Buffer
	d := New(cfg, cl, hub, &out)
	if _, err := d.RunSet(set); err != nil {
		t.Fatal(err)
	}
	d.PrintStatus(1)
	d.PrintLog("n3")
	got := out.String()
	if !strings.Contains(got, "n3=E") {
		t.Errorf("sequence number 1 was discarded by the checkpoint at 2:\n%s", got)
	}
	if !strings.Contains(got, "seq=1  ") {
		t.Errorf("PrintLog(n3) no longer shows sequence number 1:\n%s", got)
	}
}
