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

// TestTestcasesCSVWithCheckpointing runs the whole supplied file at a period of
// three. In set 4, n6 hears only n2-n5: n1 hides from it and n7 is offline.
// Four checkpoint messages do not authorize recovery, so its balances remain
// unchanged. The other sets retain their documented balances and view counts.
func TestTestcasesCSVWithCheckpointing(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the full test file in short mode")
	}
	runSetsWithPeriod(t, "../../tests/testcases.csv", 3, testcasesExpected)
}

// A smaller checkpoint period does not lower the certificate quorum.
func TestInDarkReplicaWaitsForAFullCheckpointCertificate(t *testing.T) {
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
	if got := res.Balances["n6"]; !equalInts(got, fresh) {
		t.Errorf("n6 installed state with only four checkpoint senders: got %v, want %v", got, fresh)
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
