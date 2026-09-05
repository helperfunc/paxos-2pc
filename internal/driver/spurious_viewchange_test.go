package driver

import (
	"io"
	"testing"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// These are the regression tests for the liveness failure set 10 showed on a
// heavily loaded machine: a backup's view-change timer expired while the
// leader was merely slow, a view change started, and afterwards a large
// fraction of the fifty transfers never completed even though every client
// retried. Slowness must cost latency, and at worst a few view changes, never
// a request.
//
// The stall hook takes the place of the load. Real CPU starvation does
// reproduce the bug -- sixteen busy-loop processes against the
// race-instrumented binary turned set 10 into a twenty-four-round view-change
// storm that executed 0 of 50 transfers in a minute -- but it reproduces it
// whenever the scheduler feels like it. The hook does the same thing on
// purpose and repeatably: a replica stops sending for a while, queueing
// everything, and then catches up. That is what a replica looks like from the
// outside when it is not being scheduled, and unlike the `time` attack it
// leaves the replica's timers running, which is the asymmetry the bug lived
// in.

func loadSet(t *testing.T, path string, number int) testcase.Set {
	t.Helper()
	sets, err := testcase.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sets {
		if s.Number == number {
			return s
		}
	}
	t.Fatalf("%s has no set %d", path, number)
	return testcase.Set{}
}

// stall describes one squeeze: every replica goes mute for mute, sends freely
// for run, and repeats that cycles times (0 = for the rest of the set).
type stall struct {
	mute   time.Duration
	run    time.Duration
	cycles int
}

// runStalledSet10 runs set 10 -- fifty concurrent transfers in a ring -- with
// the named replicas squeezed as described.
func runStalledSet10(t *testing.T, nodes []string, sq stall) SetResult {
	t.Helper()
	set := loadSet(t, "../../tests/testcases.csv", 10)
	cfg := testTune()
	cfg.StallNodes = nodes
	cfg.StallFor = sq.mute
	cfg.StallRunFor = sq.run
	cfg.StallCycles = sq.cycles
	// Six messages is one pre-prepare broadcast: the backups learn that work
	// exists and start their view-change timers, and then the squeeze begins.
	cfg.StallAfter = 6
	// A squeezed cluster is genuinely slower, so the clients get a budget that
	// outlasts the squeeze. What is under test is that every request is
	// eventually executed and answered, not that a cluster running at a
	// fraction of its speed still answers inside the ordinary 3.6 seconds: a
	// client that runs out of patience is not the protocol losing a request.
	cfg.ClientTimeout = 3 * cfg.ReplicaTimeout
	cfg.MaxRetries = 12
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MaxRetries)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// checkRingCompleted asserts what set 10 must always end with: every transfer
// answered, money conserved, and -- because the fifty one-unit transfers form
// a closed ring -- every client back on ten units at every replica.
func checkRingCompleted(t *testing.T, res SetResult) {
	t.Helper()
	if res.NoReply != 0 {
		t.Errorf("%d of %d transfers went unanswered after %d view-change round(s) in %s",
			res.NoReply, len(res.Set.Txns), res.Rounds, res.Elapsed.Round(time.Millisecond))
	}
	if res.Executed != len(res.Set.Txns) {
		t.Errorf("%d of %d transfers executed, want all of them", res.Executed, len(res.Set.Txns))
	}
	if !res.Conserved {
		t.Errorf("money is not conserved")
	}
	for _, id := range msg.NodeIDs() {
		if !equalInts(res.Balances[id], fresh) {
			t.Errorf("%s ends with %v, want %v", id, res.Balances[id], fresh)
		}
	}
}

// TestSlowLeaderIsNotDeposed states the timer rule end to end. The leader of
// view 1 is squeezed hard enough that the fifty transfers take several times
// as long as they should -- but it is never mute for as long as the
// view-change timer, so it never goes a whole timeout without executing
// something. A leader like that must not be deposed however long the whole
// burst takes, because the timer is for the earliest request still waiting and
// executing one restarts it.
//
// The rule itself is pinned deterministically by
// node.TestExecutingRestartsTheViewChangeTimer; this is the end-to-end guard
// that the burst still finishes in one view.
func TestSlowLeaderIsNotDeposed(t *testing.T) {
	if testing.Short() {
		t.Skip("the squeeze is measured in view-change timeouts")
	}
	to := testTune().ReplicaTimeout
	res := runStalledSet10(t, []string{"n1"}, stall{mute: to / 2, run: to / 20})

	if res.Elapsed < to {
		t.Fatalf("the burst finished in %s, inside one %s timer, so this test proves nothing",
			res.Elapsed.Round(time.Millisecond), to)
	}
	if res.Rounds != 0 {
		t.Errorf("%d view-change round(s) in %s against a leader that never went a %s without "+
			"executing something", res.Rounds, res.Elapsed.Round(time.Millisecond), to)
	}
	checkRingCompleted(t, res)
}

// TestSpuriousViewChangeLosesNoRequest is the regression test for what happens
// after the trigger has fired anyway. The squeeze here is longer than the
// view-change timer, so the backups are right to call a view change and no
// timer rule can prevent it; the cluster goes through a few rounds while
// whoever is leading is off the air, and then the machine frees up. Every one
// of the fifty transfers must still be executed and answered.
//
// Before the fix this is where the requests went missing: a slot that a later
// view re-proposed lost its prepared status, so it vanished from the P set of
// the next VIEW-CHANGE, the next O set came back empty, and each round threw
// away what the round before it had agreed on.
func TestSpuriousViewChangeLosesNoRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("the squeeze is measured in view-change timeouts")
	}
	to := testTune().ReplicaTimeout
	res := runStalledSet10(t, msg.NodeIDs(), stall{mute: 6 * to / 5, run: 2 * to / 5, cycles: 4})

	if res.Rounds == 0 {
		t.Fatalf("the squeeze provoked no view change, so this test proves nothing "+
			"(elapsed %s, %d replied)", res.Elapsed.Round(time.Millisecond), res.Executed)
	}
	checkRingCompleted(t, res)
}
