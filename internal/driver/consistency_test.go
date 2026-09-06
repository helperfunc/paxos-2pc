package driver

import (
	"io"
	"strings"
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/testcase"
)

// TestASequentialReadSeesAStaleValueALinearizableReadCannot is the difference
// between the two read levels, made visible.
//
// Two replicas are cut off from every decision -- they never receive the COMMIT
// and their catch-up SYNC is answered by nothing -- so they sit on the balance
// the set started with while the leader has moved on.  A sequential read is
// allowed to land on one of them and return the old value; that is the whole
// point of the level, and the value is still a prefix of the same total order.
// A linearizable read of the same record, at the same moment, must return the
// new one.
func TestASequentialReadSeesAStaleValueALinearizableReadCannot(t *testing.T) {
	s := start(t, 3, 3, false)
	s.warmUp(t, [2]int{1001, 1002})
	s.waitBalance(t, 1002, 11, 4*time.Second, "n1", "n2", "n3")

	lead := s.waitLeader(t, 4*time.Second, "n1", "n2", "n3")
	var lag []string
	for _, n := range []string{"n1", "n2", "n3"} {
		if n != lead {
			lag = append(lag, n)
		}
	}
	lagging := func(id string) bool { return id == lag[0] || id == lag[1] }

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return lagging(to) && (m.Kind == msg.Commit || m.Kind == msg.SyncRep)
	})
	if r := s.Client.Submit(1003, 1004, 1, false); r.Status != msg.StatusSuccess {
		t.Fatalf("(1003,1004,1) = %q\n%s", r.Status, s.out.String())
	}
	h.waitHeld(t, 1, 2*time.Second)

	// The leader has executed the transfer and can prove it still leads.
	lin := s.Client.SubmitAt(1004, 0, 0, true, msg.Linearizable)
	if lin.Status != msg.StatusReadOK || lin.Balance != 11 {
		t.Fatalf("linearizable read of 1004 = %q/%d, want read/11\n%s",
			lin.Status, lin.Balance, s.out.String())
	}
	if lin.From != lead {
		t.Errorf("a linearizable read must come from the leader %s, came from %q", lead, lin.From)
	}

	// The lagging replicas answer sequential reads out of their own state, and
	// their own state is one entry behind.  The client picks a replica round
	// robin, so a handful of reads is enough to reach one of them.
	seenStale, seenFresh := 0, 0
	for i := 0; i < 6; i++ {
		r := s.Client.SubmitAt(1004, 0, 0, true, msg.Sequential)
		if r.Status != msg.StatusReadOK {
			t.Fatalf("sequential read %d = %q\n%s", i, r.Status, s.out.String())
		}
		switch {
		case lagging(r.From):
			if r.Balance != 10 {
				t.Errorf("sequential read from the lagging %s = %d, want the stale 10\n%s",
					r.From, r.Balance, s.out.String())
			}
			seenStale++
		default:
			if r.Balance != 11 {
				t.Errorf("sequential read from the leader %s = %d, want 11", r.From, r.Balance)
			}
			seenFresh++
		}
	}
	if seenStale == 0 {
		t.Fatalf("no sequential read was served by a lagging replica\n%s", s.out.String())
	}
	if seenFresh == 0 {
		t.Errorf("no sequential read was served by the leader; the round robin is not rotating")
	}

	// Once the replicas are allowed to catch up the difference disappears, and
	// nothing was lost on the way.
	s.Net.SetFilter(nil)
	s.waitBalance(t, 1004, 11, 4*time.Second, "n1", "n2", "n3")
	s.checkInvariants(t)
}

// TestAnEventualWriteIsAcknowledgedBeforeItCommits pins down what "eventual"
// buys and what it costs.  Every ACCEPTED is held back, so the entry cannot
// reach a quorum at all; the client is nonetheless answered "accepted", and at
// that moment not one balance in the cluster has changed.  When the messages
// are let through the leader's retransmission carries the entry to a quorum, it
// executes, and a later read observes the outcome the client was never told.
func TestAnEventualWriteIsAcknowledgedBeforeItCommits(t *testing.T) {
	s := start(t, 3, 3, false)
	s.warmUp(t, [2]int{1001, 1002})
	lead := s.waitLeader(t, 4*time.Second, "n1", "n2", "n3")

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == lead && m.Kind == msg.Accepted
	})
	r := s.Client.SubmitAt(1003, 1004, 1, false, msg.Eventual)
	if r.Status != msg.StatusAccepted {
		t.Fatalf("an eventual transfer = %q, want %q\n%s",
			r.Status, msg.StatusAccepted, s.out.String())
	}
	// The leader holds one vote of the two it needs, so nothing can have
	// executed anywhere: the reply really did overtake consensus.
	s.wantBalance(t, 1003, 10, "n1", "n2", "n3")
	s.wantBalance(t, 1004, 10, "n1", "n2", "n3")

	h.waitHeld(t, 1, 2*time.Second)
	s.Net.SetFilter(nil)

	s.waitBalance(t, 1003, 9, 4*time.Second, "n1", "n2", "n3")
	read := s.Client.SubmitAt(1003, 0, 0, true, msg.Linearizable)
	if read.Status != msg.StatusReadOK || read.Balance != 9 {
		t.Errorf("the read after the eventual write = %q/%d, want read/9\n%s",
			read.Status, read.Balance, s.out.String())
	}
	s.checkInvariants(t)
}

// TestTheSetReportNamesTheOutcomeOfAnEventualWrite checks the reporting half:
// the client only ever saw "accepted", so the driver has to go and ask the
// replicas what actually became of the transfer once the set has settled.
func TestTheSetReportNamesTheOutcomeOfAnEventualWrite(t *testing.T) {
	s := start(t, 3, 3, false)
	set := testcase.Set{Number: 99, Cmds: []testcase.Cmd{
		{Op: testcase.Transfer, Sender: 1001, Receiver: 1002, Amount: 1, Level: msg.Eventual},
		{Op: testcase.Transfer, Sender: 1003, Receiver: 1004, Amount: 99, Level: msg.Eventual},
	}}
	s.out.Reset()
	r := s.run(t, set)

	for i, res := range r.Results {
		if res.Status != msg.StatusAccepted {
			t.Fatalf("eventual transfer %d = %q, want %q\n%s",
				i, res.Status, msg.StatusAccepted, s.out.String())
		}
	}
	// The first transfer had the money, the second did not.
	if got := r.Final[r.Results[0].Txn.ID]; got != msg.StatusSuccess {
		t.Errorf("final outcome of (1001,1002,1) = %q, want %q", got, msg.StatusSuccess)
	}
	if got := r.Final[r.Results[1].Txn.ID]; got != msg.StatusFailed {
		t.Errorf("final outcome of (1003,1004,99) = %q, want %q", got, msg.StatusFailed)
	}
	out := s.out.String()
	for _, want := range []string{
		"(1001, 1002, 1, eventual)", "-> accepted", "-> success",
		"2 accepted (1 failed, 1 success)",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the set report does not mention %q\n%s", want, out)
		}
	}
	s.wantBalance(t, 1001, 9, "n1", "n2", "n3")
	s.wantBalance(t, 1003, 10, "n1", "n2", "n3")
	s.checkInvariants(t)
}

// TestBenchmarkRunsAtEveryConsistencyLevel runs the same mixed workload three
// times, once per level, and requires each run to report itself correctly and
// to leave the money where it was.
func TestBenchmarkRunsAtEveryConsistencyLevel(t *testing.T) {
	for _, lvl := range []string{msg.Linearizable, msg.Sequential, msg.Eventual} {
		s := start(t, 3, 3, false)
		s.Driver.Benchmark(BenchParams{
			N: 300, ReadPct: 30, CrossPct: 20, Skew: 0.5, Window: 16, Seed: 7, Level: lvl,
		})
		out := s.out.String()
		for _, want := range []string{"consistency=" + lvl, "throughput", "latency mean"} {
			if !strings.Contains(out, want) {
				t.Errorf("the %s benchmark report is missing %q\n%s", lvl, want, out)
			}
		}
		if lvl == msg.Eventual && !strings.Contains(out, "accepted before consensus") {
			t.Errorf("the eventual benchmark should report its accepted writes\n%s", out)
		}
		if lvl != msg.Eventual && strings.Contains(out, "accepted before consensus") {
			t.Errorf("only eventual writes are accepted early, %s reported some\n%s", lvl, out)
		}
		s.checkInvariants(t)
		s.Close()
	}
}

// TestOnlyAnExplicitlyLinearizableReadNeedsTheLeadershipLease is the line
// between the specification's read and the one the bonus adds.
//
// The leader is cut off from everything its followers would send it -- no
// PROMISE, no ACCEPTED, no HEARTBEAT-ACK -- so its lease lapses while it still
// believes it leads and while its own database is perfectly intact.  A read
// that names no level is answered from that database, which is what the
// specification asks for and what set 2 of testcases.csv depends on.  A read
// that asks for linearizable is not answered at all, because with no quorum the
// leader cannot know whether a newer leader has moved the record on.
func TestOnlyAnExplicitlyLinearizableReadNeedsTheLeadershipLease(t *testing.T) {
	s := start(t, 3, 3, false)
	s.warmUp(t, [2]int{1001, 1002})
	lead := s.waitLeader(t, 4*time.Second, "n1", "n2", "n3")

	var h holdback
	h.install(s, func(to string, m *msg.Message) bool {
		return to == lead && m.From != client.Endpoint
	})
	defer s.Net.SetFilter(nil)
	// One heartbeat period of silence is all the lease has.
	time.Sleep(4 * fastTimers().Heartbeat)

	plain := s.Client.Submit(1002, 0, 0, true)
	if plain.Status != msg.StatusReadOK || plain.Balance != 11 {
		t.Fatalf("a read that names no level = %q/%d, want read/11\n%s",
			plain.Status, plain.Balance, s.out.String())
	}
	if plain.From != lead {
		t.Errorf("the specification's read is served by the leader %s, came from %q",
			lead, plain.From)
	}

	lin := s.Client.SubmitAt(1002, 0, 0, true, msg.Linearizable)
	if lin.Replied {
		t.Errorf("a linearizable read from a leader with no quorum was answered %q/%d\n%s",
			lin.Status, lin.Balance, s.out.String())
	}
}

// TestTheDefaultConsistencyLevelAppliesToRowsThatNameNone checks the fallback
// the supplied test files rely on: they carry no level at all, so whatever the
// driver was configured with is what they run at.
func TestTheDefaultConsistencyLevelAppliesToRowsThatNameNone(t *testing.T) {
	newDriver := func(level string) *Driver {
		cl := client.New(client.Options{
			Config: msg.Config{Clusters: 3, PerCluster: 3, Items: 9000, Start: 10},
		})
		return New(Options{Client: cl, Out: io.Discard, Consistency: level})
	}
	d := newDriver(msg.Eventual)
	if got := d.levelOf(testcase.Cmd{Op: testcase.Transfer}); got != msg.Eventual {
		t.Errorf("a row with no level = %q, want the default %q", got, msg.Eventual)
	}
	if got := d.levelOf(testcase.Cmd{Op: testcase.Transfer, Level: msg.Sequential}); got != msg.Sequential {
		t.Errorf("a row that names a level = %q, want %q", got, msg.Sequential)
	}
	if got := newDriver("").levelOf(testcase.Cmd{Op: testcase.Transfer}); got != msg.Unspecified {
		t.Errorf("with no --default-consistency a row runs at %q, want %q",
			got, msg.Unspecified)
	}
}
