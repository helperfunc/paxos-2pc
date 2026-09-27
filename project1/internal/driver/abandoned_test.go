package driver_test

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"paxosbank/internal/client"
	"paxosbank/internal/driver"
	"paxosbank/internal/msg"
	"paxosbank/internal/node"
	"paxosbank/internal/testcase"
	"paxosbank/internal/transport"
)

// lateHarness is a mem cluster plus a runner with timers the test chooses. The
// abandoned-request tests need a longer election timeout than the CSV
// harness, because they hold messages back and must not have a backup start a
// fresh election in the middle of the scenario they are building.
type lateHarness struct {
	t       *testing.T
	buf     *bytes.Buffer
	cluster *driver.MemCluster
	runner  *driver.Runner
}

func newLateHarness(t *testing.T, cfg node.Config, timeout time.Duration, maxSends int) *lateHarness {
	t.Helper()
	buf := &bytes.Buffer{}
	cfg.Clients = clients
	cfg.InitialBalance = 10
	cluster := driver.NewMemCluster(cfg, nodeIDs)
	r := driver.NewRunner(driver.Options{
		Cluster:         cluster,
		Clients:         clients,
		Out:             buf,
		ClientTimeout:   timeout,
		MaxSends:        maxSends,
		SettleAfterLive: 100 * time.Millisecond,
		ConvergeTimeout: 20 * time.Second,
	})
	h := &lateHarness{t: t, buf: buf, cluster: cluster, runner: r}
	t.Cleanup(func() {
		cluster.Net().SetHook(nil)
		r.Close()
		_ = cluster.Close()
		if t.Failed() {
			t.Logf("driver output:\n%s", buf.String())
		}
	})
	return h
}

// set builds a test set out of triples.
func set(num int, live []string, txns ...msg.Txn) testcase.Set {
	s := testcase.Set{Number: num, LiveNodes: live}
	for _, t := range txns {
		s.Steps = append(s.Steps, testcase.Step{Txn: t})
	}
	return s
}

// mark records where the driver output stood, so that a later chunk can be
// searched on its own.
func (h *lateHarness) mark() int { return h.buf.Len() }

func (h *lateHarness) since(mark int) string { return h.buf.String()[mark:] }

// tail returns the last n bytes of s, for failure messages.
func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

// waitFor polls until cond is true, and fails the test if it never is.
func waitFor(t *testing.T, what string, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", limit, what)
}

// leaderWithSeq returns the id of the connected leader whose log reaches seq,
// or "".
func (h *lateHarness) leaderWithSeq(seq int, skip string) string {
	for _, id := range nodeIDs {
		if id == skip {
			continue
		}
		st, err := h.cluster.Status(id)
		if err != nil || !st.Live || !st.IsLeader || st.MaxSeq < seq {
			continue
		}
		return id
	}
	return ""
}

// findLine returns the log line of the instance holding the given client
// request at one node.
func (h *lateHarness) findLine(t *testing.T, id, cl string, ts int64) (msg.LogLine, bool) {
	t.Helper()
	lines, err := h.cluster.Log(id)
	if err != nil {
		t.Fatalf("Log(%s): %v", id, err)
	}
	for _, l := range lines {
		if !l.Req.NoOp && l.Req.Client == cl && l.Req.TS == ts {
			return l, true
		}
	}
	return msg.LogLine{}, false
}

// TestSupersededRequestIsReportedLate builds the exactly-once corner case that
// used to leave a request without any outcome at all:
//
//	client A's request ts=k reaches the leader n1 and nobody else, n1 is
//	disconnected before its ACCEPT gets out, A gives up, a new leader is
//	elected and A's next request ts=k+1 commits and executes first, and only
//	then does the reconnected n1 relay ts=k to the new leader.
//
// The instance that finally holds ts=k must execute as a no-op, A must be
// told so with a superseded reply, and the driver must report that late
// outcome naming the set the request came from.
func TestSupersededRequestIsReportedLate(t *testing.T) {
	h := newLateHarness(t, node.Config{
		Tick:            5 * time.Millisecond,
		ElectionTimeout: time.Second,
		PrepareQuiet:    200 * time.Millisecond,
		Retransmit:      40 * time.Millisecond,
		SyncEvery:       60 * time.Millisecond,
	}, 300*time.Millisecond, 12)
	net := h.cluster.Net()
	all := nodeIDs

	// Set 1 elects n1 and gives client A a reply, so A's hint is n1 and every
	// replica has A's last timestamp in its reply table.
	h.runner.RunSet(set(1, all, msg.Txn{From: "A", To: "B", Amt: 1}))
	if got := h.runner.Outcomes(); len(got) != 1 || got[0].Result != msg.ResultSuccess {
		t.Fatalf("set 1 outcomes = %+v, want one success", got)
	}
	waitFor(t, "n1 to be the leader", 5*time.Second, func() bool {
		st, err := h.cluster.Status("n1")
		return err == nil && st.IsLeader
	})

	// Set 2: cut n1 off from its peers and keep every other replica from
	// hearing the request, so that ts=k exists at the leader n1 alone.
	net.SetHook(func(to string, e msg.Envelope) bool {
		if e.From == "n1" && to != msg.ClientID {
			return false
		}
		if e.From == msg.ClientID && to != "n1" {
			return false
		}
		return true
	})
	h.runner.RunSet(set(2, all, msg.Txn{From: "A", To: "B", Amt: 2}))
	out := h.runner.Outcomes()
	if len(out) != 1 || out[0].Result != client.NoReply {
		t.Fatalf("set 2 outcomes = %+v, want one %q", out, client.NoReply)
	}
	abandonedTS := out[0].TS
	if l, ok := h.findLine(t, "n1", "A", abandonedTS); !ok || l.Status != msg.StatusAccepted {
		t.Fatalf("n1 should hold ts=%d as accepted, got %v (present=%v)", abandonedTS, l, ok)
	}
	for _, id := range []string{"n2", "n3", "n4", "n5"} {
		if _, ok := h.findLine(t, id, "A", abandonedTS); ok {
			t.Fatalf("%s should never have seen ts=%d", id, abandonedTS)
		}
	}

	// Disconnect n1 while the hook still has it muted, so that it cannot leak
	// its ACCEPT for ts=k in the gap between swapping the hook and the next
	// set starting.
	if err := h.cluster.SetLive("n1", false); err != nil {
		t.Fatalf("disconnect n1: %v", err)
	}

	// Hold back every ACCEPTED for sequence number 2, which is where the new
	// leader will propose A's next request. That keeps the new leader from
	// executing it until n1 has relayed the abandoned one, which is what puts
	// the two requests in the log in the opposite order to their timestamps.
	// A keeps re-broadcasting the request it gave up on, and if one of those
	// retries reached the new leader first, ts=k would simply be proposed
	// ahead of ts=k+1 and execute for real; drop them, so that ts=k comes
	// back only through n1's relay, after ts=k+1.
	var mu sync.Mutex
	var held []struct {
		to string
		e  msg.Envelope
	}
	net.SetHook(func(to string, e msg.Envelope) bool {
		if e.Kind == msg.KRequest && e.From == msg.ClientID && e.Req.TS == abandonedTS {
			return false
		}
		if e.Kind != msg.KAccepted || e.Seq != 2 {
			return true
		}
		mu.Lock()
		held = append(held, struct {
			to string
			e  msg.Envelope
		}{to, e})
		mu.Unlock()
		return false
	})

	// Set 3 runs without n1; the test reconnects it at the right moment.
	mark := h.mark()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.runner.RunSet(set(3, []string{"n2", "n3", "n4", "n5"}, msg.Txn{From: "A", To: "B", Amt: 3}))
	}()

	var leader string
	waitFor(t, "a new leader that has proposed A's next request", 15*time.Second, func() bool {
		leader = h.leaderWithSeq(2, "n1")
		return leader != ""
	})
	if err := h.cluster.SetLive("n1", true); err != nil {
		t.Fatalf("reconnect n1: %v", err)
	}
	waitFor(t, "the relayed request to be proposed above it", 15*time.Second, func() bool {
		st, err := h.cluster.Status(leader)
		return err == nil && st.MaxSeq >= 3
	})

	// Release the held messages: the new leader now commits and executes
	// sequence number 2 (the newer request) and then sequence number 3, which
	// holds the abandoned one and can only be a no-op.
	net.SetHook(nil)
	mu.Lock()
	for _, m := range held {
		net.Inject(m.to, m.e)
	}
	held = nil
	mu.Unlock()
	<-done

	if got := h.runner.Outcomes(); len(got) != 1 || got[0].Result != msg.ResultSuccess {
		t.Fatalf("set 3 outcomes = %+v, want one success", got)
	}
	// The reconnected n1 is not in the set's live list, so the driver did not
	// wait for it; give it its moment to catch up before comparing balances.
	waitFor(t, "every replica to execute both instances", 10*time.Second, func() bool {
		for _, id := range nodeIDs {
			st, err := h.cluster.Status(id)
			if err != nil || st.LastExec < 3 {
				return false
			}
		}
		return true
	})

	// The instance holding the abandoned request executed as a no-op.
	for _, id := range []string{"n2", "n3", "n4", "n5"} {
		l, ok := h.findLine(t, id, "A", abandonedTS)
		if !ok {
			t.Errorf("%s has no instance for the abandoned ts=%d", id, abandonedTS)
			continue
		}
		if l.Status != msg.StatusExecuted || l.Result != msg.ResultSuperseded {
			t.Errorf("%s seq %d = %s/%s, want E/%s", id, l.Seq, l.Status, l.Result,
				msg.ResultSuperseded)
		}
		if l.Seq <= 2 {
			t.Errorf("%s holds the abandoned request at seq %d, expected it above the "+
				"newer request", id, l.Seq)
		}
	}

	// The client was told, and the driver reported it as a late outcome of the
	// set the request was issued in.
	report := h.since(mark)
	if !strings.Contains(report, "late outcomes") ||
		!strings.Contains(report, msg.ResultSuperseded) ||
		!strings.Contains(report, "issued in set 2") {
		t.Errorf("set 3 report does not show the late superseded outcome:\n%s", report)
	}
	if left := h.runner.Clients().Unresolved(); len(left) != 0 {
		t.Errorf("unresolved requests left over: %v", left)
	}

	// Exactly one execution of each request: the first transfer moved 1 and
	// the third moved 3; the abandoned one moved nothing.
	want := balances("A", 6, "B", 14)
	for _, id := range nodeIDs {
		db, err := h.cluster.DB(id)
		if err != nil {
			t.Fatalf("DB(%s): %v", id, err)
		}
		total := 0
		for _, c := range clients {
			total += db[c]
			if db[c] != want[c] {
				t.Errorf("%s balances = %v, want %v", id, db, want)
				break
			}
		}
		if total != 100 {
			t.Errorf("%s total money = %d, want 100", id, total)
		}
	}
}

// TestAbandonedRequestCompletesLate is the other half of the same story: a
// request abandoned during a set with no quorum (as in sets 5 -> 6 of
// testcases.csv) does execute for real once the cluster comes back, and its
// success is reported as a late outcome of the set the reply arrived in.
func TestAbandonedRequestCompletesLate(t *testing.T) {
	h := newLateHarness(t, node.Config{
		Tick:            10 * time.Millisecond,
		ElectionTimeout: 150 * time.Millisecond,
		PrepareQuiet:    80 * time.Millisecond,
		Retransmit:      100 * time.Millisecond,
		SyncEvery:       200 * time.Millisecond,
	}, 300*time.Millisecond, 3)

	// Two live replicas cannot form a quorum, so nothing commits and the
	// client gives up.
	h.runner.RunSet(set(1, []string{"n1", "n2"}, msg.Txn{From: "A", To: "B", Amt: 2}))
	out := h.runner.Outcomes()
	if len(out) != 1 || out[0].Result != client.NoReply {
		t.Fatalf("set 1 outcomes = %+v, want one %q", out, client.NoReply)
	}
	abandonedTS := out[0].TS
	if left := h.runner.Clients().Unresolved(); len(left) != 1 || left[0].TS != abandonedTS {
		t.Fatalf("unresolved = %v, want just the abandoned ts=%d", left, abandonedTS)
	}

	mark := h.mark()
	h.runner.RunSet(set(2, nodeIDs, msg.Txn{From: "C", To: "D", Amt: 1}))

	report := h.since(mark)
	if !strings.Contains(report, "late outcomes") ||
		!strings.Contains(report, msg.ResultSuccess) ||
		!strings.Contains(report, "issued in set 1") {
		t.Errorf("set 2 report does not show the late success:\n%s", report)
	}
	if left := h.runner.Clients().Unresolved(); len(left) != 0 {
		t.Errorf("unresolved requests left over: %v", left)
	}
	want := balances("A", 8, "B", 12, "C", 9, "D", 11)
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
	h.runner.FinalReport()
	if final := h.buf.String(); !strings.Contains(final, "ended in a reported state") {
		t.Errorf("final report should say every request ended in a reported state:\n%s",
			final[len(final)-400:])
	}
}

// TestLostLateReplyIsRecovered is the case the leader's single reply cannot
// cover on its own: a request abandoned in a set with no quorum executes once
// the cluster comes back, but every reply about it is lost. The client has
// already given up, so nothing the old code did would ever tell it the
// outcome; once replies get through again, the client must learn it.
func TestLostLateReplyIsRecovered(t *testing.T) { lostLateReply(t, false) }

// TestLostLateReplyAfterClientMovedOn is the same with the client having
// issued a newer request since. A replica then holds the newer request's
// reply as the client's last one, and it must still be able to answer about
// the older request - with that request's own outcome, whichever it was.
func TestLostLateReplyAfterClientMovedOn(t *testing.T) { lostLateReply(t, true) }

func lostLateReply(t *testing.T, moveOn bool) {
	const timeout = 300 * time.Millisecond
	h := newLateHarness(t, node.Config{
		Tick:            10 * time.Millisecond,
		ElectionTimeout: 150 * time.Millisecond,
		PrepareQuiet:    80 * time.Millisecond,
		Retransmit:      100 * time.Millisecond,
		SyncEvery:       200 * time.Millisecond,
	}, timeout, 3)
	net := h.cluster.Net()

	h.runner.RunSet(set(1, []string{"n1", "n2"}, msg.Txn{From: "A", To: "B", Amt: 2}))
	out := h.runner.Outcomes()
	if len(out) != 1 || out[0].Result != client.NoReply {
		t.Fatalf("set 1 outcomes = %+v, want one %q", out, client.NoReply)
	}
	abandonedTS := out[0].TS

	// Lose every reply about the abandoned request, from every replica.
	net.SetHook(func(to string, e msg.Envelope) bool {
		return !(to == msg.ClientID && e.Kind == msg.KReply && e.Client == "A" && e.TS == abandonedTS)
	})
	txns := []msg.Txn{{From: "C", To: "D", Amt: 1}}
	if moveOn {
		txns = append(txns, msg.Txn{From: "A", To: "B", Amt: 1})
	}
	h.runner.RunSet(set(2, nodeIDs, txns...))
	if moveOn {
		for _, o := range h.runner.Outcomes() {
			if o.Client == "A" && (o.TS <= abandonedTS || o.Result != msg.ResultSuccess) {
				t.Fatalf("A's next request = %+v, want a success with a newer timestamp", o)
			}
		}
	}

	// Wait until every replica has executed the instance holding the
	// abandoned request, and a little longer, so that whatever reply the
	// leader sent when it executed it has come and been dropped.
	var decided string
	waitFor(t, "every replica to execute the abandoned request", 10*time.Second, func() bool {
		decided = ""
		for _, id := range nodeIDs {
			l, ok := h.findLine(t, id, "A", abandonedTS)
			if !ok || l.Status != msg.StatusExecuted || (decided != "" && l.Result != decided) {
				return false
			}
			decided = l.Result
		}
		return true
	})
	t.Logf("the replicas executed A's abandoned ts=%d as %q", abandonedTS, decided)
	time.Sleep(3 * timeout)
	if left := h.runner.Clients().Unresolved(); len(left) != 1 || left[0].TS != abandonedTS {
		t.Fatalf("unresolved = %v, want the abandoned ts=%d while its replies are lost", left, abandonedTS)
	}

	// The symptom: with replies getting through again, does the client ever
	// learn the outcome - and is it the one the replicas executed?
	net.SetHook(nil)
	waitFor(t, "the client to learn the outcome of the abandoned request", 10*time.Second, func() bool {
		return len(h.runner.Clients().Unresolved()) == 0
	})
	var got []string
	for _, l := range h.runner.Clients().TakeLate() {
		if l.Client == "A" && l.TS == abandonedTS {
			got = append(got, l.Result)
		}
	}
	if len(got) != 1 || got[0] != decided {
		t.Errorf("late outcome of ts=%d = %v, want exactly the replicas' result %q", abandonedTS, got, decided)
	}
}

// TestMemHookHoldsAndDelivers checks the hold-back hook the tests above rely
// on: a dropped message really does not arrive, and Inject replays it.
func TestMemHookHoldsAndDelivers(t *testing.T) {
	net := transport.NewMem()
	defer net.Close()
	got := make(chan msg.Envelope, 4)
	net.Register("n1", transport.InboxFunc(func(e msg.Envelope) { got <- e }))

	var held []msg.Envelope
	net.SetHook(func(to string, e msg.Envelope) bool {
		held = append(held, e)
		return false
	})
	net.Send("n1", msg.Envelope{Kind: msg.KCommit, From: "n2", Seq: 7})
	select {
	case e := <-got:
		t.Fatalf("the hook dropped the message, but %v arrived", e)
	case <-time.After(50 * time.Millisecond):
	}
	if len(held) != 1 {
		t.Fatalf("the hook saw %d messages, want 1", len(held))
	}
	net.SetHook(nil)
	net.Inject("n1", held[0])
	select {
	case e := <-got:
		if e.Seq != 7 {
			t.Errorf("delivered %v, want the held message", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the held message was never delivered")
	}
}
