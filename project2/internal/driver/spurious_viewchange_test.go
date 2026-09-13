package driver

import (
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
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
	return runStalledSet10With(t, nodes, sq, func(*Config) {})
}

// runStalledSet10With is the same with a hook that adjusts the configuration,
// so that a test can run one squeeze under two different client retry rules.
func runStalledSet10With(t *testing.T, nodes []string, sq stall, tune func(*Config)) SetResult {
	res, _ := runStalledSet10WithLogs(t, nodes, sq, tune)
	return res
}

func runStalledSet10WithLogs(t *testing.T, nodes []string, sq stall, tune func(*Config)) (SetResult, map[string]msg.ControlResp) {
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
	// A squeezed cluster is genuinely slower, and the clients are left on the
	// ordinary retry rule on purpose: the squeeze never silences the whole hub
	// for a stall window, because the replicas keep releasing what they held
	// and answering somebody, so no request may be abandoned however many
	// attempts it takes. Before the progress rule this test needed its retry
	// budget widened by hand to pass.
	cfg.ClientTimeout = 3 * cfg.ReplicaTimeout
	tune(&cfg)
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	logs := make(map[string]msg.ControlResp)
	for _, id := range msg.NodeIDs() {
		log, err := cl.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
		if err != nil {
			t.Fatal(err)
		}
		logs[id] = log
	}
	return res, logs
}

// checkRingCompleted additionally requires every replica to have caught up:
// every transfer answered, money conserved, and every client back on ten units.
// The slow-primary test below checks this stronger completion condition.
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

// TestSlowLeaderIsNotDeposed checks sustained slow progress end to end. Each
// collector broadcast has a fixed delay of timeout/10: the three normal-case
// broadcasts take nominally 3*timeout/10, while five closed-loop batches make
// the full workload last longer than a timeout. Scheduling overhead is not a
// guaranteed bound, so failures include the per-node logs.
//
// Repeated half-timeout stalls with a tiny free interval are unsuitable here:
// PREPARE-CERT and COMMIT-CERT can land in different stalls, legitimately
// leaving a backup without execution for longer than a whole timeout.
//
// The rule itself is pinned deterministically by
// node.TestExecutingRestartsTheViewChangeTimer; this is the end-to-end guard
// that the burst still finishes in one view.
func TestSlowLeaderIsNotDeposed(t *testing.T) {
	if testing.Short() {
		t.Skip("the delayed workload spans view-change timeouts")
	}
	cfg := testTune()
	to := cfg.ReplicaTimeout
	cfg.Delay = to / 10
	cfg.ClientTimeout = 3 * to
	set := loadSet(t, "../../tests/testcases.csv", 10)
	set.Byzantine = []string{"n1"}
	set.Attacks = msg.AttackSpec{Time: true}
	set.AttackRaw = "[time]"
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}

	if res.Elapsed < to {
		t.Fatalf("the burst finished in %s, inside one %s timer, so this test proves nothing",
			res.Elapsed.Round(time.Millisecond), to)
	}
	if res.Rounds != 0 {
		t.Errorf("%d view-change round(s) in %s with collector delay=%s, timeout=%s, stagger=%s",
			res.Rounds, res.Elapsed.Round(time.Millisecond), cfg.Delay, to, cfg.Stagger)
		for _, id := range msg.NodeIDs() {
			log, controlErr := cl.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
			if controlErr != nil {
				t.Logf("%s: %v", id, controlErr)
				continue
			}
			t.Logf("%s view=%d executed=%d view-changes=%d\n%s", id, log.View,
				log.Stats.Executed, log.Stats.ViewChangesSent, strings.Join(log.Lines, "\n"))
		}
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
	res, logs := runStalledSet10WithLogs(t, msg.NodeIDs(), stall{mute: 6 * to / 5, run: 2 * to / 5, cycles: 4}, func(*Config) {})

	if res.Rounds == 0 {
		t.Fatalf("the squeeze provoked no view change, so this test proves nothing "+
			"(elapsed %s, %d replied)", res.Elapsed.Round(time.Millisecond), res.Executed)
	}
	// A backup can time out after a client already collected f+1 replies,
	// then wait alone in view change while the other replicas finish. PBFT
	// does not make that replica accept old-view traffic or return on its own.
	// Check its actual executed prefix instead of requiring immediate catchup.
	if err := validateRingPrefixes(res, logs); err != nil {
		for _, id := range msg.NodeIDs() {
			t.Logf("%s\n%s", id, strings.Join(logs[id].Lines, "\n"))
		}
		t.Fatal(err)
	}
}

type ringLogEntry struct {
	seq       int
	digest    string
	request   string
	client    string
	timestamp int64
}

var ringLogRow = regexp.MustCompile(`^\s+seq=(\d+)\s+view=\d+\s+status=(\S+)\s+(?:path=\S+\s+)?digest=(\S+)\s+req=(.*?)\s+client=(\S+)\s+ts=(\d+)\s+prepares-collected=`)

// validateRingPrefixes is intentionally limited to this non-checkpointed
// transfer stress test. It permits lag, never a conflicting executed value,
// an unexplained balance, or a client request missing from the completed log.
func validateRingPrefixes(res SetResult, logs map[string]msg.ControlResp) error {
	if len(res.Set.Txns) == 0 || res.NoReply != 0 || res.Skipped != 0 || res.Executed != len(res.Set.Txns) || len(res.Outcomes) != len(res.Set.Txns) || !res.Conserved {
		return fmt.Errorf("ring completion failed: replied=%d outcomes=%d expected=%d no-reply=%d conserved=%v", res.Executed, len(res.Outcomes), len(res.Set.Txns), res.NoReply, res.Conserved)
	}
	type requestID struct {
		client string
		ts     int64
	}
	requests := make(map[requestID]*msg.Request)
	for _, outcome := range res.Outcomes {
		r := outcome.Req
		if !outcome.OK || outcome.Skipped || outcome.Replies < msg.WeakQuorum || outcome.Result != "SUCCESS" || r == nil || r.Type != msg.OpTransfer || r.Timestamp <= 0 {
			return fmt.Errorf("unsuccessful or invalid ring outcome")
		}
		key := requestID{r.Client, r.Timestamp}
		if requests[key] != nil {
			return fmt.Errorf("duplicate submitted request %v", key)
		}
		requests[key] = r
	}
	prefixes := make(map[string][]ringLogEntry)
	var reference []ringLogEntry
	for _, id := range msg.NodeIDs() {
		log, ok := logs[id]
		if !ok {
			return fmt.Errorf("missing log for %s", id)
		}
		seen := make(map[int]bool)
		for _, line := range log.Lines {
			if !strings.HasPrefix(line, "  seq=") {
				continue
			}
			m := ringLogRow.FindStringSubmatch(line)
			if m == nil {
				return fmt.Errorf("%s malformed log row: %s", id, line)
			}
			seq, _ := strconv.Atoi(m[1])
			ts, _ := strconv.ParseInt(m[6], 10, 64)
			if seq <= 0 || seen[seq] {
				return fmt.Errorf("%s invalid or repeated sequence %d", id, seq)
			}
			seen[seq] = true
			if m[2] == "E" {
				prefixes[id] = append(prefixes[id], ringLogEntry{seq, m[3], m[4], m[5], ts})
			}
		}
		sort.Slice(prefixes[id], func(i, j int) bool { return prefixes[id][i].seq < prefixes[id][j].seq })
		for i, entry := range prefixes[id] {
			if entry.seq != i+1 {
				return fmt.Errorf("%s executed non-prefix sequence %d at position %d", id, entry.seq, i+1)
			}
		}
		if len(prefixes[id]) > len(reference) {
			reference = prefixes[id]
		}
	}
	completed := 0
	for _, id := range msg.NodeIDs() {
		balances := append([]int(nil), fresh...)
		lastTS := make(map[string]int64)
		applied := make(map[requestID]bool)
		for i, entry := range prefixes[id] {
			if entry != reference[i] {
				return fmt.Errorf("%s conflicts with the common executed log at seq %d", id, entry.seq)
			}
			if entry.request == "<no-op>" {
				if entry.client != "-" || entry.timestamp != 0 || entry.digest != msg.Short(msg.NoOpRequest(res.Outcomes[0].Req.Epoch).Digest()) {
					return fmt.Errorf("%s invalid no-op at seq %d", id, entry.seq)
				}
				continue
			}
			key := requestID{entry.client, entry.timestamp}
			r := requests[key]
			if r == nil || r.String() != entry.request || msg.Short(r.Digest()) != entry.digest {
				return fmt.Errorf("%s seq %d does not match a submitted request", id, entry.seq)
			}
			if applied[key] || entry.timestamp < lastTS[entry.client] {
				continue
			}
			sender, receiver := -1, -1
			for j, clientID := range msg.ClientIDs() {
				if clientID == r.Sender {
					sender = j
				}
				if clientID == r.Receiver {
					receiver = j
				}
			}
			if sender < 0 || receiver < 0 || r.Amount < 0 || balances[sender] < r.Amount {
				return fmt.Errorf("%s seq %d cannot produce the successful client result", id, entry.seq)
			}
			balances[sender] -= r.Amount
			balances[receiver] += r.Amount
			lastTS[entry.client] = entry.timestamp
			applied[key] = true
		}
		if len(applied) != logs[id].Stats.Executed || !equalInts(balances, logs[id].Balances) || !equalInts(balances, res.Balances[id]) {
			return fmt.Errorf("%s state is not its executed prefix: replay=%v count=%d reported=%v count=%d", id, balances, len(applied), logs[id].Balances, logs[id].Stats.Executed)
		}
		if len(applied) == len(requests) {
			completed++
			if !equalInts(balances, fresh) {
				return fmt.Errorf("%s completed ring has balances %v", id, balances)
			}
		}
	}
	if completed < msg.WeakQuorum {
		return fmt.Errorf("only %d replicas executed every submitted request, need %d", completed, msg.WeakQuorum)
	}
	return nil
}

func TestRingPrefixesValidateExecution(t *testing.T) {
	fixture := func() (SetResult, map[string]msg.ControlResp) {
		a := &msg.Request{Epoch: 1, Client: "A", Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1, Timestamp: 1}
		b := &msg.Request{Epoch: 1, Client: "B", Type: msg.OpTransfer, Sender: "B", Receiver: "A", Amount: 1, Timestamp: 1}
		res := SetResult{Set: testcase.Set{Txns: make([]testcase.Txn, 2)}, Executed: 2, Conserved: true,
			Outcomes: []client.Outcome{{Req: a, OK: true, Result: "SUCCESS", Replies: msg.WeakQuorum}, {Req: b, OK: true, Result: "SUCCESS", Replies: msg.WeakQuorum}},
			Balances: make(map[string][]int)}
		row := func(seq int, r *msg.Request) string {
			clientID := r.Client
			if clientID == "" {
				clientID = "-"
			}
			return fmt.Sprintf("  seq=%d view=5 status=E digest=%s req=%s client=%s ts=%d prepares-collected=0", seq, msg.Short(r.Digest()), r.String(), clientID, r.Timestamp)
		}
		full := []string{row(1, a), row(2, msg.NoOpRequest(1)), row(3, a), row(4, b)}
		logs := make(map[string]msg.ControlResp)
		for i, id := range msg.NodeIDs() {
			log := msg.ControlResp{Balances: append([]int(nil), fresh...), Stats: msg.NodeStats{Executed: 2}, Lines: append([]string(nil), full...)}
			if i >= msg.WeakQuorum {
				log.Lines = log.Lines[:1]
				log.Stats.Executed = 1
				log.Balances[0]--
				log.Balances[1]++
			}
			logs[id] = log
			res.Balances[id] = append([]int(nil), log.Balances...)
		}
		return res, logs
	}
	res, logs := fixture()
	if err := validateRingPrefixes(res, logs); err != nil {
		t.Fatalf("valid prefixes with no-op and duplicate rejected: %v", err)
	}
	mutations := map[string]func(*SetResult, map[string]msg.ControlResp){
		"conflicting executed request": func(_ *SetResult, logs map[string]msg.ControlResp) {
			logs["n7"].Lines[0] = strings.Replace(logs["n7"].Lines[0], "(A, B, 1)", "(A, C, 1)", 1)
		},
		"sequence gap": func(_ *SetResult, logs map[string]msg.ControlResp) {
			logs["n7"].Lines[0] = strings.Replace(logs["n7"].Lines[0], "seq=1", "seq=2", 1)
		},
		"conflicting timestamp": func(_ *SetResult, logs map[string]msg.ControlResp) {
			logs["n7"].Lines[0] = strings.Replace(logs["n7"].Lines[0], "ts=1", "ts=2", 1)
		},
		"conflicting digest": func(_ *SetResult, logs map[string]msg.ControlResp) {
			logs["n7"].Lines[0] = strings.Replace(logs["n7"].Lines[0], "digest=", "digest=bad", 1)
		},
		"wrong local balance":  func(_ *SetResult, logs map[string]msg.ControlResp) { logs["n7"].Balances[0]++ },
		"wrong result balance": func(res *SetResult, _ map[string]msg.ControlResp) { res.Balances["n7"][0]++ },
		"wrong executed counter": func(_ *SetResult, logs map[string]msg.ControlResp) {
			log := logs["n7"]
			log.Stats.Executed++
			logs["n7"] = log
		},
		"unknown submitted request":   func(res *SetResult, _ map[string]msg.ControlResp) { res.Outcomes[0].Req.Receiver = "C" },
		"failed client outcome":       func(res *SetResult, _ map[string]msg.ControlResp) { res.Outcomes[0].OK = false },
		"insufficient client replies": func(res *SetResult, _ map[string]msg.ControlResp) { res.Outcomes[0].Replies = msg.WeakQuorum - 1 },
		"skipped client outcome":      func(res *SetResult, _ map[string]msg.ControlResp) { res.Outcomes[0].Skipped = true },
		"skipped request counter":     func(res *SetResult, _ map[string]msg.ControlResp) { res.Skipped = 1 },
		"missing client outcome":      func(res *SetResult, _ map[string]msg.ControlResp) { res.Outcomes = res.Outcomes[:1] },
		"too few completed replicas": func(res *SetResult, logs map[string]msg.ControlResp) {
			log := logs["n7"]
			logs["n3"] = log
			res.Balances["n3"] = append([]int(nil), log.Balances...)
		},
		"missing log": func(_ *SetResult, logs map[string]msg.ControlResp) { delete(logs, "n7") },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			res, logs := fixture()
			mutate(&res, logs)
			if err := validateRingPrefixes(res, logs); err == nil {
				t.Fatal("invalid execution evidence was accepted")
			}
		})
	}
}

// TestTheProgressRuleBeatsAFixedBudget is the A/B behind the retry rule, run
// deterministically rather than by loading the machine. The same squeeze is
// applied twice: once with the client budget capped at its attempt floor, which
// is exactly the old fixed rule, and once with the shipped progress rule.
//
// The regime this reproduces is the one that matters and the one a loaded
// machine will not reproduce on demand: the cluster is *slow but working*. The
// replicas keep releasing what they held and answering somebody, so the hub is
// never silent for a stall window and the progress rule keeps waiting, while a
// fixed budget expires against a cluster that is visibly making progress.
//
// The assertion is one-sided on purpose. The progress rule must answer
// everything; how badly the fixed budget does depends on how the squeeze lines
// up with the timers, so that half is reported rather than required.
func TestTheProgressRuleBeatsAFixedBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("the squeeze is measured in view-change timeouts")
	}
	to := testTune().ReplicaTimeout
	sq := stall{mute: 6 * to / 5, run: 2 * to / 5, cycles: 4}
	// The client timer is pulled down to half a replica timeout so that the
	// fixed budget -- the attempt floor times the client timer -- is shorter
	// than the squeezed cluster takes to work through the fifty transfers.
	// That inequality is the failure: the budget runs out while the replicas
	// are still executing.
	//
	// The stall window is then pinned to the *replica* timer rather than left
	// at its default of four client timers, which the line above would have
	// halved along with everything else. The squeeze is mute for 1.2 replica
	// timeouts at a stretch, so a window of eight of them cannot elapse in
	// silence however slow the build is -- and that has to be true by
	// construction, not by luck, or the test measures the wrong thing under the
	// race detector.
	timers := func(c *Config) {
		c.ClientTimeout = c.ReplicaTimeout / 2
		c.ClientStallWindow = 8 * c.ReplicaTimeout
	}

	fixed := runStalledSet10With(t, msg.NodeIDs(), sq, func(c *Config) {
		timers(c)
		// A cap equal to the floor is the old rule: the attempts run out and
		// the request is abandoned, whatever the cluster is doing.
		c.MaxAttempts = c.MinAttempts
	})
	progress := runStalledSet10With(t, msg.NodeIDs(), sq, timers)

	t.Logf("fixed budget of %d attempts: %d/%d replied over %d view-change round(s) in %s",
		testTune().MinAttempts, fixed.Executed, len(fixed.Set.Txns), fixed.Rounds,
		fixed.Elapsed.Round(time.Millisecond))
	t.Logf("progress rule: %d/%d replied over %d view-change round(s) in %s",
		progress.Executed, len(progress.Set.Txns), progress.Rounds,
		progress.Elapsed.Round(time.Millisecond))

	if progress.NoReply != 0 {
		t.Errorf("the progress rule abandoned %d request(s) against a cluster that kept "+
			"answering other clients throughout", progress.NoReply)
	}
	if progress.Executed < fixed.Executed {
		t.Errorf("the progress rule answered %d requests and the fixed budget %d; it is "+
			"strictly more patient, so it cannot answer fewer",
			progress.Executed, fixed.Executed)
	}
}
