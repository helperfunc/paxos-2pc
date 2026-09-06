package driver

import (
	"io"
	"strings"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// The end-to-end side of the optimistic fast path. internal/node pins the
// mechanism; these say which of the supplied sets take it and check that the
// Byzantine ones fall back on their own without any special handling.

// pathCounts runs one set and returns, per replica, how many instances it
// committed on a full certificate and how many through the commit phase.
func pathCounts(t *testing.T, set testcase.Set, tune func(*Config)) (map[string][2]int, SetResult) {
	t.Helper()
	cfg := testTune()
	tune(&cfg)
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][2]int{}
	for _, id := range msg.NodeIDs() {
		r, err := cl.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
		if err != nil {
			continue
		}
		out[id] = [2]int{r.Stats.FastPathCommits, r.Stats.SlowPathCommits}
	}
	return out, res
}

// TestSevenHonestReplicasTakeTheFastPath is the case the optimisation exists
// for: nobody is faulty, so every replica prepares, the collector gets all
// 3f+1 votes and announces a full certificate, and no COMMIT is ever sent.
func TestSevenHonestReplicasTakeTheFastPath(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 1) // seven live, none Byzantine
	counts, res := pathCounts(t, set, func(*Config) {})

	if res.NoReply != 0 || res.Executed != len(set.Txns) {
		t.Fatalf("%d of %d replied", res.Executed, len(set.Txns))
	}
	for _, id := range msg.NodeIDs() {
		fast, slow := counts[id][0], counts[id][1]
		if slow != 0 {
			t.Errorf("%s committed %d instance(s) through the commit phase in a set with "+
				"seven honest replicas", id, slow)
		}
		if fast == 0 {
			t.Errorf("%s committed nothing on the fast path", id)
		}
	}
	if !res.Conserved || !res.Consistent {
		t.Error("the fast path broke conservation or agreement")
	}
}

// TestNoFastPathRestoresTheOldBehaviour is the switch, end to end: the same
// set with the fast path off must commit everything through the commit phase
// and reach the same balances.
func TestNoFastPathRestoresTheOldBehaviour(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 1)
	counts, res := pathCounts(t, set, func(c *Config) { c.FastPathWait = 0 })

	for _, id := range msg.NodeIDs() {
		if fast := counts[id][0]; fast != 0 {
			t.Errorf("%s took the fast path %d time(s) with --no-fast-path", id, fast)
		}
		if slow := counts[id][1]; slow == 0 {
			t.Errorf("%s committed nothing at all", id)
		}
	}
	want := testcasesExpected[1].balances["n1"]
	for _, id := range msg.NodeIDs() {
		if got := res.Balances[id]; !equalInts(got, want) {
			t.Errorf("%s balances = %v, want %v", id, got, want)
		}
	}
}

// fastPathReachable says, for each set of the supplied file, whether *any*
// instance in it can take the fast path. The condition is exact and it is
// narrower than "no Byzantine replicas": the collector needs a prepare from
// every one of the 3f+1 replicas, so the fast path is reachable only when all
// seven are live and each of them votes in the view that orders the request.
//
//	1  yes  seven live, none faulty
//	2  no   five live: two votes can never arrive
//	3  no   six live, and the crashed n2 sends no prepare
//	4  no   six live, and the leader keeps n6 in the dark, so n6 never sees a
//	        pre-prepare to vote on
//	5  yes  seven live; view 1 is chaos under the equivocating n1, but n1 is
//	        only faulty *as leader*, so once n2 takes over all seven vote
//	6  yes  same, with the timing and in-dark attacks likewise confined to n1's
//	        own sends while it led
//	7  no   five live, and one of them signs everything wrongly
//	8  no   six live
//	9  no   seven live, but n1 and n2 are crashed and never vote
//	10 no   seven live and only n7 faulty -- but n7's in-dark attack targets n1,
//	        which is the collector, so its prepare never arrives. This is the
//	        one set where the fast path looks like it should apply and does not.
var fastPathReachable = map[int]bool{
	1: true, 2: false, 3: false, 4: false, 5: true,
	6: true, 7: false, 8: false, 9: false, 10: false,
}

// TestOnlyTheSetsThatCanTakeTheFastPathDoSo walks the whole supplied file and
// checks the rule above from both sides: no honest replica commits without a
// commit phase in a set where some vote is missing, and the sets where every
// vote does arrive really do take it. Every documented result must survive
// either way.
func TestOnlyTheSetsThatCanTakeTheFastPathDoSo(t *testing.T) {
	if testing.Short() {
		t.Skip("this walks the whole test file")
	}
	sets, err := testcase.Load("../../tests/testcases.csv")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sets {
		counts, res := pathCounts(t, s, func(*Config) {})
		total := 0
		for _, id := range msg.NodeIDs() {
			if s.IsByzantine(id) {
				continue
			}
			fast := counts[id][0]
			total += fast
			if fast != 0 && !fastPathReachable[s.Number] {
				t.Errorf("set %d: the honest %s committed %d instance(s) on the fast path, "+
					"but not all %d replicas can vote in this set", s.Number, id, fast, msg.N)
			}
		}
		if total == 0 && fastPathReachable[s.Number] {
			t.Errorf("set %d: every replica votes here, so some instance should have "+
				"committed without a commit phase", s.Number)
		}
		exp := testcasesExpected[s.Number]
		if res.NoReply != exp.noReply {
			t.Errorf("set %d: %d without a reply, want %d", s.Number, res.NoReply, exp.noReply)
		}
		if res.Installed != exp.installed {
			t.Errorf("set %d: %d views installed, want %d", s.Number, res.Installed, exp.installed)
		}
		for node, want := range exp.balances {
			if got := res.Balances[node]; !equalInts(got, want) {
				t.Errorf("set %d: %s balances = %v, want %v", s.Number, node, got, want)
			}
		}
	}
}

// TestPrintLogNamesThePath checks that the log says which path each instance
// took, which is the only place the difference is visible after the fact.
func TestPrintLogNamesThePath(t *testing.T) {
	set := loadSet(t, "../../tests/testcases.csv", 1)
	cfg := testTune()
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	if _, err := d.RunSet(set); err != nil {
		t.Fatal(err)
	}
	r, err := cl.Control("n3", msg.ControlReq{Op: msg.OpPrintLog})
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(r.Lines, "\n")
	if !strings.Contains(joined, "path=fast") {
		t.Errorf("PrintLog(n3) does not name the fast path:\n%s", joined)
	}
	if !strings.Contains(joined, "fast-path-wait=") {
		t.Errorf("PrintLog(n3) does not report the fast-path counters:\n%s", joined)
	}
}
