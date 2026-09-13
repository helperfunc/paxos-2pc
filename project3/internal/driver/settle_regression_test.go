package driver

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"shardbank/internal/msg"
)

type settleLag struct {
	s              *system
	observe        atomic.Bool
	statusRounds   atomic.Int32
	allowSync      atomic.Bool
	openOnNextPoll bool
	beforeSeq      int
	targetSeq      int
}

// A real follower misses the complete cross-shard transaction. It therefore
// has no P, no lock, and an older executed prefix. A message latch permits
// existing heartbeat/SYNC catchup only after settle asks for another snapshot.
func newSettleLag(t *testing.T, failed, openOnNextPoll bool) *settleLag {
	t.Helper()
	s := start(t, 3, 3, true)
	s.warmUp(t, [2]int{1001, 1002}, [2]int{3001, 3002})
	s.waitBalance(t, 1002, 11, time.Second, "n1", "n2", "n3")
	before, err := s.Client.Admin("n3", &msg.Message{Kind: msg.AdminStatus})
	if err != nil {
		t.Fatal(err)
	}
	x := s.Client.NextTxn(1003, 3003, 1, false)
	l := &settleLag{s: s, openOnNextPoll: openOnNextPoll, beforeSeq: before.Seq}
	s.Net.SetFilter(func(to string, m *msg.Message) bool {
		if to == "n3" && m.Txn.ID == x.ID && (m.Kind == msg.Accept || m.Kind == msg.Commit) {
			return false
		}
		if to == "n3" && m.Kind == msg.SyncRep && !l.allowSync.Load() {
			return false
		}
		if to == "n3" && m.Kind == msg.AdminStatus && l.observe.Load() {
			if l.statusRounds.Add(1) >= 2 && l.openOnNextPoll {
				l.allowSync.Store(true)
			}
		}
		return true
	})
	t.Cleanup(func() { s.Net.SetFilter(nil) })
	if failed {
		if _, err := s.Client.Admin("n3", &msg.Message{Kind: msg.AdminFail}); err != nil {
			t.Fatal(err)
		}
	}
	if r := s.Client.Do(x); r.Status != msg.StatusSuccess {
		t.Fatalf("quorum must first finish the transfer: %+v", r)
	}
	// Other shards' 2PC completion must not accidentally make the old
	// locks-only settle implementation wait and open our latch.
	s.waitLocksReleased(t, time.Second)
	lag, err := s.Client.Admin("n3", &msg.Message{Kind: msg.AdminStatus})
	if err != nil {
		t.Fatal(err)
	}
	lead, err := s.Client.Admin("n1", &msg.Message{Kind: msg.AdminStatus})
	if err != nil {
		t.Fatal(err)
	}
	l.targetSeq = lead.Seq
	if lag.Seq != l.beforeSeq || lag.Seq >= lead.Seq || len(lag.Items) != 0 {
		t.Fatalf("schedule needs a follower with no P or locks: follower=%+v leader=%+v", lag, lead)
	}
	s.wantBalance(t, 1003, 10, "n3")
	s.wantBalance(t, 1003, 9, "n1", "n2")
	return l
}

func TestSettleRegressionWaitsForLiveFollowerWithoutPrepareOrLock(t *testing.T) {
	l := newSettleLag(t, false, true)
	l.observe.Store(true)
	note := l.s.Driver.settle(2 * time.Second)
	l.observe.Store(false)
	if note != "" {
		t.Fatalf("existing catchup should complete within the report deadline: %s", note)
	}
	if l.statusRounds.Load() < 2 {
		t.Fatal("settle returned on the first lock-free snapshot while a live follower had not executed the transfer")
	}
	l.s.wantBalance(t, 1003, 9, "n3")
	if held := l.s.Locks("n3"); len(held) != 0 {
		t.Fatalf("catchup left locks: %v", held)
	}
}

func TestSettleRegressionDoesNotWaitForFailedFollowerPrefix(t *testing.T) {
	l := newSettleLag(t, true, false)
	l.observe.Store(true)
	note := l.s.Driver.settle(2 * time.Second)
	l.observe.Store(false)
	if note != "" || l.statusRounds.Load() != 1 {
		t.Fatalf("failed follower's stale prefix should not delay the report: rounds=%d note=%q", l.statusRounds.Load(), note)
	}
	l.s.wantBalance(t, 1003, 10, "n3")
	l.s.Driver.PrintDB()
	for _, line := range strings.Split(l.s.out.String(), "\n") {
		if strings.HasPrefix(line, "  n3:") && strings.Contains(line, "1003: unchanged") {
			return
		}
	}
	t.Fatalf("report must retain the failed replica's actual stale value:\n%s", l.s.out.String())
}

func TestSettleRegressionTimeoutReportsLiveFollowerLag(t *testing.T) {
	l := newSettleLag(t, false, false)
	l.observe.Store(true)
	note := l.s.Driver.settle(25 * time.Millisecond)
	l.observe.Store(false)
	want := fmt.Sprintf("n3(seq=%d,target=%d)", l.beforeSeq, l.targetSeq)
	if !strings.Contains(note, "catching up") || !strings.Contains(note, want) {
		t.Fatalf("bounded report wait hid the live replica's lag: got %q, want %q", note, want)
	}
	l.s.wantBalance(t, 1003, 10, "n3")
	if held := l.s.Locks("n3"); len(held) != 0 {
		t.Fatalf("timeout schedule must remain about missing execution, not locks: %v", held)
	}
}
