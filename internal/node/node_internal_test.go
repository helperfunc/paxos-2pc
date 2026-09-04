package node

import (
	"testing"
	"time"

	"shardbank/internal/msg"
)

func testConfig() msg.Config {
	return msg.Config{Clusters: 3, PerCluster: 3, Items: 30, Start: 10}
}

// newTestNode builds a replica with no transport.  Sends are dropped, so the
// test can drive the state machine directly.  quor is forced to 1 so that a
// proposal commits as soon as it is made.
func newTestNode(t *testing.T, id string) *Node {
	t.Helper()
	n, err := New(Options{ID: id, Dir: t.TempDir(), Timers: DefaultTimers(), Config: testConfig()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	n.quor = 1
	n.isLeader = true
	n.leader = id
	n.ballot = msg.Ballot{Round: 1, Node: n.idx}
	n.promised = n.ballot
	return n
}

func balance(t *testing.T, n *Node, id int) int64 {
	t.Helper()
	v, ok := n.db.Get(id)
	if !ok {
		t.Fatalf("%s does not hold item %d", n.id, id)
	}
	return v
}

func txn(id string, s, r int, amt int64) msg.Txn {
	return msg.Txn{ID: id, Sender: s, Receiver: r, Amount: amt, Client: "client"}
}

// --------------------------------------------------------------- new view --

func TestNewViewFillsGapsWithNoOps(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 2
	old := msg.Ballot{Round: 1, Node: 2}
	n.candidate = true
	b := msg.Ballot{Round: 2, Node: 1}
	n.promised = b
	n.promises = map[string][]msg.Entry{
		"n1": {{Seq: 1, Phase: msg.Intra, Ballot: old, Committed: true, Txn: txn("a", 1, 2, 1)}},
		"n2": {{Seq: 4, Phase: msg.Intra, Ballot: old, Txn: txn("d", 3, 4, 1)}},
	}
	n.checkPromises(b)

	if !n.isLeader || n.ballot != b {
		t.Fatalf("the candidate should have become leader under ballot %+v", b)
	}
	for _, seq := range []int{2, 3} {
		e := n.seqLog[seq]
		if e == nil || e.Phase != msg.Noop {
			t.Errorf("sequence %d should be filled with a no-op, got %+v", seq, e)
		}
	}
	if n.seqLog[1].Phase != msg.Intra || !n.seqLog[1].Committed {
		t.Errorf("a committed entry must survive the view change: %+v", n.seqLog[1])
	}
	if n.seqLog[4] == nil || n.seqLog[4].Txn.ID != "d" {
		t.Errorf("the highest accepted entry must survive: %+v", n.seqLog[4])
	}
	if n.nextSeq != 5 || n.maxSeq != 4 {
		t.Errorf("nextSeq=%d maxSeq=%d, want 5 and 4", n.nextSeq, n.maxSeq)
	}
	if len(n.views) != 1 {
		t.Fatalf("PrintView needs exactly one new-view record, got %d", len(n.views))
	}
	v := n.views[0]
	if len(v.Noops) != 2 || v.Noops[0] != 2 || v.Noops[1] != 3 {
		t.Errorf("the new-view record should list no-ops 2 and 3, got %v", v.Noops)
	}
	if v.Ballot != b || v.Leader != "n1" || v.Entries != 4 {
		t.Errorf("new-view record = %+v", v)
	}
}

func TestNewViewKeepsHighestBallotValue(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 2
	n.candidate = true
	b := msg.Ballot{Round: 3, Node: 1}
	n.promised = b
	n.promises = map[string][]msg.Entry{
		"n1": {{Seq: 1, Phase: msg.Intra, Ballot: msg.Ballot{Round: 1, Node: 1}, Txn: txn("old", 1, 2, 1)}},
		"n2": {{Seq: 1, Phase: msg.Intra, Ballot: msg.Ballot{Round: 2, Node: 3}, Txn: txn("new", 3, 4, 1)}},
	}
	n.checkPromises(b)
	if got := n.seqLog[1].Txn.ID; got != "new" {
		t.Errorf("the value accepted under the highest ballot must win, got %q", got)
	}
}

func TestNewViewDropsOrphanSecondRoundEntry(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 1
	n.candidate = true
	b := msg.Ballot{Round: 2, Node: 1}
	n.promised = b
	n.promises = map[string][]msg.Entry{
		"n1": {{Seq: 1, Phase: msg.Cmt, Second: true, Ballot: msg.Ballot{Round: 1, Node: 1}, Txn: txn("x", 1, 3001, 1)}},
	}
	n.checkPromises(b)
	if n.caLog[1] != nil {
		t.Error("a commit entry without its prepare entry must be discarded")
	}
}

// -------------------------------------------------------------- lock table --

func TestIntraSkipsWhenAnItemIsLocked(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startIntra(txn("t1", 1, 2, 1))
	if len(n.locks) != 0 {
		t.Fatalf("an executed intra-shard transfer must release its locks, got %v", n.locks)
	}
	if got := balance(t, n, 1); got != 9 {
		t.Fatalf("item 1 = %d, want 9", got)
	}

	// Hold a lock on item 2 as if a cross-shard prepare owned it.
	n.lock(2, "other")
	n.startIntra(txn("t2", 3, 2, 1))
	if got := n.done["t2"].status; got != msg.StatusAborted {
		t.Errorf("a transfer into a locked record must be skipped, got %q", got)
	}
	if got := balance(t, n, 3); got != 10 {
		t.Errorf("a skipped transfer must not touch the database, item 3 = %d", got)
	}
	if _, ok := n.seqLog[2]; ok {
		t.Error("a skipped transfer must not consume a sequence number")
	}
}

func TestIntraFailsOnInsufficientBalance(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startIntra(txn("t1", 1, 2, 11))
	if got := n.done["t1"].status; got != msg.StatusFailed {
		t.Errorf("status = %q, want failed", got)
	}
	if got := balance(t, n, 1); got != 10 {
		t.Errorf("a failed transfer must not move money, item 1 = %d", got)
	}
	if len(n.locks) != 0 {
		t.Errorf("locks must be released even when the transfer fails: %v", n.locks)
	}
}

// -------------------------------------------------------- write-ahead log --

func TestCoordinatorPrepareThenAbortUndoesTheDebit(t *testing.T) {
	n := newTestNode(t, "n1") // c1 holds items 1..10 with these settings
	tx := txn("x", 1, 21, 1)  // 21 belongs to c3, so this is cross-shard
	n.startCross(tx, 3)

	if got := balance(t, n, 1); got != 9 {
		t.Fatalf("the prepare phase must debit the sender, item 1 = %d", got)
	}
	if n.locks[1] != "x" {
		t.Fatalf("the sender must stay locked between the two rounds, locks = %v", n.locks)
	}
	if u := n.wal["x"]; len(u) != 1 || u[1] != -1 {
		t.Fatalf("the WAL must record the undo entry, got %v", n.wal["x"])
	}

	// The participant votes to abort; the coordinator must undo.
	n.onTwoPC(&msg.Message{Kind: msg.TPCAbortVote, Txn: tx})
	if got := balance(t, n, 1); got != 10 {
		t.Fatalf("the abort must undo the debit, item 1 = %d", got)
	}
	if len(n.locks) != 0 {
		t.Fatalf("the abort must release the lock, locks = %v", n.locks)
	}
	if len(n.wal) != 0 {
		t.Fatalf("the WAL entry must be dropped, got %v", n.wal)
	}
	if got := n.done["x"].status; got != msg.StatusAborted {
		t.Errorf("client status = %q, want aborted", got)
	}
}

func TestCoordinatorCommitKeepsTheDebit(t *testing.T) {
	n := newTestNode(t, "n1")
	tx := txn("x", 1, 21, 1)
	n.startCross(tx, 3)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepared, Txn: tx})
	if got := balance(t, n, 1); got != 9 {
		t.Fatalf("a committed transfer keeps the debit, item 1 = %d", got)
	}
	if len(n.locks) != 0 || len(n.wal) != 0 {
		t.Fatalf("commit must release the lock and drop the WAL entry: %v %v", n.locks, n.wal)
	}
	if got := n.done["x"].status; got != msg.StatusSuccess {
		t.Errorf("client status = %q, want success", got)
	}
	if n.caLog[1] == nil || n.caLog[1].Phase != msg.Cmt || !n.caLog[1].Second {
		t.Errorf("the commit record must reuse the prepare sequence number: %+v", n.caLog[1])
	}
}

func TestCoordinatorRefusesWhenTheSenderIsShort(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startCross(txn("x", 1, 21, 99), 3)
	if got := n.done["x"].status; got != msg.StatusFailed {
		t.Errorf("status = %q, want failed", got)
	}
	if len(n.seqLog) != 0 {
		t.Error("no consensus instance should be started for an impossible transfer")
	}
}

func TestCoordinatorTimesOutWaitingForPrepared(t *testing.T) {
	n := newTestNode(t, "n1")
	tx := txn("x", 1, 21, 1)
	n.startCross(tx, 3)
	n.coords["x"].deadline = time.Now().Add(-time.Millisecond) // force the timeout
	n.tickCoordinators(time.Now())
	if got := balance(t, n, 1); got != 10 {
		t.Fatalf("the timeout must abort and undo, item 1 = %d", got)
	}
	if n.caLog[1] == nil || n.caLog[1].Phase != msg.Abrt {
		t.Fatalf("an abort record must be replicated at the prepare sequence number: %+v", n.caLog[1])
	}
	if got := n.done["x"].status; got != msg.StatusAborted {
		t.Errorf("client status = %q, want aborted", got)
	}
}

// -------------------------------------------------------------- participant --

func TestParticipantPreparesAndCommits(t *testing.T) {
	n := newTestNode(t, "n1")
	tx := txn("x", 21, 1, 1) // sender in c3, receiver in c1: we are the participant
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepare, Txn: tx})
	if got := balance(t, n, 1); got != 11 {
		t.Fatalf("the participant must credit the receiver at prepare time, item 1 = %d", got)
	}
	if n.locks[1] != "x" {
		t.Fatalf("the receiver must stay locked, locks = %v", n.locks)
	}
	n.onTwoPC(&msg.Message{Kind: msg.TPCCommit, Txn: tx})
	if got := balance(t, n, 1); got != 11 || len(n.locks) != 0 || len(n.wal) != 0 {
		t.Fatalf("after the commit: item 1 = %d locks = %v wal = %v", got, n.locks, n.wal)
	}
}

func TestParticipantAbortUndoesTheCredit(t *testing.T) {
	n := newTestNode(t, "n1")
	tx := txn("x", 21, 1, 1)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepare, Txn: tx})
	n.onTwoPC(&msg.Message{Kind: msg.TPCAbort, Txn: tx})
	if got := balance(t, n, 1); got != 10 {
		t.Fatalf("the abort must undo the credit, item 1 = %d", got)
	}
	if len(n.locks) != 0 {
		t.Fatalf("the abort must release the lock, locks = %v", n.locks)
	}
}

func TestParticipantVotesAbortWhenTheReceiverIsLocked(t *testing.T) {
	n := newTestNode(t, "n1")
	n.lock(1, "someone-else")
	tx := txn("x", 21, 1, 1)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepare, Txn: tx})
	if got := balance(t, n, 1); got != 10 {
		t.Fatalf("a vote to abort must not touch the record, item 1 = %d", got)
	}
	e := n.seqLog[1]
	if e == nil || e.Phase != msg.Abrt || !e.AbortVote || e.Second {
		t.Fatalf("the abort vote must be a sequenced standalone record: %+v", e)
	}
	if !n.parts["x"].voteAbort {
		t.Error("the participant should remember that it voted to abort")
	}
}

func TestDecisionArrivingBeforeThePrepareExecutes(t *testing.T) {
	n := newTestNode(t, "n1")
	n.quor = 2 // nothing commits on its own now
	tx := txn("x", 21, 1, 1)
	n.onTwoPC(&msg.Message{Kind: msg.TPCPrepare, Txn: tx})
	n.onTwoPC(&msg.Message{Kind: msg.TPCCommit, Txn: tx})
	if n.parts["x"].pending != msg.TPCCommit {
		t.Fatal("an early decision must be remembered until the prepare entry executes")
	}
	// Let the prepare entry commit and execute, then run the timer.
	n.quor = 1
	n.checkAcceptQuorum(msg.Key{Seq: 1, Phase: msg.Prep})
	n.tickParticipants(time.Now())
	if n.caLog[1] == nil || n.caLog[1].Phase != msg.Cmt {
		t.Fatalf("the deferred commit record was not replicated: %+v", n.caLog[1])
	}
	if len(n.locks) != 0 {
		t.Errorf("locks should be released after the commit: %v", n.locks)
	}
}

// ------------------------------------------------------------- exactly once --

func TestDuplicateRequestReplaysTheCachedReply(t *testing.T) {
	n := newTestNode(t, "n1")
	tx := txn("t1", 1, 2, 1)
	n.onRequest(&msg.Message{Kind: msg.Request, Txn: tx})
	before := balance(t, n, 1)
	n.onRequest(&msg.Message{Kind: msg.Request, Txn: tx})
	if got := balance(t, n, 1); got != before {
		t.Fatalf("a retried request must not be executed twice: %d then %d", before, got)
	}
	if len(n.seqLog) != 1 {
		t.Fatalf("a retried request must not consume a second sequence number, log has %d entries", len(n.seqLog))
	}
}

// ------------------------------------------------------------------- flush --

func TestFlushResetsEverything(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startIntra(txn("t1", 1, 2, 1))
	n.lock(3, "leftover")
	n.views = append(n.views, msg.NewViewRecord{Node: "n1"})
	n.handleAdmin(&msg.Message{Kind: msg.AdminFlush, Config: testConfig()})
	if got := balance(t, n, 1); got != 10 {
		t.Errorf("flush must recreate the database, item 1 = %d", got)
	}
	if len(n.locks) != 0 || len(n.wal) != 0 || len(n.done) != 0 || len(n.seqLog) != 0 ||
		len(n.views) != 0 || n.lastExec != 0 || n.nextSeq != 1 || n.isLeader {
		t.Errorf("flush left state behind: locks=%v log=%d views=%d lastExec=%d leader=%v",
			n.locks, len(n.seqLog), len(n.views), n.lastExec, n.isLeader)
	}
	if n.db.Modified() != nil && len(n.db.Modified()) != 0 {
		t.Errorf("flush must clear the modified-item set, got %v", n.db.Modified())
	}
}

func TestFailedNodeIgnoresProtocolMessagesButAnswersAdmin(t *testing.T) {
	n := newTestNode(t, "n1")
	n.startIntra(txn("t1", 1, 2, 1))
	n.handleAdmin(&msg.Message{Kind: msg.AdminFail})
	n.Handle(&msg.Message{Kind: msg.Request, Txn: txn("t2", 3, 4, 1)})
	if _, ok := n.done["t2"]; ok {
		t.Error("a disconnected node must not process client requests")
	}
	before := n.promised
	n.tick()
	if n.promised != before {
		t.Error("a disconnected node must stop its timers so its ballot cannot grow")
	}
	n.Handle(&msg.Message{Kind: msg.AdminPrintBalance, Items: []int{1}})
	if got := balance(t, n, 1); got != 9 {
		t.Errorf("a disconnected node keeps its stale balance, item 1 = %d", got)
	}
}
