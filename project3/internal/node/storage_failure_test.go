package node

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"shardbank/internal/msg"
)

func storageAdmin(t *testing.T, n *Node, request *msg.Message) *msg.Message {
	t.Helper()
	recorder := &auditRecorder{}
	n.tr = recorder
	n.Handle(request)
	if len(recorder.messages) != 1 || recorder.messages[0].Kind != msg.AdminReply {
		t.Fatalf("expected one administrative reply: %+v", recorder.messages)
	}
	return recorder.messages[0]
}

func TestStorageFailureLeavesChosenTransferUnexecuted(t *testing.T) {
	n := newTestNode(t, "n1")
	x := txn("failed-intra", 1, 2, 3)
	if err := n.db.Close(); err != nil {
		t.Fatal(err)
	}
	recorder := &auditRecorder{}
	n.tr = recorder
	n.startIntra(x)
	if n.storageErr == nil || n.lastExec != 0 || n.executedTxn[x.ID] || !n.seqLog[1].Committed {
		t.Fatalf("fault advanced execution: last=%d executed=%v fault=%v", n.lastExec, n.executedTxn, n.storageErr)
	}
	if _, done := n.done[x.ID]; done {
		t.Fatal("storage failure produced a transaction result")
	}
	if n.locks[1] != x.ID || n.locks[2] != x.ID || !n.live[x.ID] {
		t.Fatal("storage failure discarded in-flight transfer state")
	}
	if balance(t, n, 1) != 10 || balance(t, n, 2) != 10 {
		t.Fatal("failed transaction published balances")
	}
	for _, m := range recorder.messages {
		if m.Kind == msg.Reply {
			t.Fatalf("failed storage sent a client result: %+v", m)
		}
	}
	before := len(recorder.messages)
	n.tick()
	n.Handle(&msg.Message{Kind: msg.Request, Epoch: n.epoch, Txn: txn("later", 3, 4, 1)})
	if len(recorder.messages) != before || n.lastExec != 0 || n.maxSeq != 1 {
		t.Fatal("faulted node kept processing protocol")
	}
	for _, kind := range []msg.Kind{msg.AdminRecover, msg.AdminFlush} {
		r := storageAdmin(t, n, &msg.Message{Kind: kind, Config: testConfig()})
		if r.OK || r.Status != "storage_error" || r.Text == "" {
			t.Fatalf("storage failure misreported: %+v", r)
		}
		if n.lastExec != 0 || n.seqLog[1] == nil || n.locks[1] != x.ID {
			t.Fatal("failed control discarded transaction state")
		}
	}
}

func TestStorageFailureDoesNotPublishPrepareVotes(t *testing.T) {
	for _, nodeID := range []string{"n1", "n4"} {
		t.Run(nodeID, func(t *testing.T) {
			n := newTestNode(t, nodeID)
			x := txn("failed-prepare", 1, 11, 3)
			item := 1
			if nodeID == "n4" {
				item = 11
			}
			if err := n.db.Close(); err != nil {
				t.Fatal(err)
			}
			recorder := &auditRecorder{}
			n.tr = recorder
			n.propose(msg.Entry{Seq: 1, Phase: msg.Prep, Txn: x})
			if n.storageErr == nil || n.lastExec != 0 || n.executedTxn[x.ID] {
				t.Fatal("failed prepare advanced execution")
			}
			if _, seen := n.prep[x.ID]; seen {
				t.Fatal("failed prepare published a vote")
			}
			if _, seen := n.wal[x.ID]; seen {
				t.Fatal("failed prepare published undo for an unapplied write")
			}
			if n.locks[item] != x.ID || balance(t, n, item) != 10 {
				t.Fatal("failed prepare lost lock or changed balance")
			}
			for _, m := range recorder.messages {
				if m.Kind == msg.TPCPrepared || m.Kind == msg.TPCAbortVote || m.Kind == msg.Reply {
					t.Fatalf("failed prepare sent an outcome: %+v", m)
				}
			}
		})
	}
}

func TestStorageFailureRetainsUndoAndDecision(t *testing.T) {
	for _, nodeID := range []string{"n1", "n4"} {
		for _, phase := range []msg.Phase{msg.Abrt, msg.Cmt} {
			t.Run(nodeID+"/"+phase.String(), func(t *testing.T) {
				n := newTestNode(t, nodeID)
				x := txn("failed-final", 1, 11, 3)
				n.propose(msg.Entry{Seq: 1, Phase: msg.Prep, Txn: x})
				before, undo := n.db.Snapshot(), n.wal[x.ID]
				if n.lastExec != 1 || len(undo) != 1 {
					t.Fatal("prepare did not execute")
				}
				if err := n.db.Close(); err != nil {
					t.Fatal(err)
				}
				recorder := &auditRecorder{}
				n.tr = recorder
				n.propose(msg.Entry{Seq: 1, Phase: phase, Second: true, Txn: x})
				if n.storageErr == nil || n.caDone[1] || n.lastExec != 1 || !n.caLog[1].Committed {
					t.Fatal("failed finalization published execution")
				}
				if !reflect.DeepEqual(n.wal[x.ID], undo) || !n.prep[x.ID] || len(n.locks) != 1 || !reflect.DeepEqual(n.db.Snapshot(), before) {
					t.Fatal("failed finalization discarded undo/locks or changed cache")
				}
				if _, done := n.done[x.ID]; done {
					t.Fatal("failed finalization published result")
				}
				for _, m := range recorder.messages {
					if m.Kind == msg.Reply || m.Kind == msg.TPCAck || m.Kind == msg.TPCCommit || m.Kind == msg.TPCAbort {
						t.Fatalf("failed finalization sent outcome: %+v", m)
					}
				}
				r := storageAdmin(t, n, &msg.Message{Kind: msg.AdminStatus})
				if r.Status != "storage_error" || r.OK || r.Seq != 1 || r.CommitUpto != 1 || len(r.Items) != 1 {
					t.Fatalf("status hid storage failure: %+v", r)
				}
			})
		}
	}
}

func TestStorageMissingPreparedItemCannotFinalize(t *testing.T) {
	for _, nodeID := range []string{"n1", "n4"} {
		t.Run(nodeID, func(t *testing.T) {
			n := newTestNode(t, nodeID)
			x := txn("missing-prepared-item", 1, 11, 3)
			n.propose(msg.Entry{Seq: 1, Phase: msg.Prep, Txn: x})
			item := 1
			if nodeID == "n4" {
				item = 11
			}
			if err := n.db.Delete([]int{item}); err != nil {
				t.Fatal(err)
			}
			n.propose(msg.Entry{Seq: 1, Phase: msg.Cmt, Second: true, Txn: x})
			if n.storageErr == nil || n.caDone[1] || len(n.wal[x.ID]) != 1 || n.locks[item] != x.ID {
				t.Fatal("missing prepared record was finalized")
			}
			if _, done := n.done[x.ID]; done {
				t.Fatal("missing prepared record produced success")
			}
		})
	}
}

func TestStorageAdminErrorsAndSuccessfulExplicitFlush(t *testing.T) {
	for _, kind := range []msg.Kind{msg.AdminPrintBalance, msg.AdminPrintDB, msg.AdminExport, msg.AdminImport, msg.AdminDelete} {
		t.Run(kind.String(), func(t *testing.T) {
			n := newTestNode(t, "n1")
			if err := n.db.Close(); err != nil {
				t.Fatal(err)
			}
			r := storageAdmin(t, n, &msg.Message{Kind: kind, Items: []int{1}, Values: []int64{99}})
			if r.OK || r.Text == "" || r.Status != "storage_error" || n.storageErr == nil {
				t.Fatalf("admin operation hid database error: %+v", r)
			}
			if balance(t, n, 1) != 10 {
				t.Fatal("failed admin write changed cache")
			}
		})
	}
	n := newTestNode(t, "n1")
	x := txn("old-set", 1, 11, 3)
	n.startCross(x, 2)
	n.storageFault(errors.New("injected transient storage fault"))
	for _, kind := range []msg.Kind{msg.AdminRecover, msg.AdminImport, msg.AdminDelete, msg.AdminSetMapping} {
		r := storageAdmin(t, n, &msg.Message{Kind: kind, Items: []int{1}, Values: []int64{99}})
		if r.OK || n.storageErr == nil || !n.prep[x.ID] {
			t.Fatalf("operation cleared a latched fault: %+v", r)
		}
	}
	cfg := testConfig()
	cfg.Epoch = 42
	r := storageAdmin(t, n, &msg.Message{Kind: msg.AdminFlush, Config: cfg})
	if !r.OK || n.storageErr != nil || n.epoch != 42 || n.lastExec != 0 || len(n.wal) != 0 || len(n.locks) != 0 {
		t.Fatalf("successful explicit reset did not clear fault and state: %+v", r)
	}
	n.lastLeader = time.Now().Add(-n.tm.Election)
	n.startElection()
	if n.storageErr != nil || n.candidate == false {
		t.Fatal("successful flush did not restore protocol participation")
	}
}
