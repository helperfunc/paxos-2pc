package driver

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

func TestMemClusterCloseStopsPendingRecoveryAndProtocolTimers(t *testing.T) {
	cl := NewMemCluster(false)
	// Keep this regression safe even when run against the old Close method:
	// a failed assertion must not leave the deliberately armed timers alive.
	t.Cleanup(func() {
		for _, id := range msg.NodeIDs() {
			_, _ = cl.Control(id, msg.ControlReq{Op: msg.OpShutdown})
		}
		cl.Close()
	})
	for _, id := range msg.NodeIDs() {
		_, err := cl.Control(id, msg.ControlReq{Op: msg.OpFlush, Cfg: msg.SetConfig{
			Alive: true, Epoch: 4, CheckpointPeriod: 1, ReplicaTimeoutMs: 100,
			Attacks: msg.AttackSpec{Crash: id != "n6"},
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	readLog := func(id string) msg.ControlResp {
		t.Helper()
		resp, err := cl.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// A stable-checkpoint certificate starts recovery, but these crashed donors cannot
	// answer it. Observe an actual retry before testing cluster shutdown.
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		cp := &msg.Checkpoint{Epoch: 4, Seq: 1, Digest: "unavailable-checkpoint", From: id}
		cp.Sig = keys.Sign(cp)
		cl.nodes["n6"].Deliver(&msg.Envelope{Kind: msg.KindCheckpoint, From: id, Checkpoint: cp})
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		log := readLog("n6")
		if strings.Count(strings.Join(log.Lines, "\n"), "for the state of checkpoint seq=1") >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("state transfer never retried before shutdown: %v", log.Lines)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Also arm the ordinary pending-request timer. With six crashed peers,
	// this request cannot gather the certificate needed to execute.
	req := &msg.Request{Epoch: 4, Client: "A", Timestamp: 1, Type: msg.OpTransfer,
		Sender: "A", Receiver: "B", Amount: 1}
	req.Sig = keys.Sign(req)
	cl.nodes["n6"].Deliver(&msg.Envelope{Kind: msg.KindRequest, From: "A", Request: req})
	if log := readLog("n6"); !strings.Contains(strings.Join(log.Lines, "\n"), "pending (not yet executed)") {
		t.Fatalf("request did not remain pending before shutdown: %v", log.Lines)
	}

	cl.Close()
	afterClose := make(map[string]msg.ControlResp)
	for _, id := range msg.NodeIDs() {
		resp := readLog(id)
		if resp.Alive {
			t.Errorf("%s remained alive after MemCluster.Close", id)
		}
		afterClose[id] = resp
	}
	// Cross several retry deadlines. Both callbacks change the public event
	// log when they run, even after an absent transport drops their sends.
	time.Sleep(350 * time.Millisecond)
	for _, id := range msg.NodeIDs() {
		if got := readLog(id); !reflect.DeepEqual(got, afterClose[id]) {
			t.Errorf("%s continued protocol activity after close:\nbefore: %+v\nafter: %+v", id, afterClose[id], got)
		}
	}
	cl.Close() // callers may close explicitly and again from deferred cleanup
}
