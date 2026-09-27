package driver

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"paxosbank/internal/msg"
	"paxosbank/internal/testcase"
	"paxosbank/internal/transport"
)

// lossyInbox stands between the client endpoint of a process cluster and the
// client set, and drops the replies drop matches. The replicas are real child
// processes that really send those replies over TCP; they are lost on arrival
// at the client process, which to the replicas is indistinguishable from a
// lost message or a leader cut off right after executing.
type lossyInbox struct {
	inner transport.Inbox

	mu      sync.Mutex
	drop    func(msg.Envelope) bool
	dropped int
	passed  []msg.Envelope // replies that got through
}

func (l *lossyInbox) Deliver(e msg.Envelope) {
	l.mu.Lock()
	if l.drop != nil && l.drop(e) {
		l.dropped++
		l.mu.Unlock()
		return
	}
	if e.Kind == msg.KReply {
		l.passed = append(l.passed, e)
	}
	l.mu.Unlock()
	l.inner.Deliver(e)
}

func (l *lossyInbox) setDrop(f func(msg.Envelope) bool) {
	l.mu.Lock()
	l.drop = f
	l.mu.Unlock()
}

// TestProcessClusterRecoversLostLateReply is TestLostLateReplyAfterClientMovedOn
// on five real node processes talking gob-over-TCP, the deployment the project
// is graded on: A gives up on a request in a set with no quorum, the request
// executes in the next set, A issues and completes a newer one, and every
// reply about the abandoned request is lost. Once replies get through again,
// A must learn the abandoned request's outcome from a replica's reply table.
func TestProcessClusterRecoversLostLateReply(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping process test in short mode")
	}
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain not on PATH; cannot build the node binary")
	}
	exe := filepath.Join(t.TempDir(), "paxosbank.exe")
	build := exec.Command(goBin, "build", "-o", exe, "./cmd/bank")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build paxosbank: %v\n%s", err, out)
	}

	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	var lns []net.Listener
	addrs := make(map[string]string, len(ids))
	var clientAddr string
	for i := 0; i <= len(ids); i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Skipf("cannot reserve ports: %v", err)
		}
		lns = append(lns, ln)
		a := fmt.Sprintf("127.0.0.1:%d", ln.Addr().(*net.TCPAddr).Port)
		if i < len(ids) {
			addrs[ids[i]] = a
		} else {
			clientAddr = a
		}
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	cluster, err := NewProcCluster(ProcOptions{
		Exe: exe, NodeAddrs: addrs, ClientAddr: clientAddr, Stderr: os.Stderr,
	})
	if err != nil {
		t.Skipf("cannot start the process cluster (ports probably taken): %v", err)
	}
	defer cluster.Close()

	var out bytes.Buffer
	r := NewRunner(Options{
		Cluster: cluster, Clients: []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"},
		Out: &out, ClientTimeout: time.Second, MaxSends: 2, ConvergeTimeout: 20 * time.Second,
	})
	defer r.Close()
	defer func() {
		if t.Failed() {
			t.Logf("driver output:\n%s", out.String())
		}
	}()
	lossy := &lossyInbox{inner: r.Clients()}
	cluster.setInbox(lossy)

	step := func(from, to string, amt int) testcase.Step {
		return testcase.Step{Txn: msg.Txn{From: from, To: to, Amt: amt}}
	}
	if err := r.RunSet(testcase.Set{Number: 1, LiveNodes: []string{"n1", "n2"},
		Steps: []testcase.Step{step("A", "B", 2)}}); err != nil {
		t.Fatal(err)
	}
	if o := r.Outcomes(); len(o) != 1 || o[0].Result != "no reply" {
		t.Fatalf("set 1 outcomes = %+v, want one no reply", o)
	}
	abandonedTS := r.Outcomes()[0].TS

	lossy.setDrop(func(e msg.Envelope) bool {
		return e.Kind == msg.KReply && e.Client == "A" && e.TS == abandonedTS
	})
	if err := r.RunSet(testcase.Set{Number: 2, LiveNodes: ids,
		Steps: []testcase.Step{step("C", "D", 1), step("A", "B", 1)}}); err != nil {
		t.Fatal(err)
	}
	for _, o := range r.Outcomes() {
		if o.Client == "A" && (o.TS <= abandonedTS || o.Result != msg.ResultSuccess) {
			t.Fatalf("A's next request = %+v, want a success with a newer timestamp", o)
		}
	}

	// Every replica process has executed the abandoned request.
	var decided string
	deadline := time.Now().Add(20 * time.Second)
	for {
		decided = ""
		all := true
		for _, id := range ids {
			lines, err := cluster.Log(id)
			if err != nil {
				t.Fatalf("Log(%s): %v", id, err)
			}
			found := false
			for _, l := range lines {
				if !l.Req.NoOp && l.Req.Client == "A" && l.Req.TS == abandonedTS && l.Status == msg.StatusExecuted {
					if decided != "" && l.Result != decided {
						t.Fatalf("%s executed ts=%d as %s, another replica as %s", id, abandonedTS, l.Result, decided)
					}
					decided, found = l.Result, true
				}
			}
			all = all && found
		}
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for every replica to execute the abandoned request")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(3 * time.Second) // any reply already on its way arrives and is dropped
	lossy.mu.Lock()
	dropped := lossy.dropped
	lossy.mu.Unlock()
	t.Logf("every replica executed A's abandoned ts=%d as %q; %d replies about it were lost", abandonedTS, decided, dropped)
	if dropped == 0 {
		t.Fatal("no reply about the abandoned request was ever sent, so none was lost; the test proves nothing")
	}
	if left := r.Clients().Unresolved(); len(left) != 1 || left[0].TS != abandonedTS {
		t.Fatalf("unresolved = %v, want the abandoned ts=%d while its replies are lost", left, abandonedTS)
	}

	// Replies get through again. Does A learn the outcome, and is it right?
	lossy.mu.Lock()
	lossy.drop, lossy.passed = nil, nil
	lossy.mu.Unlock()
	deadline = time.Now().Add(15 * time.Second)
	for len(r.Clients().Unresolved()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out: A never learned the outcome of the abandoned request")
		}
		time.Sleep(20 * time.Millisecond)
	}
	var got []string
	for _, l := range r.Clients().TakeLate() {
		if l.Client == "A" && l.TS == abandonedTS {
			got = append(got, l.Result)
		}
	}
	if len(got) != 1 || got[0] != decided {
		t.Fatalf("A's late outcome for ts=%d = %v, want the replicas' %q", abandonedTS, got, decided)
	}
	lossy.mu.Lock()
	var from []string
	for _, e := range lossy.passed {
		if e.Client == "A" && e.TS == abandonedTS {
			from = append(from, e.From)
		}
	}
	lossy.mu.Unlock()
	t.Logf("A learned %q from the reply tables of %v", got[0], from)
}
