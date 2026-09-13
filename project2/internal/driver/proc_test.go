package driver

import (
	"io"
	"net"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// bindable reports whether every one of the given addresses can be bound.
func bindable(addrs []string) bool {
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			return false
		}
		_ = ln.Close()
	}
	return true
}

// portsFree reports whether every address the deployment needs can be bound.
func portsFree(t *testing.T) bool {
	t.Helper()
	return bindable(append([]string{ClientAddr}, replicaAddrs()...))
}

// replicaAddrs returns the seven replica addresses.
func replicaAddrs() []string {
	var addrs []string
	for _, a := range DefaultAddrs() {
		addrs = append(addrs, a)
	}
	return addrs
}

// TestProcessDeployment is the smoke test for the real deployment: seven
// operating system processes talking net/rpc over TCP.
func TestProcessDeployment(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the process deployment in short mode")
	}
	if !portsFree(t) {
		t.Skip("the loopback ports 9100-9107 are in use; skipping")
	}
	exe := filepath.Join(t.TempDir(), "pbftbank")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	build := exec.Command("go", "build", "-o", exe, "pbftbank/cmd/bank")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the binary: %v\n%s", err, out)
	}

	cl, err := StartProcCluster(exe, false)
	if err != nil {
		t.Fatalf("starting the replicas: %v", err)
	}
	defer cl.Close()

	sets, err := testcase.Load("../../tests/testcases.csv")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Stagger = 20 * time.Millisecond
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)

	// Set 7 gives the clients no quorum to talk to, so it is only as long as
	// their retry budget. A shorter budget reaches the same end state and keeps
	// the smoke test to a few seconds.
	quick := cfg
	quick.ClientTimeout = 1500 * time.Millisecond
	quick.MinAttempts = 2
	dQuick := New(quick, cl, hub, io.Discard)

	// Set 1 (all seven replicas honest), set 5 (the equivocating leader, which
	// forces a view change) and set 7 (no agreement is possible, so every
	// client gives up) exercise the normal case, the view change and the
	// give-up path over real sockets.
	for _, want := range []int{1, 5, 7} {
		var set testcase.Set
		for _, s := range sets {
			if s.Number == want {
				set = s
			}
		}
		runner := d
		if want == 7 {
			runner = dQuick
		}
		res, err := runner.RunSet(set)
		if err != nil {
			t.Fatalf("set %d: %v", want, err)
		}
		exp := testcasesExpected[want]
		if res.NoReply != exp.noReply {
			t.Errorf("set %d: %d transactions went unanswered, want %d", want, res.NoReply, exp.noReply)
		}
		if len(res.Unreachable) != 0 {
			t.Errorf("set %d: replicas stopped answering: %v", want, res.Unreachable)
		}
		if !res.Conserved || !res.Consistent {
			t.Errorf("set %d: conserved=%v consistent=%v", want, res.Conserved, res.Consistent)
		}
		for _, id := range msg.NodeIDs() {
			if !equalInts(res.Balances[id], exp.balances[id]) {
				t.Errorf("set %d: %s balances = %v, want %v", want, id, res.Balances[id], exp.balances[id])
			}
		}
		if res.Installed != exp.installed {
			t.Errorf("set %d: %d views installed, want %d", want, res.Installed, exp.installed)
		}
	}
}

// TestReplicasLeaveWithTheirDriver checks that a driver which is killed rather
// than shut down does not leave seven replicas holding 9101-9107: a stale
// cluster makes every later run fail at start-up with a bind error, which is
// how a single crash turns into a permanently broken deployment.
func TestReplicasLeaveWithTheirDriver(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the process deployment in short mode")
	}
	if !portsFree(t) {
		t.Skip("the loopback ports 9100-9107 are in use; skipping")
	}
	exe := filepath.Join(t.TempDir(), "pbftbank")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	build := exec.Command("go", "build", "-o", exe, "pbftbank/cmd/bank")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the binary: %v\n%s", err, out)
	}

	cl, err := StartProcCluster(exe, false)
	if err != nil {
		t.Fatalf("starting the replicas: %v", err)
	}
	// Drop the pipes the way a dying driver does, without killing anybody, and
	// wait for the replicas to notice.
	for _, a := range cl.alive {
		_ = a.Close()
	}
	cl.alive = nil
	deadline := time.Now().Add(20 * time.Second)
	for !bindable(replicaAddrs()) {
		if time.Now().After(deadline) {
			cl.Close()
			t.Fatal("the replicas outlived their driver and are still holding 9101-9107")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cl.Close()
}
