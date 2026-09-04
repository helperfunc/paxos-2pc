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

// portsFree reports whether every address the deployment needs can be bound.
func portsFree(t *testing.T) bool {
	t.Helper()
	addrs := []string{ClientAddr}
	for _, a := range DefaultAddrs() {
		addrs = append(addrs, a)
	}
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			return false
		}
		_ = ln.Close()
	}
	return true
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
	exe := filepath.Join(t.TempDir(), "bank")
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
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MaxRetries)
	d := New(cfg, cl, hub, io.Discard)

	// Set 1 (all seven replicas honest) and set 5 (the equivocating leader,
	// which forces a view change) exercise both the normal case and the view
	// change over real sockets.
	for _, want := range []int{1, 5} {
		var set testcase.Set
		for _, s := range sets {
			if s.Number == want {
				set = s
			}
		}
		res, err := d.RunSet(set)
		if err != nil {
			t.Fatalf("set %d: %v", want, err)
		}
		if res.NoReply != 0 {
			t.Errorf("set %d: %d transactions went unanswered", want, res.NoReply)
		}
		if !res.Conserved || !res.Consistent {
			t.Errorf("set %d: conserved=%v consistent=%v", want, res.Conserved, res.Consistent)
		}
		exp := testcasesExpected[want]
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
