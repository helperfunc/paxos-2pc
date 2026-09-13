package driver_test

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"paxosbank/internal/driver"
	"paxosbank/internal/testcase"
)

// freePorts asks the OS for n unused loopback ports and hands them back. There
// is a small race between closing the listeners and the node processes binding
// them; the test skips rather than fails if that happens.
func freePorts(n int) ([]int, error) {
	lns := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	defer func() {
		for _, ln := range lns {
			_ = ln.Close()
		}
	}()
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		lns = append(lns, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	return ports, nil
}

// TestProcessClusterSmoke runs the first set of demo.csv against five real
// node processes talking gob-over-TCP, which is the deployment the project is
// actually graded on. It skips when the Go toolchain or a free port is not
// available.
func TestProcessClusterSmoke(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping process smoke test in short mode")
	}
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go toolchain not on PATH; cannot build the node binary")
	}
	dir := t.TempDir()
	exe := filepath.Join(dir, "paxosbank.exe")
	build := exec.Command(goBin, "build", "-o", exe, "./cmd/bank")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build paxosbank: %v\n%s", err, out)
	}

	ports, err := freePorts(6)
	if err != nil {
		t.Skipf("cannot reserve ports: %v", err)
	}
	addrs := make(map[string]string, len(nodeIDs))
	for i, id := range nodeIDs {
		addrs[id] = fmt.Sprintf("127.0.0.1:%d", ports[i])
	}
	clientAddr := fmt.Sprintf("127.0.0.1:%d", ports[5])

	cluster, err := driver.NewProcCluster(driver.ProcOptions{
		Exe: exe, NodeAddrs: addrs, ClientAddr: clientAddr, Stderr: os.Stderr,
	})
	if err != nil {
		t.Skipf("cannot start the process cluster (ports probably taken): %v", err)
	}
	defer cluster.Close()

	sets, err := testcase.ParseFile("../../tests/demo.csv")
	if err != nil {
		t.Fatalf("parse demo.csv: %v", err)
	}
	r := driver.NewRunner(driver.Options{
		Cluster: cluster, Clients: clients, Out: os.Stdout,
		ClientTimeout: time.Second, MaxSends: 5, ConvergeTimeout: 20 * time.Second,
	})
	defer r.Close()

	if err := r.RunSet(sets[0]); err != nil { // n1, n2, n3 connected
		t.Fatal(err)
	}
	want := balances("A", 9, "B", 11, "C", 9, "D", 11)
	for _, id := range []string{"n1", "n2", "n3"} {
		db, err := cluster.DB(id)
		if err != nil {
			t.Fatalf("DB(%s): %v", id, err)
		}
		for _, c := range clients {
			if db[c] != want[c] {
				t.Fatalf("%s balances = %v, want %v", id, db, want)
			}
		}
	}
	st, err := cluster.Status("n1")
	if err != nil {
		t.Fatalf("Status(n1): %v", err)
	}
	if st.LastExec != 2 {
		t.Errorf("n1 lastExec = %d, want 2", st.LastExec)
	}
	views, err := cluster.Views("n1")
	if err != nil || len(views) == 0 {
		t.Errorf("expected n1 to have recorded the startup new-view (%d, %v)", len(views), err)
	}
	// Simulated failure must leave the actual TCP control service available,
	// both for an executed node and for a node disconnected before the case.
	beforeDB, err := cluster.DB("n1")
	if err != nil {
		t.Fatal(err)
	}
	beforeLog, err := cluster.Log("n1")
	if err != nil {
		t.Fatal(err)
	}
	if err := cluster.SetLive("n1", false); err != nil {
		t.Fatal(err)
	}
	failed, err := cluster.Status("n1")
	if err != nil || failed.Live || failed.LastExec != st.LastExec {
		t.Fatalf("failed-node status query: %+v, %v", failed, err)
	}
	afterDB, err := cluster.DB("n1")
	if err != nil || !reflect.DeepEqual(beforeDB, afterDB) {
		t.Fatalf("failed-node DB query: %v, %v", afterDB, err)
	}
	afterLog, err := cluster.Log("n1")
	if err != nil || !reflect.DeepEqual(beforeLog, afterLog) {
		t.Fatalf("failed-node log query: %v, %v", afterLog, err)
	}
	if label, err := cluster.SeqStatus("n1", 1); err != nil || label != "E" {
		t.Fatalf("failed-node sequence query: %s, %v", label, err)
	}
	if idle, err := cluster.Status("n5"); err != nil || idle.Live || idle.LastExec != 0 {
		t.Fatalf("disconnected-node status query: %+v, %v", idle, err)
	}
	if db, err := cluster.DB("n5"); err != nil || !reflect.DeepEqual(db, balances()) {
		t.Fatalf("disconnected-node DB query: %v, %v", db, err)
	}
	if label, err := cluster.SeqStatus("n5", 1); err != nil || label != "X" {
		t.Fatalf("disconnected-node sequence query: %s, %v", label, err)
	}
}
