package driver

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/node"
	"shardbank/internal/testcase"
	"shardbank/internal/transport"
)

// TestOverRealSockets runs a whole deployment over loopback TCP with the gob
// transport, which the in-process tests do not exercise.  It is skipped when
// the ports are already in use.
func TestOverRealSockets(t *testing.T) {
	const (
		clusters   = 3
		perCluster = 3
		base       = 9401 // outside the range the driver uses for real runs
	)
	total := clusters * perCluster
	addrs := map[string]string{client.Endpoint: fmt.Sprintf("127.0.0.1:%d", base+total)}
	for i := 1; i <= total; i++ {
		addrs[msg.NodeID(i)] = fmt.Sprintf("127.0.0.1:%d", base+i-1)
	}
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			t.Skipf("port %s is not available: %v", a, err)
		}
		_ = ln.Close()
	}

	cfg := msg.Config{Clusters: clusters, PerCluster: perCluster, Items: 9000, Start: 10}
	var closers []func()
	defer func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}()
	for i := 1; i <= total; i++ {
		id := msg.NodeID(i)
		n, err := node.New(node.Options{ID: id, Dir: t.TempDir(), Timers: fastTimers(), Config: cfg})
		if err != nil {
			t.Fatal(err)
		}
		tr, err := transport.NewTCP(id, addrs[id], addrs, n.Handle)
		if err != nil {
			t.Skipf("cannot listen for %s: %v", id, err)
		}
		n.SetTransport(tr)
		n.Start()
		closers = append(closers, func() { _ = tr.Close(); _ = n.Close() })
	}
	cl := client.New(client.Options{Config: cfg, Retries: 4, Timeout: 700 * time.Millisecond})
	ctr, err := transport.NewTCP(client.Endpoint, addrs[client.Endpoint], addrs, cl.Handle)
	if err != nil {
		t.Skipf("cannot listen for the client: %v", err)
	}
	cl.SetTransport(ctr)
	closers = append(closers, func() { _ = ctr.Close() })

	out := &strings.Builder{}
	d := New(Options{Client: cl, Out: out, Window: 8})
	if err := d.WaitReady(10 * time.Second); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}

	sets, err := testcase.Load("../../tests/testcases.csv")
	if err != nil {
		t.Fatal(err)
	}
	var set1, set5 testcase.Set
	for _, s := range sets {
		switch s.Number {
		case 1:
			set1 = s
		case 5:
			set5 = s
		}
	}
	if _, err := d.RunSet(set1); err != nil {
		t.Fatalf("set 1 over TCP: %v\n%s", err, out.String())
	}
	for _, want := range []struct {
		node string
		item int
		bal  int64
	}{
		{"n1", 1001, 9}, {"n3", 1002, 11}, {"n6", 3002, 11}, {"n9", 6001, 9},
	} {
		m, err := cl.Admin(want.node, &msg.Message{Kind: msg.AdminPrintBalance, Items: []int{want.item}})
		if err != nil {
			t.Fatalf("admin to %s: %v", want.node, err)
		}
		if m.Balance != want.bal {
			t.Errorf("%s: item %d = %d, want %d\n%s", want.node, want.item, m.Balance, want.bal, out.String())
		}
	}
	if !d.Verify() {
		t.Errorf("invariants violated after set 1 over TCP\n%s", out.String())
	}

	// A cross-shard set with only two of three replicas connected.
	if _, err := d.RunSet(set5); err != nil {
		t.Fatalf("set 5 over TCP: %v\n%s", err, out.String())
	}
	if !d.Verify() {
		t.Errorf("invariants violated after set 5 over TCP\n%s", out.String())
	}
}
