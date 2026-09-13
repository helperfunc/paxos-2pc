// Command shardbank is the single binary of the project.  It has two
// subcommands:
//
//	shardbank node ...   run one replica
//	shardbank run  ...   run the driver: spawn the replicas, execute a test file
//
// See README.md for the full option list.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/driver"
	"shardbank/internal/msg"
	"shardbank/internal/node"
	"shardbank/internal/testcase"
	"shardbank/internal/transport"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "node":
		err = runNode(os.Args[2:])
	case "run":
		err = runDriver(os.Args[2:])
	case "help", "-h", "--help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "shardbank:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  shardbank node --id nI --listen HOST:PORT --peers n1=addr,... --client addr [options]
  shardbank run  --tests FILE [--clusters K] [--per-cluster M] [--auto] [--summary]
                 [--sets 1,2] [--window N] [--serial] [--retry-locked N]
                 [--decision-retry D] [--default-consistency LEVEL] [--verbose]
`)
}

func runNode(args []string) error {
	fs := flag.NewFlagSet("node", flag.ContinueOnError)
	id := fs.String("id", "", "node id, e.g. n4")
	clusters := fs.Int("clusters", 3, "number of clusters")
	perCluster := fs.Int("per-cluster", 3, "nodes per cluster")
	items := fs.Int("items", 9000, "number of data items")
	listen := fs.String("listen", "", "address to listen on")
	peers := fs.String("peers", "", "comma separated id=addr list of every node")
	clientAddr := fs.String("client", "127.0.0.1:9200", "client address")
	dir := fs.String("data", "data", "directory for the bbolt databases")
	decision := fs.Duration("decision-retry", node.DefaultTimers().Decision,
		"how often an in-doubt participant asks the coordinator cluster for the decision")
	verbose := fs.Bool("verbose", false, "log protocol events")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *id == "" || *listen == "" {
		return fmt.Errorf("node: --id and --listen are required")
	}
	addrs := map[string]string{client.Endpoint: *clientAddr}
	for _, p := range strings.Split(*peers, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 {
			return fmt.Errorf("node: bad --peers entry %q", p)
		}
		addrs[kv[0]] = kv[1]
	}
	cfg := msg.Config{Clusters: *clusters, PerCluster: *perCluster, Items: *items, Start: 10}
	timers := node.DefaultTimers()
	if *decision > 0 {
		timers.Decision = *decision
	}
	n, err := node.New(node.Options{
		ID: *id, Dir: *dir, Verbose: *verbose, Timers: timers, Config: cfg,
	})
	if err != nil {
		return err
	}
	tr, err := transport.NewTCP(*id, *listen, addrs, n.Handle)
	if err != nil {
		return err
	}
	n.SetTransport(tr)
	n.Start()
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt)
	<-ch
	_ = tr.Close()
	return n.Close()
}

func runDriver(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	tests := fs.String("tests", "tests/testcases.csv", "test case CSV file")
	clusters := fs.Int("clusters", 3, "number of clusters")
	perCluster := fs.Int("per-cluster", 3, "nodes per cluster")
	items := fs.Int("items", 9000, "number of data items")
	auto := fs.Bool("auto", false, "run every selected set without prompting")
	summary := fs.Bool("summary", false,
		"with --auto, report each set as its results, PrintDB and the invariant line only")
	setList := fs.String("sets", "", "comma separated list of set numbers to run")
	window := fs.Int("window", 16, "maximum transactions in flight at the client")
	serial := fs.Bool("serial", false, "closed-loop client: one transaction at a time")
	retryLocked := fs.Int("retry-locked", 0,
		"re-submissions of a transfer that was skipped or aborted on a lock (0 disables)")
	verbose := fs.Bool("verbose", false, "log protocol events on the nodes")
	dataDir := fs.String("data", "data", "directory for the bbolt databases")
	decision := fs.Duration("decision-retry", node.DefaultTimers().Decision,
		"how often an in-doubt participant asks the coordinator cluster for the decision")
	consistency := fs.String("default-consistency", msg.Unspecified,
		"level for rows that name none; the default is the specification's own "+
			"read, and linearizable, sequential and eventual are the opt-in levels")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *consistency != msg.Unspecified && !msg.IsLevel(*consistency) {
		return fmt.Errorf("run: unknown consistency level %q", *consistency)
	}
	sets, err := testcase.Load(*tests)
	if err != nil {
		return err
	}
	if *setList != "" {
		want := map[int]bool{}
		for _, s := range strings.Split(*setList, ",") {
			v, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil {
				return fmt.Errorf("run: bad --sets entry %q", s)
			}
			want[v] = true
		}
		var keep []testcase.Set
		for _, s := range sets {
			if want[s.Number] {
				keep = append(keep, s)
			}
		}
		if len(keep) == 0 {
			return fmt.Errorf("run: none of the requested sets exist in %s", *tests)
		}
		sets = keep
	}

	exe, err := os.Executable()
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(*dataDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return err
	}
	fleet, err := driver.Spawn(driver.SpawnOptions{
		Exe: exe, DataDir: abs, Clusters: *clusters, PerCluster: *perCluster,
		Items: *items, Verbose: *verbose, Decision: *decision,
	})
	if err != nil {
		return err
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	go func() {
		<-stop
		fleet.Kill()
		os.Exit(1)
	}()

	cfg := msg.Config{Clusters: *clusters, PerCluster: *perCluster, Items: *items, Start: 10}
	cl := client.New(client.Options{Config: cfg, RetryLocked: *retryLocked})
	tr, err := transport.NewTCP(client.Endpoint,
		fmt.Sprintf("%s:%d", driver.Host, driver.ClientPort),
		driver.Addrs(*clusters**perCluster), cl.Handle)
	if err != nil {
		return err
	}
	cl.SetTransport(tr)
	// Shut the node processes down before the transport, otherwise the
	// listener's reader goroutines would still be blocked on live peers.
	defer func() {
		fleet.Kill()
		_ = tr.Close()
	}()

	d := driver.New(driver.Options{Client: cl, Out: os.Stdout, Window: *window,
		Serial: *serial, Verbose: *verbose, Consistency: *consistency,
		Summary: *summary})
	if err := d.WaitReady(15 * time.Second); err != nil {
		return err
	}
	fmt.Printf("shardbank: %d clusters x %d nodes, %d data items, window %d\n",
		*clusters, *perCluster, *items, maxInt(1, boolInt(*serial, 1, *window)))
	return d.Interactive(sets, *auto, os.Stdin)
}

func boolInt(b bool, t, f int) int {
	if b {
		return t
	}
	return f
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
