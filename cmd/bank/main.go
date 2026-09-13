// Command bank is the whole project in one binary. It is built as
// paxosbank.exe, a name unique to this project, so that it is never confused
// with the binaries of the sibling course projects.
//
//	paxosbank node --id n1 --listen 127.0.0.1:9001 \
//	          --peers n1=127.0.0.1:9001,...,n5=127.0.0.1:9005 \
//	          --client 127.0.0.1:9000 [--verbose]
//
//	paxosbank run  --tests tests/testcases.csv [--auto] [--summary] [--sets 1,2,3]
//	          [--verbose]
//
//	paxosbank bench [--ops 1000] [--accounts 100] [--hot 10] [--skew 0.9]
//	                [--concurrency 10]
//
// "node" runs one replica; "run" is the driver, which spawns five replicas,
// hosts the ten clients and executes the CSV test sets; "bench" spawns the
// same five replicas and drives the SmallBank benchmark through them.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"paxosbank/internal/driver"
	"paxosbank/internal/msg"
	"paxosbank/internal/node"
	"paxosbank/internal/testcase"
	"paxosbank/internal/transport"
)

// Clients are the ten banking clients, each starting with ten units.
var Clients = []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}

// NodeIDs are the 2f+1 = 5 replicas.
var NodeIDs = []string{"n1", "n2", "n3", "n4", "n5"}

const (
	defaultHost       = "127.0.0.1"
	defaultBasePort   = 9001 // n1..n5 use 9001..9005
	defaultClientPort = 9000
)

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  paxosbank node --id n1 --listen 127.0.0.1:9001 --peers n1=...,n5=... --client 127.0.0.1:9000 [--verbose]
  paxosbank run  --tests tests/testcases.csv [--auto] [--summary] [--sets 1,2,3]
                 [--verbose] [--checkpoint-period N]
  paxosbank bench [--ops 1000] [--accounts 100] [--hot 10] [--skew 0.9]
                 [--concurrency 10] [--initial 1000] [--seed 1]
`)
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "node":
		runNode(os.Args[2:])
	case "run":
		runDriver(os.Args[2:])
	case "bench":
		runBench(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
}

// parsePeers turns "n1=127.0.0.1:9001,n2=..." into a map.
func parsePeers(s string) (map[string]string, error) {
	out := make(map[string]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad peer spec %q, want id=host:port", part)
		}
		out[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no peers given")
	}
	return out, nil
}

func defaultAddrs() map[string]string {
	m := make(map[string]string, len(NodeIDs))
	for i, id := range NodeIDs {
		m[id] = fmt.Sprintf("%s:%d", defaultHost, defaultBasePort+i)
	}
	return m
}

// ----------------------------------------------------------------- node mode

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.String("id", "", "this replica's id, e.g. n1")
	listen := fs.String("listen", "", "address to listen on, e.g. 127.0.0.1:9001")
	peers := fs.String("peers", "", "comma separated id=host:port for every replica")
	clientAddr := fs.String("client", fmt.Sprintf("%s:%d", defaultHost, defaultClientPort),
		"address of the client process")
	verbose := fs.Bool("verbose", false, "log every protocol message")
	period := fs.Int("checkpoint-period", 0,
		"committed requests between checkpoints; 0 or less disables checkpointing")
	_ = fs.Parse(args)

	if *id == "" || msg.NodeIndex(*id) == 0 {
		log.Fatalf("--id must be one of n1..n5")
	}
	addrs, err := parsePeers(*peers)
	if err != nil {
		log.Fatalf("--peers: %v", err)
	}
	if *listen == "" {
		*listen = addrs[*id]
	}
	if *listen == "" {
		log.Fatalf("--listen is required")
	}

	ids := make([]string, 0, len(addrs))
	for k := range addrs {
		ids = append(ids, k)
	}
	sort.Strings(ids)

	n := node.New(node.Config{
		ID: *id, Peers: ids, Clients: Clients, Verbose: *verbose, InitialBalance: 10,
		CheckpointPeriod: *period,
	})
	sendAddrs := make(map[string]string, len(addrs)+1)
	for k, v := range addrs {
		sendAddrs[k] = v
	}
	sendAddrs[msg.ClientID] = *clientAddr
	tr := transport.NewRPC(*id, sendAddrs)
	n.SetTransport(tr)

	quit := make(chan struct{})
	closeOnce := func() {
		select {
		case <-quit:
		default:
			close(quit)
		}
	}
	ln, err := transport.Serve(*listen, map[string]any{
		"Net":  transport.NewDeliverService(transport.InboxFunc(n.Deliver)),
		"Ctrl": node.NewCtrl(n, closeOnce),
	})
	if err != nil {
		log.Fatalf("listen on %s: %v", *listen, err)
	}
	n.Start()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case <-sig:
	case <-quit:
	}
	n.Stop()
	_ = tr.Close()
	_ = ln.Close()
}

// startCluster spawns the five replica processes and returns the cluster plus
// the client endpoint they reply to.
func startCluster(basePort, clientPort, period int, verbose bool) (*driver.ProcCluster, error) {
	addrs := make(map[string]string, len(NodeIDs))
	for i, id := range NodeIDs {
		addrs[id] = fmt.Sprintf("%s:%d", defaultHost, basePort+i)
	}
	clientAddr := fmt.Sprintf("%s:%d", defaultHost, clientPort)
	c, err := driver.NewProcCluster(driver.ProcOptions{
		NodeAddrs:        addrs,
		ClientAddr:       clientAddr,
		Verbose:          verbose,
		CheckpointPeriod: period,
	})
	if err != nil {
		return nil, err
	}
	fmt.Printf("started %d replicas on %s:%d-%d, clients on %s\n",
		len(NodeIDs), defaultHost, basePort, basePort+len(NodeIDs)-1, clientAddr)
	return c, nil
}

// ---------------------------------------------------------------- bench mode

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	accounts := fs.Int("accounts", 100, "SmallBank accounts")
	hot := fs.Int("hot", 10, "how many accounts make up the hot set")
	skew := fs.Float64("skew", 0.9, "fraction of operations addressing the hot set")
	ops := fs.Int("ops", 1000, "operations to measure")
	conc := fs.Int("concurrency", 10, "client threads submitting in parallel (at most 10)")
	initial := fs.Int("initial", 1000, "checking and savings each account is funded with")
	seed := fs.Int64("seed", 1, "workload seed")
	basePort := fs.Int("base-port", defaultBasePort, "TCP port of n1; n2..n5 follow")
	clientPort := fs.Int("client-port", defaultClientPort, "TCP port the clients listen on")
	timeout := fs.Duration("client-timeout", time.Second, "client timer duration")
	maxSends := fs.Int("client-sends", 5, "transmissions before a client gives up")
	period := fs.Int("checkpoint-period", 0,
		"committed requests between checkpoints; 0 or less disables checkpointing")
	verbose := fs.Bool("verbose", false, "log every protocol message on the replicas")
	showDB := fs.Bool("printdb", false, "print the whole datastore afterwards")
	_ = fs.Parse(args)

	cluster, err := startCluster(*basePort, *clientPort, *period, *verbose)
	if err != nil {
		log.Fatalf("start cluster: %v", err)
	}
	r := driver.NewRunner(driver.Options{
		Cluster: cluster, Clients: Clients, Out: os.Stdout,
		ClientTimeout: *timeout, MaxSends: *maxSends, CheckpointPeriod: *period,
	})

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		select {
		case <-sig:
			fmt.Println("\ninterrupted; shutting the replicas down")
			r.Close()
			_ = cluster.Close()
			os.Exit(130)
		case <-done:
		}
	}()

	res, err := r.Bench(driver.BenchOptions{
		Accounts: *accounts, Hot: *hot, Skew: *skew, Ops: *ops,
		Concurrency: *conc, Initial: *initial, Seed: *seed,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "bench: %v\n", err)
	} else {
		r.PrintBench(res)
		if *showDB {
			r.PrintDB(true)
		}
	}
	close(done)
	r.Close()
	_ = cluster.Close()
	if err != nil {
		os.Exit(1)
	}
}

// --------------------------------------------------------------- driver mode

func runDriver(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	tests := fs.String("tests", "tests/testcases.csv", "CSV test input file")
	auto := fs.Bool("auto", false, "run every selected set without prompting")
	summary := fs.Bool("summary", false,
		"with --auto, report only the transactions and the datastore of each set")
	only := fs.String("sets", "", "comma separated set numbers to run (default: all)")
	verbose := fs.Bool("verbose", false, "log every protocol message on the replicas")
	basePort := fs.Int("base-port", defaultBasePort, "TCP port of n1; n2..n5 follow")
	clientPort := fs.Int("client-port", defaultClientPort, "TCP port the clients listen on")
	timeout := fs.Duration("client-timeout", time.Second, "client timer duration")
	maxSends := fs.Int("client-sends", 5, "transmissions before a client gives up")
	period := fs.Int("checkpoint-period", 0,
		"committed requests between checkpoints; 0 or less disables checkpointing")
	_ = fs.Parse(args)

	sets, err := testcase.ParseFile(*tests)
	if err != nil {
		log.Fatalf("parse %s: %v", *tests, err)
	}
	fmt.Printf("loaded %d sets from %s\n", len(sets), *tests)

	onlyMap := map[int]bool{}
	for _, p := range strings.Split(*only, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil {
			log.Fatalf("--sets: %q is not a number", p)
		}
		onlyMap[v] = true
	}

	cluster, err := startCluster(*basePort, *clientPort, *period, *verbose)
	if err != nil {
		log.Fatalf("start cluster: %v", err)
	}

	r := driver.NewRunner(driver.Options{
		Cluster: cluster, Clients: Clients, Sets: sets, Only: onlyMap,
		Auto: *auto, Summary: *summary, Verbose: *verbose, Out: os.Stdout,
		ClientTimeout: *timeout, MaxSends: *maxSends, CheckpointPeriod: *period,
	})

	// Make sure the child processes die with us, including on Ctrl+C.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		select {
		case <-sig:
			fmt.Println("\ninterrupted; shutting the replicas down")
			r.Close()
			_ = cluster.Close()
			os.Exit(130)
		case <-done:
		}
	}()

	err = r.Run(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "run: %v\n", err)
	}
	close(done)
	r.Close()
	_ = cluster.Close()
	if err != nil {
		os.Exit(1)
	}
}
