// Command pbftbank is the entry point for the linear-PBFT banking application.
// It is built as pbftbank.exe rather than bank.exe so that it cannot be
// mistaken for the binary of a neighbouring project.
//
//	pbftbank node --id n3 --listen 127.0.0.1:9103 --peers n1=...,n7=... --client 127.0.0.1:9100
//	pbftbank run  --tests tests/testcases.csv [--auto] [--sets 1,5] [--verbose]
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"pbftbank/internal/bench"
	"pbftbank/internal/client"
	"pbftbank/internal/driver"
	"pbftbank/internal/msg"
	"pbftbank/internal/node"
	"pbftbank/internal/testcase"
	"pbftbank/internal/transport"
)

func main() {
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
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `linear-PBFT banking application

usage:
  pbftbank node --id <nX> --listen <addr> --peers n1=addr,...,n7=addr --client <addr>
                [--verbose] [--exit-with-parent]
  pbftbank run  --tests <file.csv> [--auto [--summary]] [--sets 1,5] [--verbose] [--in-process]
  pbftbank bench [--ops 200] [--accounts 100] [--hot 10] [--skew 0.9] [--clients 10]

'pbftbank run' spawns the seven replica processes itself; 'pbftbank node' is
what it spawns and is rarely started by hand. 'pbftbank bench' runs the
SmallBank workload through the same seven replicas and the same consensus path;
it is also available as the 'bench' command at the per-set prompt.

The three bonus features are off unless they are asked for, so that a plain run
produces the output the plain protocol produces:
  --checkpoint-period <n>   checkpoint every nth executed request
  --fast-path               skip the commit phase when all 3f+1 replicas prepared
  --threshold-signatures    one Shoup threshold signature per certificate
`)
}

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.String("id", "", "replica identity, n1..n7")
	listen := fs.String("listen", "", "address to listen on")
	peers := fs.String("peers", "", "comma separated id=addr list of all replicas")
	clientAddr := fs.String("client", driver.ClientAddr, "address of the client process")
	verbose := fs.Bool("verbose", false, "log protocol events")
	withParent := fs.Bool("exit-with-parent", false,
		"shut down as soon as standard input reports end of file; 'pbftbank run' passes this and holds the write end of the pipe")
	_ = fs.Parse(args)
	if *id == "" || *listen == "" || *peers == "" {
		fs.Usage()
		os.Exit(2)
	}
	table := map[string]string{}
	for _, p := range strings.Split(*peers, ",") {
		kv := strings.SplitN(strings.TrimSpace(p), "=", 2)
		if len(kv) != 2 {
			fmt.Fprintf(os.Stderr, "bad --peers entry %q\n", p)
			os.Exit(2)
		}
		table[kv[0]] = kv[1]
	}
	table[msg.ClientEndpoint] = *clientAddr

	// The listener starts accepting inside NewRPC, before the replica itself
	// exists, and 'pbftbank run' probes every replica with a control call the
	// moment its port answers. The handler therefore has to cope with that
	// window instead of dereferencing a nil replica; the empty response leaves
	// the Node field blank, which is how the probe tells "not ready yet" from
	// a real answer.
	var holder atomic.Pointer[node.Node]
	tr, err := transport.NewRPC(*id, *listen, table, func(req msg.ControlReq) msg.ControlResp {
		n := holder.Load()
		if n == nil {
			return msg.ControlResp{}
		}
		return n.Control(req)
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", *id, err)
		os.Exit(1)
	}
	holder.Store(node.New(*id, tr, *verbose))
	if *verbose {
		fmt.Printf("replica %s listening on %s\n", *id, tr.Addr())
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)

	// Leave with the driver. 'pbftbank run' hands every replica a pipe on standard
	// input and keeps the write end for as long as it lives, so the read below
	// returns as soon as the driver is gone however it died. Without this a
	// driver that is killed rather than shut down leaves seven replicas holding
	// 9101-9107, and every later run then dies at start-up with a bind error.
	parentGone := make(chan struct{})
	if *withParent {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(parentGone)
		}()
	}

	select {
	case <-sig:
	case <-parentGone:
	}
	tr.Close()
}

func runDriver(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	tests := fs.String("tests", "tests/testcases.csv", "test case CSV file")
	auto := fs.Bool("auto", false, "run every selected set without prompting")
	summary := fs.Bool("summary", false,
		"with --auto, shorten each set's report to the result block and PrintDB; "+
			"without --auto it does nothing, because the prompt prints nothing of its own")
	setsFlag := fs.String("sets", "", "comma separated list of set numbers to run (default: all)")
	verbose := fs.Bool("verbose", false, "log protocol events")
	inProcess := fs.Bool("in-process", false, "run the replicas as goroutines instead of processes")
	clientTO := fs.Duration("client-timeout", 3*time.Second, "client retransmission timer")
	replicaTO := fs.Duration("replica-timeout", 1200*time.Millisecond, "replica view-change timer")
	delay := fs.Duration("attack-delay", 150*time.Millisecond, "ta, the delay of the timing attack")
	minAttempts := fs.Int("max-retries", 4,
		"attempts a request must have had before it may be abandoned (the floor of the retry rule)")
	stallWindow := fs.Duration("stall-window", 0,
		"how long the client hub must go without a reply for any client before it may abandon a request "+
			"(0 means four client timer periods)")
	maxAttempts := fs.Int("max-attempts", client.DefaultMaxAttempts,
		"hard cap on the transmissions of a single request")
	checkpointPeriod := fs.Int("checkpoint-period", node.DefaultCheckpointPeriod,
		"executed requests between two checkpoints at every replica (the default, 0, disables checkpointing)")
	fastPath := fs.Bool("fast-path", false,
		"skip the commit phase when all 3f+1 replicas prepared; off by default, so the run takes the "+
			"original two-phase path")
	fastPathWait := fs.Duration("fast-path-wait", node.DefaultFastPathWait,
		"with --fast-path, how long the collector waits for all 3f+1 prepares before falling back "+
			"to the commit phase")
	thresholdSigs := fs.Bool("threshold-signatures", false,
		"carry Shoup threshold signature shares on the votes and one combined signature in each "+
			"certificate; off by default, so a certificate is 2f+1 ed25519 votes")
	stagger := fs.Duration("stagger", 10*time.Millisecond, "delay between successive request submissions")
	_ = fs.Parse(args)

	sets, err := testcase.Load(*tests)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reading %s: %v\n", *tests, err)
		os.Exit(1)
	}
	cfg := driver.DefaultConfig()
	cfg.Auto = *auto
	cfg.Summary = *summary
	cfg.Verbose = *verbose
	cfg.ClientTimeout = *clientTO
	cfg.ReplicaTimeout = *replicaTO
	cfg.Delay = *delay
	cfg.MinAttempts = *minAttempts
	cfg.ClientStallWindow = *stallWindow
	cfg.MaxAttempts = *maxAttempts
	cfg.CheckpointPeriod = *checkpointPeriod
	cfg.ThresholdSignatures = *thresholdSigs
	// A zero wait is what turns the fast path off inside the replica, so the
	// wait is installed only when the fast path was asked for.
	if *fastPath {
		cfg.FastPathWait = *fastPathWait
	}
	cfg.Stagger = *stagger
	if *setsFlag != "" {
		for _, s := range strings.Split(*setsFlag, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil {
				fmt.Fprintf(os.Stderr, "bad --sets entry %q\n", s)
				os.Exit(2)
			}
			cfg.Sets = append(cfg.Sets, n)
		}
	}

	var cl driver.Cluster
	if *inProcess {
		cl = driver.NewMemCluster(*verbose)
	} else {
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintf(os.Stderr, "locating this binary: %v\n", err)
			os.Exit(1)
		}
		pc, err := driver.StartProcCluster(exe, *verbose)
		if err != nil {
			fmt.Fprintf(os.Stderr, "starting the replicas: %v\n", err)
			os.Exit(1)
		}
		cl = pc
	}
	defer cl.Close()

	// No exit from here on may be silent: a run that stops without saying why
	// is indistinguishable from a hang, and it must never leave the replicas
	// behind either.
	defer func() {
		if r := recover(); r != nil {
			cl.Close()
			fmt.Fprintf(os.Stderr, "pbftbank run: panic: %v\n%s\n", r, debug.Stack())
			os.Exit(1)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	go func() {
		<-sig
		fmt.Fprintf(os.Stderr, "pbftbank run: interrupted; stopping the replicas\n")
		cl.Close()
		os.Exit(130)
	}()

	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := driver.New(cfg, cl, hub, os.Stdout)
	if err := d.Run(sets, os.Stdin); err != nil {
		fmt.Fprintf(os.Stderr, "pbftbank run: %v\n", err)
		cl.Close()
		os.Exit(1)
	}
}

// runBench is the 'pbftbank bench' subcommand: bring the seven replicas up,
// fund the SmallBank accounts and drive the workload through them.
func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	def := bench.DefaultConfig()
	ops := fs.Int("ops", def.Ops, "operations to issue")
	accounts := fs.Int("accounts", def.Accounts, "SmallBank accounts")
	hot := fs.Int("hot", def.Hot, "accounts in the hot set")
	skew := fs.Float64("skew", def.HotFraction, "fraction of account accesses that land in the hot set")
	clients := fs.Int("clients", def.Clients, "concurrent closed-loop clients, at most 10")
	checking := fs.Int("checking", def.Checking, "initial checking balance of every account")
	savings := fs.Int("savings", def.Savings, "initial savings balance of every account")
	maxAmount := fs.Int("max-amount", def.MaxAmount, "largest amount a single operation moves")
	seed := fs.Int64("seed", def.Seed, "workload seed; the same seed replays the same operations")
	verbose := fs.Bool("verbose", false, "log protocol events")
	inProcess := fs.Bool("in-process", false, "run the replicas as goroutines instead of processes")
	replicaTO := fs.Duration("replica-timeout", 1200*time.Millisecond, "replica view-change timer")
	clientTO := fs.Duration("client-timeout", 3*time.Second, "client retransmission timer")
	thresholdSigs := fs.Bool("threshold-signatures", false,
		"carry Shoup threshold signature shares on the votes and one combined signature in each certificate")
	fastPath := fs.Bool("fast-path", false,
		"skip the commit phase when all 3f+1 replicas prepared")
	fastPathWait := fs.Duration("fast-path-wait", node.DefaultFastPathWait,
		"with --fast-path, how long the collector waits for all 3f+1 prepares")
	fs.IntVar(&def.Mix.Amalgamate, "mix-amalgamate", def.Mix.Amalgamate, "Amalgamate weight")
	fs.IntVar(&def.Mix.Balance, "mix-balance", def.Mix.Balance, "Balance weight")
	fs.IntVar(&def.Mix.DepositChecking, "mix-deposit", def.Mix.DepositChecking, "DepositChecking weight")
	fs.IntVar(&def.Mix.SendPayment, "mix-payment", def.Mix.SendPayment, "SendPayment weight")
	fs.IntVar(&def.Mix.TransactSavings, "mix-savings", def.Mix.TransactSavings, "TransactSavings weight")
	fs.IntVar(&def.Mix.WriteCheck, "mix-check", def.Mix.WriteCheck, "WriteCheck weight")
	_ = fs.Parse(args)

	cfg := driver.DefaultConfig()
	cfg.Verbose = *verbose
	cfg.ReplicaTimeout = *replicaTO
	cfg.ClientTimeout = *clientTO
	cfg.ThresholdSignatures = *thresholdSigs
	if *fastPath {
		cfg.FastPathWait = *fastPathWait
	}

	bcfg := bench.Config{
		Accounts: *accounts, Hot: *hot, HotFraction: *skew,
		Checking: *checking, Savings: *savings,
		Ops: *ops, Clients: *clients, Mix: def.Mix,
		MaxAmount: *maxAmount, Seed: *seed,
	}

	var cl driver.Cluster
	if *inProcess {
		cl = driver.NewMemCluster(*verbose)
	} else {
		exe, err := os.Executable()
		if err != nil {
			fmt.Fprintf(os.Stderr, "locating this binary: %v\n", err)
			os.Exit(1)
		}
		pc, err := driver.StartProcCluster(exe, *verbose)
		if err != nil {
			fmt.Fprintf(os.Stderr, "starting the replicas: %v\n", err)
			os.Exit(1)
		}
		cl = pc
	}
	defer cl.Close()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	go func() {
		<-sig
		fmt.Fprintf(os.Stderr, "pbftbank bench: interrupted; stopping the replicas\n")
		cl.Close()
		os.Exit(130)
	}()

	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := driver.New(cfg, cl, hub, os.Stdout)
	res, err := d.RunBench(bcfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pbftbank bench: %v\n", err)
		cl.Close()
		os.Exit(1)
	}
	d.PrintBench(res)
}
