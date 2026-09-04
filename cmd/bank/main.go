// Command bank is the entry point for the linear-PBFT banking application.
//
//	bank node --id n3 --listen 127.0.0.1:9103 --peers n1=...,n7=... --client 127.0.0.1:9100
//	bank run  --tests tests/testcases.csv [--auto] [--sets 1,5] [--verbose]
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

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
  bank node --id <nX> --listen <addr> --peers n1=addr,...,n7=addr --client <addr> [--verbose]
  bank run  --tests <file.csv> [--auto] [--sets 1,5] [--verbose] [--in-process]

'bank run' spawns the seven replica processes itself; 'bank node' is what it
spawns and is rarely started by hand.
`)
}

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.String("id", "", "replica identity, n1..n7")
	listen := fs.String("listen", "", "address to listen on")
	peers := fs.String("peers", "", "comma separated id=addr list of all replicas")
	clientAddr := fs.String("client", driver.ClientAddr, "address of the client process")
	verbose := fs.Bool("verbose", false, "log protocol events")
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

	var n *node.Node
	tr, err := transport.NewRPC(*id, *listen, table, func(req msg.ControlReq) msg.ControlResp {
		return n.Control(req)
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", *id, err)
		os.Exit(1)
	}
	n = node.New(*id, tr, *verbose)
	if *verbose {
		fmt.Printf("replica %s listening on %s\n", *id, tr.Addr())
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	tr.Close()
}

func runDriver(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	tests := fs.String("tests", "tests/testcases.csv", "test case CSV file")
	auto := fs.Bool("auto", false, "run every selected set without prompting")
	setsFlag := fs.String("sets", "", "comma separated list of set numbers to run (default: all)")
	verbose := fs.Bool("verbose", false, "log protocol events")
	inProcess := fs.Bool("in-process", false, "run the replicas as goroutines instead of processes")
	clientTO := fs.Duration("client-timeout", 3*time.Second, "client retransmission timer")
	replicaTO := fs.Duration("replica-timeout", 1200*time.Millisecond, "replica view-change timer")
	delay := fs.Duration("attack-delay", 150*time.Millisecond, "ta, the delay of the timing attack")
	retries := fs.Int("max-retries", 4, "client timeouts before it gives up on a request")
	stagger := fs.Duration("stagger", 10*time.Millisecond, "delay between successive request submissions")
	_ = fs.Parse(args)

	sets, err := testcase.Load(*tests)
	if err != nil {
		fmt.Fprintf(os.Stderr, "reading %s: %v\n", *tests, err)
		os.Exit(1)
	}
	cfg := driver.DefaultConfig()
	cfg.Auto = *auto
	cfg.Verbose = *verbose
	cfg.ClientTimeout = *clientTO
	cfg.ReplicaTimeout = *replicaTO
	cfg.Delay = *delay
	cfg.MaxRetries = *retries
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

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	go func() {
		<-sig
		cl.Close()
		os.Exit(130)
	}()

	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MaxRetries)
	d := driver.New(cfg, cl, hub, os.Stdout)
	if err := d.Run(sets, os.Stdin); err != nil {
		fmt.Fprintf(os.Stderr, "run failed: %v\n", err)
		cl.Close()
		os.Exit(1)
	}
}
