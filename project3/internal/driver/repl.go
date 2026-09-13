package driver

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"

	"shardbank/internal/msg"
	"shardbank/internal/testcase"
)

const helpText = `commands:
  next                       run the next test set
  skip                       skip the next test set
  printbalance <id>          balance of one item on every node of its cluster
  printdb                    balances of every item modified in this set, all nodes
  printview                  all NEW-VIEW messages exchanged in this set
  performance                throughput and latency of the last run
  printall                   the report of the last completed set, exactly as
                             --auto printed it (a replay, not a fresh query)
  printreshard [n]           reshard using the last n transactions (default: all)
  bench [--n N] [--read P] [--cross P] [--skew S] [--window W] [--seed X]
        [--consistency linearizable|sequential|eventual]
                             run the benchmark on a freshly flushed system
  status                     per-node leader/ballot/lock summary
  verify                     check the global balance invariant
  help                       this text
  quit                       stop and shut the nodes down
`

// Interactive runs the driver's prompt loop.  In auto mode it runs every
// selected set without prompting and reports each one in full: the results,
// PrintDB, PrintView, Performance and the invariant check, or the shorter
// report --summary asks for.  At the prompt a set reports its results only,
// and printall replays the rest out of the buffer the set rendered.
//
// Which sections a set prints is passed in rather than kept on the driver, so
// an automatic run leaves nothing behind: a later prompted run of the same
// driver reports its results alone, as it always did.
func (d *Driver) Interactive(sets []testcase.Set, auto bool, in io.Reader) error {
	if auto {
		for _, s := range sets {
			if _, err := d.runSet(s, d.auto); err != nil {
				return err
			}
		}
		return nil
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	i := 0
	for {
		if i < len(sets) {
			d.printf("\n[next: set %d, %d commands] > ", sets[i].Number, len(sets[i].Cmds))
		} else {
			d.printf("\n[no sets left] > ")
		}
		if !sc.Scan() {
			return nil
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		switch strings.ToLower(fields[0]) {
		case "next", "n", "run":
			if i >= len(sets) {
				d.printf("no sets left\n")
				continue
			}
			if _, err := d.RunSet(sets[i]); err != nil {
				d.printf("error: %v\n", err)
			}
			i++
		case "skip", "s":
			if i < len(sets) {
				d.printf("skipping set %d\n", sets[i].Number)
				i++
			}
		case "printbalance", "pb", "balance":
			if len(fields) < 2 {
				d.printf("usage: printbalance <id>\n")
				continue
			}
			id, err := strconv.Atoi(strings.Trim(fields[1], "()"))
			if err != nil {
				d.printf("bad item id %q\n", fields[1])
				continue
			}
			d.PrintBalance(id)
		case "printdb", "db":
			d.PrintDB()
		case "printview", "view":
			d.PrintView()
		case "performance", "perf":
			d.Performance()
		case "printall", "all":
			d.PrintAll()
		case "printreshard", "reshard":
			last := 0
			if len(fields) > 1 {
				last, _ = strconv.Atoi(fields[1])
			}
			d.PrintReshard(last)
		case "bench", "benchmark":
			p, err := parseBench(fields[1:])
			if err != nil {
				d.printf("%v\n", err)
				continue
			}
			d.Benchmark(p)
		case "status":
			d.Status()
		case "verify":
			if d.Verify() {
				d.printf("  invariant: total balance preserved\n")
			}
		case "help", "?":
			d.printf("%s", helpText)
		case "quit", "exit", "q":
			return nil
		default:
			d.printf("unknown command %q (try 'help')\n", fields[0])
		}
	}
}

func parseBench(args []string) (BenchParams, error) {
	p := BenchParams{N: 3000, ReadPct: 0, CrossPct: 0, Skew: 0, Window: 64}
	for i := 0; i < len(args); i++ {
		a := strings.TrimPrefix(strings.TrimPrefix(args[i], "--"), "-")
		var val string
		if j := strings.IndexByte(a, '='); j >= 0 {
			a, val = a[:j], a[j+1:]
		} else if i+1 < len(args) {
			i++
			val = args[i]
		} else {
			return p, fmt.Errorf("bench: missing value for %q", a)
		}
		var err error
		switch a {
		case "n":
			p.N, err = strconv.Atoi(val)
		case "read":
			p.ReadPct, err = strconv.Atoi(val)
		case "cross":
			p.CrossPct, err = strconv.Atoi(val)
		case "skew":
			p.Skew, err = strconv.ParseFloat(val, 64)
		case "window", "w":
			p.Window, err = strconv.Atoi(val)
		case "seed":
			p.Seed, err = strconv.ParseInt(val, 10, 64)
		case "consistency", "level":
			v := strings.ToLower(strings.TrimSpace(val))
			if !msg.IsLevel(v) {
				return p, fmt.Errorf("bench: unknown consistency level %q", val)
			}
			p.Level = v
		default:
			return p, fmt.Errorf("bench: unknown option %q", a)
		}
		if err != nil {
			return p, fmt.Errorf("bench: bad value for %q: %w", a, err)
		}
	}
	return p, nil
}
