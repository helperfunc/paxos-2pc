package driver

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"

	"paxosbank/internal/testcase"
)

// selected returns the sets that should be run, honouring the --sets filter.
func (r *Runner) selected() []testcase.Set {
	if len(r.opts.Only) == 0 {
		return r.opts.Sets
	}
	out := make([]testcase.Set, 0, len(r.opts.Sets))
	for _, s := range r.opts.Sets {
		if r.opts.Only[s.Number] {
			out = append(out, s)
		}
	}
	return out
}

// Run executes the selected sets. In --auto mode every set is run back to back
// and the print functions are dumped after each of them; otherwise the user is
// prompted before each set and can call the print functions in between.
func (r *Runner) Run(in io.Reader) error {
	sets := r.selected()
	if r.opts.Auto {
		for _, s := range sets {
			if err := r.RunSet(s); err != nil {
				return err
			}
		}
		r.printf("\nAll %d sets complete.\n", len(sets))
		r.FinalReport()
		return nil
	}
	err := r.repl(in, sets)
	r.FinalReport()
	return err
}

const helpText = `commands:
  next              run the next set of transactions
  skip              skip the next set without running it
  printdb [--all]   print the datastore of every node (PrintDB); --all also
                    shows the SmallBank keys
  printlog <node>   print a node's log, e.g. "printlog n1" (PrintLog)
  printstatus <s>   print the status of sequence number s at every node
  printstatus all   print the status of every sequence number
  printview         print the new-view messages exchanged (PrintView)
  printcheckpoints  print the checkpoints every node holds (PrintCheckpoints)
  printall          the report of the last completed set, exactly as --auto
                    printed it: a replay of what was rendered when the set
                    completed, not a fresh query like the commands above
  bench [k=v ...]   run the SmallBank benchmark; keys: ops, accounts, hot,
                    skew, concurrency, initial, seed
  state             print a compact per-node status table
  help              show this help
  quit              stop the run and shut the nodes down`

func (r *Runner) repl(in io.Reader, sets []testcase.Set) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	idx := 0
	r.printf("\n%s\n", helpText)
	for {
		if idx < len(sets) {
			s := sets[idx]
			r.printf("\nnext: set %d (%d rows, live %s)\n", s.Number, len(s.Steps),
				strings.Join(s.LiveNodes, ","))
		} else {
			r.printf("\nno sets left\n")
		}
		fmt.Fprintf(r.out, "paxos> ")
		if !sc.Scan() {
			return sc.Err()
		}
		fields := strings.Fields(strings.TrimSpace(sc.Text()))
		if len(fields) == 0 {
			continue
		}
		switch strings.ToLower(fields[0]) {
		case "next", "n", "run":
			if idx >= len(sets) {
				r.printf("no sets left\n")
				continue
			}
			if err := r.RunSet(sets[idx]); err != nil {
				r.printf("run: %v\n", err)
				continue
			}
			idx++
		case "skip":
			if idx >= len(sets) {
				r.printf("no sets left\n")
				continue
			}
			r.printf("skipping set %d\n", sets[idx].Number)
			if r.runningSet && r.lastSet == sets[idx].Number {
				r.runningSet = false
				r.nextStep = 0
				r.lfTarget = ""
			}
			idx++
		case "printdb", "db":
			all := len(fields) > 1 &&
				(strings.EqualFold(fields[1], "--all") || strings.EqualFold(fields[1], "all"))
			r.PrintDB(all)
		case "bench":
			o, err := ParseBenchArgs(fields[1:])
			if err != nil {
				r.printf("bench: %v\n", err)
				continue
			}
			res, err := r.Bench(o)
			if err != nil {
				r.printf("bench: %v\n", err)
				continue
			}
			r.PrintBench(res)
		case "printlog", "log":
			if len(fields) < 2 {
				r.printf("usage: printlog <node>\n")
				continue
			}
			r.PrintLog(fields[1])
		case "printstatus", "status":
			if len(fields) < 2 {
				r.printf("usage: printstatus <seq|all>\n")
				continue
			}
			if strings.EqualFold(fields[1], "all") {
				r.PrintStatusAll()
				continue
			}
			seq, err := strconv.Atoi(fields[1])
			if err != nil {
				r.printf("usage: printstatus <seq|all>\n")
				continue
			}
			r.PrintStatus(seq)
		case "printview", "view":
			r.PrintView()
		case "printcheckpoints", "checkpoints", "cp":
			r.PrintCheckpoints()
		case "printall", "all":
			r.PrintAll()
		case "state":
			r.PrintState()
		case "help", "?", "h":
			r.printf("%s\n", helpText)
		case "quit", "q", "exit":
			return nil
		default:
			r.printf("unknown command %q; try \"help\"\n", fields[0])
		}
	}
}
