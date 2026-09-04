// Package testcase parses the assignment's CSV test-input format.
//
// The file has three columns: "Set Number", "Transactions" and "Live Nodes".
// Only the first row of a set carries the set number and the live-node list;
// the remaining rows leave those cells empty. A transaction cell holds a
// triple such as "(A, B, 3)" (with arbitrary whitespace), and the literal
// token "LF" instead means "fail the current leader at this point in the set".
package testcase

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"paxosbank/internal/msg"
)

// Step is one row inside a set: either a transaction or a leader failure.
type Step struct {
	Txn      msg.Txn
	FailLead bool // true for an "LF" row
}

func (s Step) String() string {
	if s.FailLead {
		return "LF"
	}
	return s.Txn.String()
}

// Set is one test case: an ordered list of steps plus the nodes that are
// connected for its whole duration.
type Set struct {
	Number    int
	Steps     []Step
	LiveNodes []string
}

// ParseFile reads a CSV test-input file.
func ParseFile(path string) ([]Set, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads a CSV test-input stream.
func Parse(r io.Reader) ([]Set, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.TrimLeadingSpace = true
	rows, err := cr.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read csv: %w", err)
	}

	var sets []Set
	var cur *Set
	for i, row := range rows {
		if len(row) == 0 {
			continue
		}
		col := func(j int) string {
			if j < len(row) {
				return strings.TrimSpace(row[j])
			}
			return ""
		}
		setCell, txnCell, liveCell := col(0), col(1), col(2)
		if i == 0 && strings.EqualFold(setCell, "Set Number") {
			continue // header
		}
		if setCell == "" && txnCell == "" && liveCell == "" {
			continue // blank line
		}
		if setCell != "" {
			num, err := strconv.Atoi(setCell)
			if err != nil {
				return nil, fmt.Errorf("row %d: bad set number %q", i+1, setCell)
			}
			live, err := parseNodes(liveCell)
			if err != nil {
				return nil, fmt.Errorf("row %d: %w", i+1, err)
			}
			sets = append(sets, Set{Number: num, LiveNodes: live})
			cur = &sets[len(sets)-1]
		}
		if cur == nil {
			return nil, fmt.Errorf("row %d: transaction before any set number", i+1)
		}
		// A live-node list may also appear on a continuation row (some files
		// put it beside the second transaction); take it if we have none yet.
		if setCell == "" && liveCell != "" && len(cur.LiveNodes) == 0 {
			live, err := parseNodes(liveCell)
			if err != nil {
				return nil, fmt.Errorf("row %d: %w", i+1, err)
			}
			cur.LiveNodes = live
		}
		if txnCell == "" {
			continue
		}
		step, err := parseStep(txnCell)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i+1, err)
		}
		cur.Steps = append(cur.Steps, step)
	}
	return sets, nil
}

func parseStep(cell string) (Step, error) {
	if strings.EqualFold(cell, "LF") {
		return Step{FailLead: true}, nil
	}
	t, err := ParseTxn(cell)
	if err != nil {
		return Step{}, err
	}
	return Step{Txn: t}, nil
}

// ParseTxn parses a "(S, R, amt)" triple. Whitespace anywhere is ignored, so
// "(A , J, 1)" parses the same as "(A,J,1)".
func ParseTxn(cell string) (msg.Txn, error) {
	s := strings.TrimSpace(cell)
	s = strings.TrimPrefix(s, "(")
	s = strings.TrimSuffix(s, ")")
	parts := strings.Split(s, ",")
	if len(parts) != 3 {
		return msg.Txn{}, fmt.Errorf("bad transaction %q", cell)
	}
	from := strings.TrimSpace(parts[0])
	to := strings.TrimSpace(parts[1])
	amt, err := strconv.Atoi(strings.TrimSpace(parts[2]))
	if err != nil {
		return msg.Txn{}, fmt.Errorf("bad amount in %q", cell)
	}
	if from == "" || to == "" {
		return msg.Txn{}, fmt.Errorf("bad transaction %q", cell)
	}
	return msg.Txn{From: from, To: to, Amt: amt}, nil
}

// parseNodes parses "[n1, n3, n5]" (or "[n1,n2]") into []string{"n1","n3","n5"}.
func parseNodes(cell string) ([]string, error) {
	s := strings.TrimSpace(cell)
	if s == "" {
		return nil, nil
	}
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if msg.NodeIndex(p) == 0 {
			return nil, fmt.Errorf("bad node name %q", p)
		}
		out = append(out, p)
	}
	return out, nil
}
