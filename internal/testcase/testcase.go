// Package testcase parses the CSV test files.
//
// A file has three columns: set number, one command, and (on the first row of
// a set) the list of live nodes.  Commands come in four shapes:
//
//	(sender, receiver, amount)   a transfer
//	(sender)                     a read-only balance request
//	-sender                      a read-only balance request (alternate form)
//	F(ni) / R(ni)                fail or recover a node
package testcase

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// Op is the kind of a command.
type Op int

// The four command kinds.
const (
	Transfer Op = iota
	Read
	Fail
	Recover
)

// Cmd is a single row of a set.
type Cmd struct {
	Op       Op
	Sender   int
	Receiver int
	Amount   int64
	Node     string
	Raw      string
}

// String renders the command the way the input file spells it.
func (c Cmd) String() string {
	switch c.Op {
	case Transfer:
		return fmt.Sprintf("(%d, %d, %d)", c.Sender, c.Receiver, c.Amount)
	case Read:
		return fmt.Sprintf("(%d)", c.Sender)
	case Fail:
		return "F(" + c.Node + ")"
	case Recover:
		return "R(" + c.Node + ")"
	}
	return c.Raw
}

// Set is one test case.
type Set struct {
	Number int
	Live   []string
	Cmds   []Cmd
}

// Segment is a run of transactions delimited by failure/recovery commands.
// The project requires the transactions before an F or R to be processed to
// completion before the F or R is applied.
type Segment struct {
	Txns  []Cmd
	After []Cmd // the F/R commands that follow this batch
}

// Segments splits the set on its F and R commands.
func (s Set) Segments() []Segment {
	var out []Segment
	cur := Segment{}
	for _, c := range s.Cmds {
		if c.Op == Fail || c.Op == Recover {
			cur.After = append(cur.After, c)
			continue
		}
		if len(cur.After) > 0 {
			out = append(out, cur)
			cur = Segment{}
		}
		cur.Txns = append(cur.Txns, c)
	}
	out = append(out, cur)
	return out
}

// LiveSet turns the live-node column into a lookup table.  An empty column
// means every node is live.
func (s Set) LiveSet(total int) map[string]bool {
	m := map[string]bool{}
	if len(s.Live) == 0 {
		for i := 1; i <= total; i++ {
			m[fmt.Sprintf("n%d", i)] = true
		}
		return m
	}
	for _, n := range s.Live {
		m[n] = true
	}
	return m
}

// Load reads and parses a test file.
func Load(path string) ([]Set, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads test sets from r.
func Parse(r io.Reader) ([]Set, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.LazyQuotes = true
	cr.TrimLeadingSpace = false
	rows, err := cr.ReadAll()
	if err != nil {
		return nil, err
	}
	var sets []Set
	var cur *Set
	for i, row := range rows {
		for j := range row {
			row[j] = strings.TrimSpace(strings.Trim(row[j], "\r"))
		}
		if i == 0 && len(row) > 0 && strings.EqualFold(strings.TrimSpace(row[0]), "Set Number") {
			continue
		}
		if len(row) == 0 || (row[0] == "" && (len(row) < 2 || row[1] == "")) {
			continue
		}
		if row[0] != "" {
			num, err := strconv.Atoi(row[0])
			if err != nil {
				return nil, fmt.Errorf("testcase: bad set number %q on line %d", row[0], i+1)
			}
			sets = append(sets, Set{Number: num})
			cur = &sets[len(sets)-1]
			if len(row) > 2 {
				cur.Live = parseLive(row[2])
			}
		}
		if cur == nil {
			continue
		}
		if len(row) < 2 || row[1] == "" {
			continue
		}
		c, err := ParseCmd(row[1])
		if err != nil {
			return nil, fmt.Errorf("testcase: line %d: %w", i+1, err)
		}
		cur.Cmds = append(cur.Cmds, c)
	}
	return sets, nil
}

func parseLive(s string) []string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "[]")
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, strings.ToLower(p))
		}
	}
	return out
}

// ParseCmd parses one command cell.
func ParseCmd(s string) (Cmd, error) {
	raw := strings.TrimSpace(s)
	c := Cmd{Raw: raw}
	if raw == "" {
		return c, fmt.Errorf("empty command")
	}
	up := strings.ToUpper(raw)
	if (strings.HasPrefix(up, "F(") || strings.HasPrefix(up, "R(")) && strings.HasSuffix(raw, ")") {
		c.Op = Fail
		if up[0] == 'R' {
			c.Op = Recover
		}
		c.Node = strings.ToLower(strings.TrimSpace(raw[2 : len(raw)-1]))
		if c.Node == "" {
			return c, fmt.Errorf("bad node in %q", raw)
		}
		return c, nil
	}
	// The alternate read-only spelling: a bare negative item id.
	if strings.HasPrefix(raw, "-") {
		v, err := strconv.Atoi(strings.TrimSpace(raw[1:]))
		if err != nil {
			return c, fmt.Errorf("bad read command %q", raw)
		}
		c.Op = Read
		c.Sender = v
		return c, nil
	}
	body := strings.TrimSpace(strings.Trim(raw, "()"))
	fields := strings.Split(body, ",")
	nums := make([]int64, 0, 3)
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		v, err := strconv.ParseInt(f, 10, 64)
		if err != nil {
			return c, fmt.Errorf("bad number %q in %q", f, raw)
		}
		nums = append(nums, v)
	}
	switch len(nums) {
	case 1:
		c.Op = Read
		c.Sender = int(nums[0])
		if c.Sender < 0 {
			c.Sender = -c.Sender
		}
	case 3:
		c.Op = Transfer
		c.Sender = int(nums[0])
		c.Receiver = int(nums[1])
		c.Amount = nums[2]
	default:
		return c, fmt.Errorf("unrecognised command %q", raw)
	}
	return c, nil
}
