// Package testcase parses the CSV test files, including the attack grammar in
// the last column.
package testcase

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"

	"pbftbank/internal/msg"
)

// Txn is one row of the transactions column.
type Txn struct {
	Type     msg.ReqType
	Sender   string
	Receiver string
	Amount   int
}

// Client is the client that issues the transaction: the sender in both forms.
func (t Txn) Client() string { return t.Sender }

// String renders the transaction the way the CSV writes it.
func (t Txn) String() string {
	if t.Type == msg.OpRead {
		return fmt.Sprintf("(%s)", t.Sender)
	}
	return fmt.Sprintf("(%s, %s, %d)", t.Sender, t.Receiver, t.Amount)
}

// Set is one test case.
type Set struct {
	Number    int
	Txns      []Txn
	Live      []string
	Byzantine []string
	Attacks   msg.AttackSpec
	AttackRaw string
}

// IsLive reports whether the node participates in this set.
func (s Set) IsLive(id string) bool {
	for _, n := range s.Live {
		if n == id {
			return true
		}
	}
	return false
}

// IsByzantine reports whether the node misbehaves in this set.
func (s Set) IsByzantine(id string) bool {
	for _, n := range s.Byzantine {
		if n == id {
			return true
		}
	}
	return false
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

var (
	transferRe = regexp.MustCompile(`^\(\s*([A-Za-z]+)\s*,\s*([A-Za-z]+)\s*,\s*(-?\d+)\s*\)$`)
	readRe     = regexp.MustCompile(`^\(\s*([A-Za-z]+)\s*\)$`)
	attackRe   = regexp.MustCompile(`^([A-Za-z-]+)\s*(?:\(([^)]*)\))?$`)
)

// Parse reads the CSV body. A row whose first column is non-empty starts a new
// set; following rows with an empty first column add transactions to it.
func Parse(r io.Reader) ([]Set, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.TrimLeadingSpace = true
	rows, err := cr.ReadAll()
	if err != nil {
		return nil, err
	}
	var sets []Set
	var cur *Set
	for i, row := range rows {
		if i == 0 && len(row) > 0 && strings.EqualFold(strings.TrimSpace(row[0]), "set number") {
			continue
		}
		if len(row) == 0 {
			continue
		}
		get := func(j int) string {
			if j < len(row) {
				return strings.TrimSpace(row[j])
			}
			return ""
		}
		num, txnStr, liveStr, byzStr, atkStr := get(0), get(1), get(2), get(3), get(4)
		if num == "" && txnStr == "" {
			continue
		}
		if num != "" {
			n, err := strconv.Atoi(num)
			if err != nil {
				return nil, fmt.Errorf("row %d: bad set number %q", i+1, num)
			}
			live, err := parseNodeList(liveStr)
			if err != nil {
				return nil, fmt.Errorf("row %d: live: %w", i+1, err)
			}
			byz, err := parseNodeList(byzStr)
			if err != nil {
				return nil, fmt.Errorf("row %d: byzantine: %w", i+1, err)
			}
			atk, err := ParseAttacks(atkStr)
			if err != nil {
				return nil, fmt.Errorf("row %d: attack: %w", i+1, err)
			}
			sets = append(sets, Set{Number: n, Live: live, Byzantine: byz, Attacks: atk, AttackRaw: atkStr})
			cur = &sets[len(sets)-1]
		}
		if cur == nil {
			return nil, fmt.Errorf("row %d: transaction before any set number", i+1)
		}
		if txnStr != "" {
			t, err := ParseTxn(txnStr)
			if err != nil {
				return nil, fmt.Errorf("row %d: %w", i+1, err)
			}
			cur.Txns = append(cur.Txns, t)
		}
	}
	return sets, nil
}

// ParseTxn parses "(A, B, 1)" or "(E)".
func ParseTxn(s string) (Txn, error) {
	s = strings.TrimSpace(s)
	if m := transferRe.FindStringSubmatch(s); m != nil {
		amt, err := strconv.Atoi(m[3])
		if err != nil {
			return Txn{}, fmt.Errorf("bad amount in %q", s)
		}
		return Txn{Type: msg.OpTransfer, Sender: m[1], Receiver: m[2], Amount: amt}, nil
	}
	if m := readRe.FindStringSubmatch(s); m != nil {
		return Txn{Type: msg.OpRead, Sender: m[1]}, nil
	}
	return Txn{}, fmt.Errorf("unrecognised transaction %q", s)
}

// parseNodeList parses "[n1, n2, n3]" and "[]".
func parseNodeList(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	if !strings.HasPrefix(s, "[") || !strings.HasSuffix(s, "]") {
		return nil, fmt.Errorf("expected a bracketed list, got %q", s)
	}
	body := strings.TrimSpace(s[1 : len(s)-1])
	if body == "" {
		return nil, nil
	}
	var out []string
	for _, part := range strings.Split(body, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if !regexp.MustCompile(`^n[1-7]$`).MatchString(p) {
			return nil, fmt.Errorf("unrecognised node %q", p)
		}
		out = append(out, p)
	}
	return out, nil
}

// ParseAttacks parses the attack column, e.g. "[time; dark(n6); equivocation(n7)]".
func ParseAttacks(s string) (msg.AttackSpec, error) {
	var spec msg.AttackSpec
	s = strings.TrimSpace(s)
	if s == "" || s == "[]" {
		return spec, nil
	}
	if !strings.HasPrefix(s, "[") || !strings.HasSuffix(s, "]") {
		return spec, fmt.Errorf("expected a bracketed list, got %q", s)
	}
	body := strings.TrimSpace(s[1 : len(s)-1])
	if body == "" {
		return spec, nil
	}
	for _, part := range strings.Split(body, ";") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		m := attackRe.FindStringSubmatch(p)
		if m == nil {
			return spec, fmt.Errorf("unrecognised attack %q", p)
		}
		name := strings.ToLower(m[1])
		args, err := splitArgs(m[2])
		if err != nil {
			return spec, err
		}
		switch name {
		case "sign":
			spec.Sign = true
		case "crash":
			spec.Crash = true
		case "time", "timing":
			spec.Time = true
		case "dark", "in-dark", "indark":
			if len(args) == 0 {
				return spec, fmt.Errorf("dark attack needs at least one target")
			}
			spec.Dark = append(spec.Dark, args...)
		case "equivocation", "equivocate":
			if len(args) == 0 {
				return spec, fmt.Errorf("equivocation attack needs at least one target")
			}
			spec.Equiv = append(spec.Equiv, args...)
		default:
			return spec, fmt.Errorf("unknown attack %q", name)
		}
	}
	return spec, nil
}

func splitArgs(s string) ([]string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	var out []string
	nodeRe := regexp.MustCompile(`^n[1-7]$`)
	for _, part := range strings.Split(s, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if !nodeRe.MatchString(p) {
			return nil, fmt.Errorf("unrecognised node %q in attack arguments", p)
		}
		out = append(out, p)
	}
	return out, nil
}
