package testcase

import (
	"strings"
	"testing"

	"paxosbank/internal/msg"
)

func TestParseTxnWhitespace(t *testing.T) {
	cases := map[string]msg.Txn{
		"(A, B, 3)":       {From: "A", To: "B", Amt: 3},
		"(A,B,3)":         {From: "A", To: "B", Amt: 3},
		"(A , J, 1)":      {From: "A", To: "J", Amt: 1},
		" ( C ,D , 12 ) ": {From: "C", To: "D", Amt: 12},
	}
	for in, want := range cases {
		got, err := ParseTxn(in)
		if err != nil {
			t.Errorf("ParseTxn(%q): %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("ParseTxn(%q) = %v, want %v", in, got, want)
		}
	}
	for _, bad := range []string{"(A, B)", "(A, B, x)", "", "(, B, 1)"} {
		if _, err := ParseTxn(bad); err == nil {
			t.Errorf("ParseTxn(%q) should have failed", bad)
		}
	}
}

func TestParseNodes(t *testing.T) {
	cases := map[string][]string{
		"[n1, n2, n3, n4, n5]": {"n1", "n2", "n3", "n4", "n5"},
		"[n1,n2]":              {"n1", "n2"},
		"[ n1 , n3 , n5 ]":     {"n1", "n3", "n5"},
	}
	for in, want := range cases {
		got, err := parseNodes(in)
		if err != nil {
			t.Errorf("parseNodes(%q): %v", in, err)
			continue
		}
		if len(got) != len(want) {
			t.Errorf("parseNodes(%q) = %v, want %v", in, got, want)
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("parseNodes(%q) = %v, want %v", in, got, want)
				break
			}
		}
	}
	if _, err := parseNodes("[n1, x2]"); err == nil {
		t.Error("parseNodes should reject a non-node name")
	}
}

const sample = `Set Number,Transactions,Live Nodes
1,"(A, J, 3)","[n1, n2, n3, n4, n5]"
,"(C, D, 1)",
2,"(B, I, 2)","[n1,n2]"
,LF,
,"(A , J, 1)",
`

func TestParse(t *testing.T) {
	sets, err := Parse(strings.NewReader(sample))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(sets) != 2 {
		t.Fatalf("got %d sets, want 2", len(sets))
	}
	if sets[0].Number != 1 || len(sets[0].Steps) != 2 || len(sets[0].LiveNodes) != 5 {
		t.Errorf("set 1 = %+v", sets[0])
	}
	if sets[0].Steps[0].Txn != (msg.Txn{From: "A", To: "J", Amt: 3}) {
		t.Errorf("set 1 step 0 = %v", sets[0].Steps[0])
	}
	if sets[1].Number != 2 || len(sets[1].Steps) != 3 {
		t.Fatalf("set 2 = %+v", sets[1])
	}
	if !sets[1].Steps[1].FailLead {
		t.Error("the LF row should parse as a leader failure")
	}
	if sets[1].Steps[1].String() != "LF" {
		t.Errorf("LF step prints as %q", sets[1].Steps[1].String())
	}
	if sets[1].Steps[2].Txn != (msg.Txn{From: "A", To: "J", Amt: 1}) {
		t.Errorf("set 2 step 2 = %v", sets[1].Steps[2])
	}
}

func TestParseSuppliedFiles(t *testing.T) {
	for path, wantSets := range map[string]int{
		"../../tests/testcases.csv": 10,
		"../../tests/demo.csv":      4,
	} {
		sets, err := ParseFile(path)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", path, err)
		}
		if len(sets) != wantSets {
			t.Errorf("%s: got %d sets, want %d", path, len(sets), wantSets)
		}
		for _, s := range sets {
			if len(s.LiveNodes) == 0 {
				t.Errorf("%s: set %d has no live nodes", path, s.Number)
			}
			if len(s.Steps) == 0 {
				t.Errorf("%s: set %d has no steps", path, s.Number)
			}
		}
	}
}
