package testcase

import (
	"strings"
	"testing"

	"pbftbank/internal/msg"
)

func TestParseTxn(t *testing.T) {
	tr, err := ParseTxn("(A, B, 1)")
	if err != nil || tr.Type != msg.OpTransfer || tr.Sender != "A" || tr.Receiver != "B" || tr.Amount != 1 {
		t.Fatalf("transfer: %+v %v", tr, err)
	}
	rd, err := ParseTxn("(E)")
	if err != nil || rd.Type != msg.OpRead || rd.Sender != "E" {
		t.Fatalf("read: %+v %v", rd, err)
	}
	if _, err := ParseTxn("A, B"); err == nil {
		t.Fatal("expected an error for a malformed transaction")
	}
}

func TestParseAttacks(t *testing.T) {
	cases := []struct {
		in   string
		want msg.AttackSpec
	}{
		{"[]", msg.AttackSpec{}},
		{"", msg.AttackSpec{}},
		{"[crash]", msg.AttackSpec{Crash: true}},
		{"[sign]", msg.AttackSpec{Sign: true}},
		{"[time; dark(n6)]", msg.AttackSpec{Time: true, Dark: []string{"n6"}}},
		{"[dark(n1, n2)]", msg.AttackSpec{Dark: []string{"n1", "n2"}}},
		{"[equivocation(n6, n7)]", msg.AttackSpec{Equiv: []string{"n6", "n7"}}},
		{"[time; dark(n6); equivocation(n7)]", msg.AttackSpec{Time: true, Dark: []string{"n6"}, Equiv: []string{"n7"}}},
	}
	for _, c := range cases {
		got, err := ParseAttacks(c.in)
		if err != nil {
			t.Fatalf("%q: %v", c.in, err)
		}
		if got.Sign != c.want.Sign || got.Crash != c.want.Crash || got.Time != c.want.Time ||
			!eq(got.Dark, c.want.Dark) || !eq(got.Equiv, c.want.Equiv) {
			t.Fatalf("%q: got %+v want %+v", c.in, got, c.want)
		}
	}
	for _, bad := range []string{"[bogus]", "[dark()]", "[dark(n9)]", "crash"} {
		if _, err := ParseAttacks(bad); err == nil {
			t.Fatalf("%q: expected an error", bad)
		}
	}
}

func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

const sample = `Set Number,Transactions,Live,Byzantine,Attack
1,"(A, B, 1)","[n1, n2, n3, n4, n5, n6, n7]",[],[]
,"(B, C, 2)",,,
,(E),,,
2,"(F, G, 12)","[n1, n2, n3, n4, n5]",[n3],"[time; dark(n6)]"
,"(G, H, 1)",,,
`

func TestParse(t *testing.T) {
	sets, err := Parse(strings.NewReader(sample))
	if err != nil {
		t.Fatal(err)
	}
	if len(sets) != 2 {
		t.Fatalf("got %d sets", len(sets))
	}
	if len(sets[0].Txns) != 3 || sets[0].Number != 1 || len(sets[0].Live) != 7 || len(sets[0].Byzantine) != 0 {
		t.Fatalf("set 1: %+v", sets[0])
	}
	if sets[0].Txns[2].Type != msg.OpRead {
		t.Fatalf("set 1 last transaction should be a read: %+v", sets[0].Txns[2])
	}
	if len(sets[1].Txns) != 2 || !sets[1].IsByzantine("n3") || sets[1].IsByzantine("n1") {
		t.Fatalf("set 2: %+v", sets[1])
	}
	if !sets[1].Attacks.Time || !sets[1].Attacks.IsDark("n6") {
		t.Fatalf("set 2 attacks: %+v", sets[1].Attacks)
	}
	if sets[1].IsLive("n6") {
		t.Fatal("n6 must not be live in set 2")
	}
}

func TestLoadRealFiles(t *testing.T) {
	for _, p := range []string{"../../tests/testcases.csv", "../../tests/demo.csv"} {
		sets, err := Load(p)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if len(sets) == 0 {
			t.Fatalf("%s: no sets parsed", p)
		}
		for _, s := range sets {
			if len(s.Txns) == 0 {
				t.Fatalf("%s: set %d has no transactions", p, s.Number)
			}
			if len(s.Live) == 0 {
				t.Fatalf("%s: set %d has no live nodes", p, s.Number)
			}
		}
	}
}
