package testcase

import (
	"strings"
	"testing"
)

func TestParseCmdAllForms(t *testing.T) {
	cases := []struct {
		in   string
		want Cmd
	}{
		{"(1001, 1002, 1)", Cmd{Op: Transfer, Sender: 1001, Receiver: 1002, Amount: 1}},
		{"(163,  164, 1)", Cmd{Op: Transfer, Sender: 163, Receiver: 164, Amount: 1}},
		{"(1002)", Cmd{Op: Read, Sender: 1002}},
		{"-1002", Cmd{Op: Read, Sender: 1002}},
		{"F(n2)", Cmd{Op: Fail, Node: "n2"}},
		{"R(n9)", Cmd{Op: Recover, Node: "n9"}},
		{" F(N12) ", Cmd{Op: Recover - 1, Node: "n12"}}, // Fail
	}
	for _, c := range cases {
		got, err := ParseCmd(c.in)
		if err != nil {
			t.Fatalf("ParseCmd(%q): %v", c.in, err)
		}
		if got.Op != c.want.Op || got.Sender != c.want.Sender ||
			got.Receiver != c.want.Receiver || got.Amount != c.want.Amount ||
			got.Node != c.want.Node {
			t.Errorf("ParseCmd(%q) = %+v, want %+v", c.in, got, c.want)
		}
	}
	if _, err := ParseCmd("(1,2)"); err == nil {
		t.Error("a two-number command should be rejected")
	}
	if _, err := ParseCmd(""); err == nil {
		t.Error("an empty command should be rejected")
	}
}

const sample = "Set Number,Transactions,Live Nodes\r\n" +
	"1,\"(1001, 1002, 1)\",\"[n1, n2, n3]\"\r\n" +
	",\"(3001, 3002, 1)\",\r\n" +
	",(1002),\r\n" +
	"2,\"(1, 2, 1)\",\"[n1, n3]\"\r\n" +
	",F(n2),\r\n" +
	",\"(3, 4, 1)\",\r\n" +
	",R(n2),\r\n" +
	",-3,\r\n"

func TestParseSets(t *testing.T) {
	sets, err := Parse(strings.NewReader(sample))
	if err != nil {
		t.Fatal(err)
	}
	if len(sets) != 2 {
		t.Fatalf("got %d sets, want 2", len(sets))
	}
	if sets[0].Number != 1 || len(sets[0].Cmds) != 3 {
		t.Errorf("set 1 = %+v", sets[0])
	}
	if got := strings.Join(sets[0].Live, ","); got != "n1,n2,n3" {
		t.Errorf("live nodes = %q", got)
	}
	if n := len(sets[1].Cmds); n != 5 {
		t.Fatalf("set 2 has %d commands, want 5", n)
	}
	if sets[1].Cmds[4].Op != Read || sets[1].Cmds[4].Sender != 3 {
		t.Errorf("last command of set 2 = %+v", sets[1].Cmds[4])
	}
}

func TestSegments(t *testing.T) {
	sets, err := Parse(strings.NewReader(sample))
	if err != nil {
		t.Fatal(err)
	}
	segs := sets[1].Segments()
	// (1,2,1) | F(n2) | (3,4,1) | R(n2) | -3
	if len(segs) != 3 {
		t.Fatalf("got %d segments, want 3: %+v", len(segs), segs)
	}
	if len(segs[0].Txns) != 1 || len(segs[0].After) != 1 || segs[0].After[0].Op != Fail {
		t.Errorf("segment 0 = %+v", segs[0])
	}
	if len(segs[1].Txns) != 1 || len(segs[1].After) != 1 || segs[1].After[0].Op != Recover {
		t.Errorf("segment 1 = %+v", segs[1])
	}
	if len(segs[2].Txns) != 1 || len(segs[2].After) != 0 {
		t.Errorf("segment 2 = %+v", segs[2])
	}
}

func TestLiveSet(t *testing.T) {
	s := Set{Live: []string{"n1", "n4"}}
	m := s.LiveSet(9)
	if !m["n1"] || !m["n4"] || m["n2"] {
		t.Errorf("live set = %v", m)
	}
	all := Set{}.LiveSet(4)
	if len(all) != 4 || !all["n3"] {
		t.Errorf("empty live column should mean every node: %v", all)
	}
}

func TestLoadProjectFiles(t *testing.T) {
	for _, f := range []string{"../../tests/testcases.csv", "../../tests/testcases_new.csv", "../../tests/demo.csv"} {
		sets, err := Load(f)
		if err != nil {
			t.Fatalf("Load(%s): %v", f, err)
		}
		if len(sets) == 0 {
			t.Fatalf("Load(%s): no sets", f)
		}
		for _, s := range sets {
			if len(s.Cmds) == 0 {
				t.Errorf("%s: set %d has no commands", f, s.Number)
			}
		}
	}
}
