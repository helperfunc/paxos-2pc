package msg

import "testing"

func TestBallotCmp(t *testing.T) {
	cases := []struct {
		a, b Ballot
		want int
	}{
		{Ballot{1, 1}, Ballot{1, 1}, 0},
		{Ballot{1, 1}, Ballot{1, 2}, -1},  // same round, lower node id
		{Ballot{1, 5}, Ballot{2, 1}, -1},  // round dominates the node id
		{Ballot{2, 1}, Ballot{1, 5}, 1},   //
		{Ballot{}, Ballot{1, 1}, -1},      // the empty ballot is the smallest
		{Ballot{10, 3}, Ballot{10, 3}, 0}, //
	}
	for _, c := range cases {
		if got := c.a.Cmp(c.b); got != c.want {
			t.Errorf("%s.Cmp(%s) = %d, want %d", c.a, c.b, got, c.want)
		}
		if got := c.b.Cmp(c.a); got != -c.want {
			t.Errorf("%s.Cmp(%s) = %d, want %d", c.b, c.a, got, -c.want)
		}
	}
}

func TestBallotFormatting(t *testing.T) {
	if got := (Ballot{2, 3}).String(); got != "(2,n3)" {
		t.Errorf("String() = %q, want %q", got, "(2,n3)")
	}
	if got := (Ballot{2, 3}).LeaderID(); got != "n3" {
		t.Errorf("LeaderID() = %q, want %q", got, "n3")
	}
	if !(Ballot{}).IsZero() {
		t.Error("the zero ballot should report IsZero")
	}
	if (Ballot{}).LeaderID() != "" {
		t.Error("the zero ballot has no leader")
	}
}

func TestNodeNames(t *testing.T) {
	for i := 1; i <= 5; i++ {
		if got := NodeIndex(NodeName(i)); got != i {
			t.Errorf("NodeIndex(NodeName(%d)) = %d", i, got)
		}
	}
	for _, bad := range []string{"", "x1", "n", "client", "nx"} {
		if got := NodeIndex(bad); got != 0 {
			t.Errorf("NodeIndex(%q) = %d, want 0", bad, got)
		}
	}
}

func TestRequestKey(t *testing.T) {
	a := Request{Client: "A", TS: 7, Txn: Txn{From: "A", To: "B", Amt: 3}}
	b := Request{Client: "A", TS: 7, Txn: Txn{From: "A", To: "C", Amt: 9}}
	if a.Key() != b.Key() {
		t.Errorf("the key should depend only on client and timestamp: %q vs %q", a.Key(), b.Key())
	}
	if (Request{NoOp: true}).Key() != "no-op" {
		t.Error("no-op requests should share a key")
	}
}
