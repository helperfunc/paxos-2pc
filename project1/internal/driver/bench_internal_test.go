package driver

import (
	"testing"

	"paxosbank/internal/msg"
)

// TestBenchGeneratorHotFraction checks the workload generator: the requested
// share of the operations addresses the hot set, and every transaction type is
// produced in roughly its share of SmallBank's mix.
func TestBenchGeneratorHotFraction(t *testing.T) {
	const ops = 20000
	for _, skew := range []float64{0.5, 0.9} {
		o := BenchOptions{Accounts: 100, Hot: 10, Skew: skew, Ops: ops, Seed: 3}
		o.Defaults()
		g := newBenchGen(o)
		byType := map[string]int{}
		for i := 0; i < ops; i++ {
			byType[g.Next().Op]++
		}
		if got := g.HotFraction(); got < skew-0.02 || got > skew+0.02 {
			t.Errorf("skew %.2f: %.3f of the operations hit the hot set", skew, got)
		}
		if len(byType) != 6 {
			t.Fatalf("skew %.2f: generated %d transaction types, want 6: %v",
				skew, len(byType), byType)
		}
		if p := byType[msg.OpSendPayment]; p < ops/4-500 || p > ops/4+500 {
			t.Errorf("SendPayment share = %d of %d, want about a quarter", p, ops)
		}
		for _, op := range []string{msg.OpAmalgamate, msg.OpBalance, msg.OpDepositChecking,
			msg.OpTransactSavings, msg.OpWriteCheck} {
			if c := byType[op]; c < 2500 || c > 3500 {
				t.Errorf("%s share = %d of %d, want about 15 %%", op, c, ops)
			}
		}
	}

	// With no cold accounts every operation is hot, whatever the skew.
	o := BenchOptions{Accounts: 4, Hot: 4, Skew: 0.1, Ops: 100, Seed: 1}
	o.Defaults()
	g := newBenchGen(o)
	for i := 0; i < 100; i++ {
		g.Next()
	}
	if got := g.HotFraction(); got != 1 {
		t.Errorf("hot fraction = %.2f with every account hot, want 1", got)
	}
}
