package driver_test

import (
	"strings"
	"testing"

	"paxosbank/internal/driver"
	"paxosbank/internal/msg"
)

// sbSum adds up every SmallBank key of a datastore: the accounts and the
// reserve. Every SmallBank transaction is a transfer between those keys, so
// the sum is zero before and after any run.
func sbSum(db map[string]int) (sum int, keys int) {
	for k, v := range db {
		if k == msg.ReserveKey || strings.HasPrefix(k, "sb") {
			sum += v
			keys++
		}
	}
	return sum, keys
}

// TestBenchConservesMoney runs a short SmallBank benchmark through the real
// consensus path and checks that it moved money about without creating or
// destroying any, and without touching the ten banking clients.
func TestBenchConservesMoney(t *testing.T) {
	h := newHarness(t)
	res, err := h.runner.Bench(driver.BenchOptions{
		Accounts: 8, Hot: 2, Skew: 0.8, Ops: 60, Concurrency: 4, Initial: 100, Seed: 7,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.runner.PrintBench(res)

	if res.Ops != 60 {
		t.Fatalf("submitted %d operations, want 60", res.Ops)
	}
	if res.Committed == 0 {
		t.Fatalf("nothing committed: %+v", res)
	}
	if res.NoReply != 0 {
		t.Errorf("%d operations got no reply at all", res.NoReply)
	}
	if res.Elapsed <= 0 || res.Throughput <= 0 {
		t.Errorf("wall %v, throughput = %v", res.Elapsed, res.Throughput)
	}
	// Every one of these is a fraction of a millisecond in process, which is
	// exactly what the coarse system clock used to report as zero.
	if res.Mean <= 0 || res.Median <= 0 || res.P99 <= 0 {
		t.Errorf("latencies = mean %v median %v p99 %v", res.Mean, res.Median, res.P99)
	}
	if res.Median > res.Elapsed {
		t.Errorf("median latency %v exceeds the whole run's %v", res.Median, res.Elapsed)
	}
	if got := len(res.ByType); got != 6 {
		t.Errorf("the workload used %d transaction types, want all 6: %v", got, res.ByType)
	}

	for _, id := range nodeIDs {
		db, err := h.cluster.DB(id)
		if err != nil {
			t.Fatalf("DB(%s): %v", id, err)
		}
		sum, keys := sbSum(db)
		if sum != 0 {
			t.Errorf("%s: the SmallBank keys sum to %d, want 0", id, sum)
		}
		if keys == 0 {
			t.Errorf("%s: the benchmark wrote no SmallBank keys", id)
		}
		total := 0
		for _, c := range clients {
			total += db[c]
			if db[c] != 10 {
				t.Errorf("%s: the benchmark moved client %s to %d", id, c, db[c])
			}
		}
		if total != 100 {
			t.Errorf("%s: the ten clients hold %d, want 100", id, total)
		}
	}
}
