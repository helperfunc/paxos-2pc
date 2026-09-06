package hrtime

import (
	"testing"
	"time"
)

// TestResolutionBeatsTheSystemTimer is the reason this package exists: the
// clock must resolve an interval far shorter than the system timer period, so
// that a Paxos round between in-process replicas does not measure as zero.
func TestResolutionBeatsTheSystemTimer(t *testing.T) {
	// The smallest interval the clock can tell apart at all.
	start := Now()
	var d time.Duration
	for d == 0 {
		d = Since(start)
	}
	if d > 100*time.Microsecond {
		t.Errorf("smallest measurable interval is %v; the clock is too coarse "+
			"to time one consensus round", d)
	}
}

// TestSinceIsMonotonicAndScaled checks that the tick-to-duration conversion is
// right, by measuring an interval package time also measures accurately.
func TestSinceIsMonotonicAndScaled(t *testing.T) {
	wall := time.Now()
	start := Now()
	time.Sleep(50 * time.Millisecond)
	got, want := Since(start), time.Since(wall)
	if got <= 0 {
		t.Fatalf("Since = %v after a 50 ms sleep", got)
	}
	if diff := got - want; diff > 20*time.Millisecond || diff < -20*time.Millisecond {
		t.Errorf("Since = %v, time.Since = %v: the two clocks disagree by %v", got, want, diff)
	}
}
