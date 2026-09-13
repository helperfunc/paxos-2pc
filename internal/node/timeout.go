package node

import "time"

// Only the representation limits exponential backoff; an arbitrary seconds
// cap would assume a network-delay bound that PBFT does not assume.
func backedOffTimeout(base time.Duration, rounds int) time.Duration {
	const largest = time.Duration(1<<63 - 1)
	if base <= 0 {
		base = time.Millisecond
	}
	for i := 0; i < rounds; i++ {
		if base > largest/2 {
			return largest
		}
		base *= 2
	}
	return base
}
