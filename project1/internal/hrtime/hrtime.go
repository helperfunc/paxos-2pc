// Package hrtime is a monotonic clock fine enough to time one Paxos round.
//
// It exists because time.Now is not. On Windows/amd64 the Go runtime reads the
// monotonic clock from the interrupt-time page of KUSER_SHARED_DATA, whose
// granularity is the system timer period: 15.6 ms by default, and 0.5-1 ms
// while some process on the machine has asked for a higher resolution. A round
// of Paxos between five in-process replicas takes a few hundred microseconds,
// so every interval the SmallBank benchmark measures is shorter than one tick
// and time.Since returns exactly zero - which is what made the benchmark
// report a zero wall clock, zero latencies and, because the throughput is only
// computed when the elapsed time is positive, a zero throughput.
//
// Now and Since therefore read the platform's high-resolution counter
// (QueryPerformanceCounter on Windows; time.Now itself everywhere else, where
// it is already precise), falling back to time.Now if that counter is
// unavailable. Only measurement uses this package: timers, timeouts, deadlines
// and anything that has to interoperate with time.Time keep using package
// time.
//
// A Time is only meaningful as an argument to Since, because its
// representation is platform dependent.
package hrtime
