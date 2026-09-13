//go:build !windows

package hrtime

import "time"

// Everywhere but Windows the runtime's own monotonic clock is already
// nanosecond-grade, so this is time.Now under another name.

// Time is one reading of the clock.
type Time struct{ t time.Time }

// Now reads the clock.
func Now() Time { return Time{time.Now()} }

// Since returns how long has passed since t.
func Since(t Time) time.Duration { return time.Since(t.t) }
