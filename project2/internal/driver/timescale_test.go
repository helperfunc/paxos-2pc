//go:build !race

package driver

// timeScale is 1 in an ordinary build; see timescale_race_test.go for why the
// race-enabled build needs a larger one.
const timeScale = 1
