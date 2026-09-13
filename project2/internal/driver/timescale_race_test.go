//go:build race

package driver

// timeScale stretches the protocol timers the integration tests install.
//
// The race detector instruments every memory access, and the in-process
// cluster runs all seven replicas and all ten clients inside one instrumented
// process, so the chain of ed25519 verifications behind a single consensus
// instance costs about an order of magnitude more than it does in an ordinary
// build. The timers are wall-clock, so without stretching them set 10's fifty
// concurrent transfers trip the view-change timer while the leader is still
// working through the burst, and the set reports view changes and give-ups
// that have nothing to do with the protocol. Every timer is scaled by the same
// factor, so the ratios documented in the README -- and with them the
// behaviour each set exercises -- are unchanged.
const timeScale = 4
