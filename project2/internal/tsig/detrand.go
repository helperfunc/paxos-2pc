package tsig

import (
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math/big"
)

// detRand is a deterministic bit source: SHA-256 in counter mode over a fixed
// label. Every process that deals derives the same key from the same label,
// which is what lets the seven replica processes and the driver agree on a
// threshold key without a distribution round -- the same shortcut, and the same
// caveat, as the ed25519 derivation in internal/keys.
//
// It is emphatically not a source of secrecy. See the package comment. Only the
// *dealer* uses it; the nonce inside a share's correctness proof comes from
// crypto/rand, because there a repeated value across two different messages
// would leak the share itself.
type detRand struct {
	label   string
	counter uint64
	buf     []byte
}

func newDetRand(label string) *detRand { return &detRand{label: label} }

// Read implements io.Reader. It never fails and never returns short.
func (d *detRand) Read(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		if len(d.buf) == 0 {
			h := sha256.New()
			h.Write([]byte(d.label))
			var c [8]byte
			binary.BigEndian.PutUint64(c[:], d.counter)
			h.Write(c[:])
			d.counter++
			d.buf = h.Sum(nil)
		}
		k := copy(p, d.buf)
		d.buf = d.buf[k:]
		p = p[k:]
	}
	return n, nil
}

// randBits reads an integer of at most n bits from src.
func randBits(src io.Reader, n int) *big.Int {
	b := make([]byte, (n+7)/8)
	if _, err := io.ReadFull(src, b); err != nil {
		// Neither source used here can fail: crypto/rand panics on failure in
		// practice and detRand cannot fail at all. Falling back to whatever was
		// read keeps this function total.
		_ = err
	}
	// Clear the bits above n so the value really is n bits wide.
	if excess := len(b)*8 - n; excess > 0 {
		b[0] &= byte(0xff >> uint(excess))
	}
	return new(big.Int).SetBytes(b)
}

// randInt returns a value in [0, max). The modulo bias is negligible because
// the sample is 64 bits wider than max.
func randInt(src io.Reader, max *big.Int) *big.Int {
	v := randBits(src, max.BitLen()+64)
	return v.Mod(v, max)
}
