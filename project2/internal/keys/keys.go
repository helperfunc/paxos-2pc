// Package keys implements the simulated public key infrastructure used by the
// project. Every replica and client owns an ed25519 key pair derived
// deterministically from its identity, so that any process can compute any
// other participant's public key without a key distribution round.
//
// In a real deployment the key pairs would be generated independently and the
// public keys distributed during system initialisation; the derivation below
// stands in for that step so the seven replica processes and the client
// process can be started in any order.
package keys

import (
	"crypto/ed25519"
	"crypto/sha256"
	"slices"
	"sync"

	"pbftbank/internal/msg"
)

const derivationPrefix = "pbftbank:"

var (
	mu    sync.RWMutex
	cache = map[string]ed25519.PrivateKey{}
)

// Private returns the ed25519 private key of the given identity.
func Private(id string) ed25519.PrivateKey {
	mu.RLock()
	k, ok := cache[id]
	mu.RUnlock()
	if ok {
		return k
	}
	seed := sha256.Sum256([]byte(derivationPrefix + id))
	k = ed25519.NewKeyFromSeed(seed[:])
	mu.Lock()
	cache[id] = k
	mu.Unlock()
	return k
}

// Public returns the ed25519 public key of the given identity.
func Public(id string) ed25519.PublicKey {
	return Private(id).Public().(ed25519.PublicKey)
}

// Sign signs the canonical encoding of m with the signer's key.
func Sign(m msg.Signable) []byte {
	return ed25519.Sign(Private(m.Signer()), m.SignBytes())
}

// SignAs signs the canonical encoding of m with id's key. It is used when a
// replica must sign on behalf of the identity recorded in the message.
func SignAs(id string, m msg.Signable) []byte {
	return ed25519.Sign(Private(id), m.SignBytes())
}

// Verify checks the signature carried by m against a registered replica or
// client key. Deriving a key for a test identity does not register that identity.
func Verify(m msg.Signable, sig []byte) bool {
	signer := m.Signer()
	if !msg.IsReplica(signer) && !slices.Contains(msg.ClientIDs(), signer) {
		return false
	}
	if len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(Public(signer), m.SignBytes(), sig)
}

// Corrupt returns a signature that will not verify. It models the invalid
// signature attack by flipping one bit of a correct signature, which keeps the
// length valid so that the failure surfaces as a verification error rather
// than a decoding error.
func Corrupt(sig []byte) []byte {
	bad := make([]byte, len(sig))
	copy(bad, sig)
	if len(bad) > 0 {
		bad[0] ^= 0x01
	}
	return bad
}
