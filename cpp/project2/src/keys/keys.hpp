// The simulated public key infrastructure.
//
// Every replica and client owns an ed25519 key pair derived deterministically
// from its identity:
//
//     seed = first 32 bytes of SHA-512("pbftbank:" + identity)
//     key  = crypto_ed25519_key_pair(seed)
//
// Any process can therefore compute any other participant's public key without
// a key-distribution round, which is what lets the seven replica processes and
// the client process start in any order.
//
// **This stands in for system initialisation.** In a real deployment each
// participant would generate its own key pair and only the public keys would be
// distributed, signed by an authority, before the system starts; nothing else
// in the code would change, because the protocol only ever asks this module for
// "the public key of n3" and "a signature by me".
#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace keys {

using Sig = std::vector<std::uint8_t>;

inline constexpr std::size_t kSigSize = 64;

// sign_as signs body with id's private key.
Sig sign_as(const std::string& id, std::span<const std::uint8_t> body);

// verify checks sig against the public key of signer. An unknown or empty
// signer, or a signature of the wrong length, verifies as false.
bool verify(const std::string& signer, std::span<const std::uint8_t> body, std::span<const std::uint8_t> sig);

// sign signs a message with the key of the identity named inside it.
template <class M>
Sig sign(const M& m) {
  return sign_as(m.signer(), m.sign_bytes());
}

// check verifies the signature a message carries against the identity named
// inside it.
template <class M>
bool check(const M& m) {
  return verify(m.signer(), m.sign_bytes(), m.sig);
}

// corrupt returns a signature that will not verify. It models the invalid
// signature attack by flipping one bit of a correct signature, which keeps the
// length valid so the failure surfaces as a verification error at the
// recipient rather than a decoding error.
Sig corrupt(Sig sig);

// public_key exposes a participant's public key; used by the key derivation
// tests.
std::array<std::uint8_t, 32> public_key(const std::string& id);

}  // namespace keys
