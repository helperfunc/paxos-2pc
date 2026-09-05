// Hashing helpers built on monocypher's SHA-512.
//
// The Go implementation this is a port of used SHA-256 both for the request
// digest and for the key derivation seed. Monocypher does not ship SHA-256, so
// the port uses the first 32 bytes of SHA-512 instead. Nothing in the protocol
// depends on which hash it is: the digest is only ever compared with other
// digests computed the same way, and the seed only has to be a deterministic
// 32 byte function of the identity. Both sides of every comparison are this
// code, so the substitution is invisible.
#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace common {

// sha512 hashes the message.
std::array<std::uint8_t, 64> sha512(std::span<const std::uint8_t> msg);

// hash32 is the first 32 bytes of SHA-512, the project's stand-in for SHA-256.
std::array<std::uint8_t, 32> hash32(std::span<const std::uint8_t> msg);

// hash32 of a string.
std::array<std::uint8_t, 32> hash32(std::string_view msg);

// hex renders bytes in lower case hexadecimal.
std::string hex(std::span<const std::uint8_t> b);

// digest_hex is hex(hash32(msg)): the request identity used by the protocol.
std::string digest_hex(std::span<const std::uint8_t> msg);

// short_digest abbreviates a digest for human readable output.
std::string short_digest(std::string_view d);

}  // namespace common
