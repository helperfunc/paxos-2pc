// The dealer's RSA key, fixed at build time.
//
// Shoup's scheme needs *safe* primes -- p = 2p'+1 with p' prime -- so that the
// subgroup of squares modulo N = pq is cyclic of order p'q' and the Lagrange
// interpolation in the exponent goes through. Searching for a 1024-bit pair
// costs minutes, which is far too long to pay in the driver and seven replica
// processes at every start-up.
//
// So the pair was found once, offline, and is compiled in. It is the same pair
// the Go implementation this port follows uses, so a certificate made by one
// verifies against the other. That is the same shortcut src/keys takes for the
// ed25519 identities and it has the same consequence, stated plainly: **the
// factorisation of this modulus is in the source tree, so the private exponent
// is public and the scheme as deployed here provides no secrecy whatever.** It
// is a simulation of a trusted dealer, not a deployment of one. A real system
// would run distributed key generation, or use a dealer that is destroyed
// afterwards, and would never ship p and q.
#pragma once

namespace tsig {

inline constexpr const char* kDealerPHex =
    "fec09bd0b095ae31d0ea3b2694f62688b150ed63aa78945123567da366c24de0019e31b3002fe4f0bdfa7a07679a5a4ec91aa7e31996b71"
    "41a8f47c69a4e7300f3201be887baa3aa5bc0049a93a8a5e37d30ef81d621b0ebe6944368a8d5b3957ac3dd9c6a81d76eab29bd1665c9f7"
    "f10fa16f9c7dd1de74051d75560178652b";

inline constexpr const char* kDealerQHex =
    "e0d5518d573881cc097935f32029c098339a1366232779d2b02e0300c1d771a00b535cc770bfc7ca141607d50abf83c63f1d0493a292e5c"
    "a089db5cdb5ba0ec3f8ddf073117a2c3aff43f7c4376bcac5d0676795ce833b0b1f125eb3d2f0b3d5e662d513c015289763d047b78672b9"
    "78472d862992f7e275bbcfedad24da3a1f";

}  // namespace tsig
