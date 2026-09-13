// Threshold signatures, the specification's second bonus part.
//
// With --threshold-signatures on, a PREPARE no longer carries this replica's
// ed25519 signature. It carries two *shares* of Shoup's threshold RSA scheme
// (src/tsig): one under the 2f+1 key over the statement the vote makes -- "I am
// prepared for (seq, digest) in (epoch, view)" -- and one under the n-of-n key
// the fast path needs, over the corresponding all-prepared statement. A COMMIT
// carries the quorum share alone.
//
// The collector then combines 2f+1 shares into a single ordinary RSA signature
// and puts *that* in the certificate instead of the 2f+1 individual votes, so
// the certificate is 256 bytes of authentication whatever the quorum size, and
// verifying it is one exponentiation with the small public exponent rather than
// 2f+1 ed25519 verifications. That is what the specification means by "the
// collector message size becomes constant".
//
// The ed25519 key is untouched and still signs everything else: requests,
// pre-prepares, the certificates' own envelopes, replies, view-changes,
// new-views, checkpoints and state transfers. Only the two vote messages and
// the proofs inside certificates change.
#include <format>

#include "common/codec.hpp"
#include "keys/keys.hpp"
#include "node/node.hpp"
#include "tsig/tsig.hpp"

namespace node {

// party is this replica's threshold-signature party index.
int Node::party() const { return msg::party_index(id_); }

// prepare_shares produces this replica's two shares of a prepare statement. A
// sign-attacking replica corrupts them, exactly as it corrupts an ed25519
// signature: the share keeps its shape and its party index, so the failure
// surfaces at its correctness proof and the collector can drop that one share.
std::pair<tsig::SharePtr, tsig::SharePtr> Node::prepare_shares(int view, int seq, const std::string& digest) {
  auto q = tsig::quorum_key();
  if (!q) {
    event(std::format("threshold signatures unavailable: {}", q.error()));
    return {};
  }
  auto qs = tsig::sign(**q, party(), msg::prepared_statement(set_epoch_, view, seq, digest));
  if (!qs) {
    event(std::format("cannot sign the quorum share for seq={}", seq));
    return {};
  }
  std::optional<tsig::Share> fs;
  if (fast_wait_.count() > 0) {
    auto f = tsig::full_key();
    if (f) fs = tsig::sign(**f, party(), msg::all_prepared_statement(set_epoch_, view, seq, digest));
  }
  if (byz_.sign) {
    qs = tsig::corrupt(*qs);
    if (fs) fs = tsig::corrupt(*fs);
  }
  return {std::make_shared<const tsig::Share>(std::move(*qs)),
          fs ? std::make_shared<const tsig::Share>(std::move(*fs)) : nullptr};
}

// commit_share produces this replica's share of a commit statement.
tsig::SharePtr Node::commit_share(int view, int seq, const std::string& digest) {
  auto q = tsig::quorum_key();
  if (!q) return nullptr;
  auto sh = tsig::sign(**q, party(), msg::committed_statement(set_epoch_, view, seq, digest));
  if (!sh) return nullptr;
  if (byz_.sign) sh = tsig::corrupt(*sh);
  return std::make_shared<const tsig::Share>(std::move(*sh));
}

namespace {

// share_set collects the quorum or full shares of a set of prepares.
std::vector<tsig::Share> share_set(const std::vector<msg::PreparePtr>& prepares, bool full) {
  std::vector<tsig::Share> out;
  out.reserve(prepares.size());
  for (const auto& pr : prepares) {
    if (!pr) continue;
    const tsig::SharePtr& sh = full ? pr->f_share : pr->q_share;
    if (sh) out.push_back(*sh);
  }
  return out;
}

}  // namespace

msg::Sig Node::combine(const tsig::Group& g, const std::vector<std::uint8_t>& stmt,
                       const std::vector<tsig::Share>& shares, int seq) {
  auto res = tsig::combine_valid(g, stmt, shares);
  if (!res) {
    event(std::format("cannot combine the shares for seq={}: {}", seq, res.error()));
    return {};
  }
  if (res->dropped > 0) {
    stats_.bad_shares += res->dropped;
    event(std::format("dropped {} invalid signature share(s) for seq={}", res->dropped, seq));
  }
  return res->sig;
}

// combine_prepared combines the quorum shares of the given prepares into one
// signature over the prepare statement.
msg::Sig Node::combine_prepared(int view, int seq, const std::string& digest,
                                const std::vector<msg::PreparePtr>& prepares) {
  auto g = tsig::quorum_key();
  if (!g) return {};
  return combine(**g, msg::prepared_statement(set_epoch_, view, seq, digest), share_set(prepares, false), seq);
}

// combine_full combines the n-of-n shares of all 3f+1 prepares. It fails unless
// every one of them is present and valid, which is the point.
msg::Sig Node::combine_full(int view, int seq, const std::string& digest,
                            const std::vector<msg::PreparePtr>& prepares) {
  auto g = tsig::full_key();
  if (!g) return {};
  return combine(**g, msg::all_prepared_statement(set_epoch_, view, seq, digest), share_set(prepares, true), seq);
}

// combine_committed combines the quorum shares of the given commits.
msg::Sig Node::combine_committed(int view, int seq, const std::string& digest,
                                 const std::vector<msg::CommitPtr>& commits) {
  auto g = tsig::quorum_key();
  if (!g) return {};
  std::vector<tsig::Share> shares;
  shares.reserve(commits.size());
  for (const auto& cm : commits)
    if (cm && cm->q_share) shares.push_back(*cm->q_share);
  return combine(**g, msg::committed_statement(set_epoch_, view, seq, digest), shares, seq);
}

// verify_prepared_sig checks a combined prepare signature against the quorum
// group's public key. One exponentiation with the small public exponent, and it
// stands in for 2f+1 individual verifications.
bool Node::verify_prepared_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const {
  auto g = tsig::quorum_key();
  if (!g || sig.empty()) return false;
  return (*g)->verify(msg::prepared_statement(set_epoch_, view, seq, digest), sig);
}

// verify_full_sig checks a combined signature under the n-of-n key, which is
// the fast path's whole safety condition: it cannot have been produced without
// a share from every replica.
bool Node::verify_full_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const {
  auto g = tsig::full_key();
  if (!g || sig.empty()) return false;
  return (*g)->verify(msg::all_prepared_statement(set_epoch_, view, seq, digest), sig);
}

// verify_committed_sig checks a combined commit signature.
bool Node::verify_committed_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const {
  auto g = tsig::quorum_key();
  if (!g || sig.empty()) return false;
  return (*g)->verify(msg::committed_statement(set_epoch_, view, seq, digest), sig);
}

// valid_prepare_vote authenticates one PREPARE. With threshold signatures on
// the vote carries no ed25519 signature: what binds it to its sender is the
// share's own correctness proof, which the collector does not pay for here.
// Verifying a proof costs an exponentiation with a full-width exponent, and the
// collector would pay it for every vote of every instance; instead it combines
// optimistically and only falls back to the proofs when the combined signature
// does not verify (tsig::combine_valid). A share that is nonsense therefore
// costs one failed combination, not one failed run.
bool Node::valid_prepare_vote(const msg::Prepare& pr) {
  if (!msg::is_replica(pr.from)) return false;
  if (!threshold_) {
    if (!keys::check(pr)) {
      bad_sig("PREPARE");
      return false;
    }
    return true;
  }
  if (!pr.q_share || pr.q_share->index != msg::party_index(pr.from)) {
    ++stats_.rejected;
    event(std::format("rejected PREPARE from {}: no share, or it claims another party", pr.from));
    return false;
  }
  return true;
}

// valid_commit_vote is the same for a COMMIT.
bool Node::valid_commit_vote(const msg::Commit& cm) {
  if (!msg::is_replica(cm.from)) return false;
  if (!threshold_) {
    if (!keys::check(cm)) {
      bad_sig("COMMIT");
      return false;
    }
    return true;
  }
  if (!cm.q_share || cm.q_share->index != msg::party_index(cm.from)) {
    ++stats_.rejected;
    event(std::format("rejected COMMIT from {}: no share, or it claims another party", cm.from));
    return false;
  }
  return true;
}

// measure_cert records the encoded size of a certificate this replica issued,
// so that the two authentication schemes can be compared on the wire rather
// than on paper. PrintLog reports the average. The size is the real wire size:
// it is what the codec in src/msg would put on the socket.
template <class M>
void Node::measure_cert(const M& cert) {
  common::Writer w;
  msg::encode(w, cert);
  stats_.cert_bytes_sum += static_cast<int>(w.size());
  ++stats_.cert_count;
}

template void Node::measure_cert<msg::PrepareCert>(const msg::PrepareCert&);
template void Node::measure_cert<msg::FullPrepareCert>(const msg::FullPrepareCert&);
template void Node::measure_cert<msg::CommitCert>(const msg::CommitCert&);

}  // namespace node
