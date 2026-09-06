// The optimistic fast path, SBFT style.
//
// In the ordinary linear-PBFT flow the collector waits for 2f+1 = 5 matching
// PREPAREs, announces them as a PREPARE-CERTIFICATE, and every replica then
// answers with a COMMIT so that the collector can announce a COMMIT-CERTIFICATE.
// Two of those four linear hops exist only to establish that a quorum will
// still be able to find the request after a view change.
//
// If *every* replica prepared, that is already established: there is no later
// quorum of 2f+1 view-change messages that does not contain at least 2f+1-f =
// f+1 correct replicas which prepared it, and no Byzantine replica can forge a
// competing certificate in a higher view. So the collector waits a little
// longer -- fast_wait_, well under the view-change timer -- for all 3f+1 = 7
// PREPAREs, and if it gets them it announces a FULL-PREPARE-CERTIFICATE
// instead. A replica that verifies one commits directly (status C, then E) and
// sends no COMMIT at all.
//
// If the wait expires with fewer than 3f+1 the collector falls back: it sends
// the ordinary 2f+1 PREPARE-CERTIFICATE and the commit phase runs as before.
// Every Byzantine set in the supplied file falls back on its own -- a crashed
// replica sends no prepare, a dark one hides its prepare from the leader, a
// sign attacker's prepare does not verify, an equivocating leader splits the
// backups over two sequence numbers.
//
// The whole thing is off unless --fast-path asks for it, because a fallback
// costs the wait and a bonus feature may not make a plain run slower.
#include <format>

#include "common/hash.hpp"
#include "keys/keys.hpp"
#include "node/node.hpp"

namespace node {

// all_prepares_of returns every prepare the collector holds, sorted by sender.
// The map is already keyed by sender, so iterating it is that order.
std::vector<msg::PreparePtr> Node::all_prepares_of(const std::map<std::string, msg::PreparePtr>& m) {
  std::vector<msg::PreparePtr> out;
  out.reserve(m.size());
  for (const auto& [id, p] : m) out.push_back(p);
  return out;
}

// send_full_prepare_cert announces that all 3f+1 replicas prepared, and commits
// locally without a commit phase.
void Node::send_full_prepare_cert(Instance& inst) {
  auto prepares = all_prepares_of(inst.prepares);
  auto cert = std::make_shared<msg::FullPrepareCert>();
  cert->epoch = set_epoch_;
  cert->view = inst.view;
  cert->seq = inst.seq;
  cert->digest = inst.digest;
  cert->pre_prep = inst.pre_prep;
  cert->from = id_;
  if (threshold_) {
    // Under the n-of-n key: a signature that cannot exist unless every one of
    // the 3f+1 replicas contributed a share, which is exactly the claim a full
    // certificate makes, in 256 bytes.
    cert->thresh_sig = combine_full(inst.view, inst.seq, inst.digest, prepares);
    if (cert->thresh_sig.empty()) {
      // A share is missing or bad, so the fast path is not available after all;
      // fall back rather than issue nothing.
      ++stats_.fast_path_fallback;
      event(std::format("cannot combine the full certificate for seq={}; falling back", inst.seq));
      send_prepare_cert(inst);
      return;
    }
    ++stats_.thresh_certs;
  } else {
    cert->prepares = prepares;
  }
  sign_into(*cert);
  inst.cert_sent = true;
  inst.ccert_sent = true;  // there is no commit phase to run
  ++stats_.fast_path_certs;
  measure_cert(*cert);
  event(std::format("FULL-PREPARE-CERTIFICATE seq={} with all {} prepares; skipping the commit phase", inst.seq,
                    prepares.size()));
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kFullPrepareCert;
  env->from = id_;
  env->full_prepare_cert = cert;
  broadcast(env);
  apply_full_prepared(inst, std::move(prepares), cert->thresh_sig);
}

// arm_fast_path starts the collector's wait for the remaining prepares.
void Node::arm_fast_path(Instance& inst) {
  if (inst.fast_armed) return;
  inst.fast_armed = true;
  const int epoch = epoch_;
  const int view = inst.view;
  const int seq = inst.seq;
  loop_.after(fast_wait_, [this, epoch, view, seq] { fast_path_expired(epoch, view, seq); });
}

// fast_path_expired is the fallback: the wait is over and fewer than 3f+1
// prepares arrived, so the ordinary certificate goes out and the commit phase
// runs.
void Node::fast_path_expired(int epoch, int view, int seq) {
  if (epoch_ != epoch || !alive_ || view_ != view || view_changing_) return;
  auto it = log_.find(seq);
  if (it == log_.end() || it->second.cert_sent || it->second.view != view) return;
  if (static_cast<int>(it->second.prepares.size()) < msg::kQuorum) return;
  ++stats_.fast_path_fallback;
  event(std::format("fast path timed out for seq={} with {} of {} prepares; falling back to the commit phase", seq,
                    it->second.prepares.size(), msg::kN));
  send_prepare_cert(it->second);
}

// apply_full_prepared adopts a full certificate: the instance is prepared *and*
// committed, and no COMMIT is sent.
//
// Recording it as prepared is not bookkeeping, it is the safety condition. The
// entry has to appear in the P set of every VIEW-CHANGE this replica sends from
// now on, because that is how the next leader learns the request was agreed.
// Whichever form the certificate took is what travels: the 3f+1 prepares are a
// proof a quorum of 2f+1 and valid_prepare_proof accepts them unchanged, and
// the n-of-n signature says the same thing about the same instance, which is
// why valid_prepare_proof accepts the all-prepared statement's signature too.
void Node::apply_full_prepared(Instance& inst, std::vector<msg::PreparePtr> proof, msg::Sig sig) {
  if (byz_.crash) return;
  inst.proof = std::move(proof);
  inst.proof_sig = std::move(sig);
  inst.fast_path = true;
  if (inst.status < Status::kP) inst.status = Status::kP;
  if (inst.view >= inst.prepared_view) {
    inst.prepared_view = inst.view;
    inst.prepared_digest = inst.digest;
    inst.prepared_pre_prep = inst.pre_prep;
    inst.prepared_proof = inst.proof;
    inst.prepared_sig = inst.proof_sig;
  }
  // Nothing will ever send a COMMIT for this instance.
  inst.sent_commit = true;
  inst.ccert_sent = true;
  apply_committed(inst);
}

void Node::handle_full_prepare_cert(const msg::FullPrepareCertPtr& cert) {
  if (!cert) return;
  if (cert->from != msg::leader_of(cert->view)) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*cert)) {
    bad_sig("FULL-PREPARE-CERT");
    return;
  }
  if (view_changing_ || cert->view != view_) return;
  // The whole claim of a full certificate is that *every* replica prepared.
  // With threshold signatures that is the n-of-n key's signature over the
  // all-prepared statement, which cannot be produced without a share from all
  // 3f+1; without them it is 3f+1 distinct valid prepares, and anything short
  // of that is not a full certificate whatever the collector calls it.
  if (!cert->thresh_sig.empty()) {
    if (!verify_full_sig(cert->view, cert->seq, cert->digest, cert->thresh_sig)) {
      ++stats_.invalid_sigs;
      event(std::format("rejected FULL-PREPARE-CERT seq={}: the n-of-n signature does not verify", cert->seq));
      return;
    }
  } else {
    if (static_cast<int>(cert->prepares.size()) < msg::kN) {
      ++stats_.rejected;
      event(std::format("rejected FULL-PREPARE-CERT seq={}: {} prepares, want {}", cert->seq, cert->prepares.size(),
                        msg::kN));
      return;
    }
    if (!valid_prepare_proof(cert->view, cert->seq, cert->digest, cert->prepares, {})) return;
  }

  auto it = log_.find(cert->seq);
  Instance* inst = nullptr;
  if (it != log_.end() && it->second.view == cert->view && it->second.digest == cert->digest) {
    inst = &it->second;
  } else {
    if (!cert->pre_prep || !valid_pre_prepare(*cert->pre_prep) || cert->pre_prep->digest != cert->digest) {
      ++stats_.rejected;
      return;
    }
    inst = instance_for(cert->pre_prep);
    if (inst == nullptr) return;
    if (cert->pre_prep->req->type != msg::ReqType::kNoOp) add_pending(cert->pre_prep->req);
    event(std::format("adopted PRE-PREPARE seq={} from a full certificate", cert->seq));
  }
  event(std::format("FULL-PREPARE-CERTIFICATE seq={} verified; committing without a commit phase", cert->seq));
  apply_full_prepared(*inst, cert->prepares, cert->thresh_sig);
}

// path_of says which of the two ordering paths an instance took, which is the
// only externally visible difference the fast path makes to a log entry.
std::string path_of(const Instance& inst) {
  if (inst.fast_path) return "fast";
  if (inst.status >= Status::kC) return "normal";
  return "-";
}

}  // namespace node
