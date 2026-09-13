// Recovery for a fast decision whose full certificate reached only one replica.
// Every voter retains its own latest vote; VC.P remains quorum-backed evidence.
#include <algorithm>
#include <set>

#include "keys/keys.hpp"
#include "node/node.hpp"
#include "tsig/tsig.hpp"

namespace node {

void Node::retain_fast_vote(Instance& inst, const msg::PreparePtr& vote) {
  if (fast_wait_.count() <= 0 || !inst.pre_prep || !vote || vote->from != id_) return;
  const auto& pp = inst.pre_prep;
  if (vote->epoch != set_epoch_ || vote->epoch != pp->epoch || vote->view != pp->view ||
      vote->seq != pp->seq || vote->digest != pp->digest) return;
  if (inst.fast_vote && vote->view <= inst.fast_vote->view) return;
  // Preserve the metadata independently of the live slot's next re-proposal.
  inst.fast_vote = std::make_shared<const msg::Prepare>(*vote);
  inst.fast_pre_prep = std::make_shared<const msg::PrePrepare>(*pp);
}

std::vector<msg::FastPrepared> Node::fast_prepared_set(int min_s) const {
  std::vector<msg::FastPrepared> out;
  if (fast_wait_.count() <= 0) return out;
  for (const auto& [seq, inst] : log_) {
    if (seq > min_s && inst.fast_vote && inst.fast_pre_prep) {
      out.push_back(msg::FastPrepared{inst.fast_pre_prep, inst.fast_vote});
    }
  }
  return out;
}

bool Node::valid_fast_prepared_set(const msg::ViewChange& vc) {
  if (vc.fast_p.empty()) return true;
  const auto reject = [this] {
    ++stats_.rejected;
    return false;
  };
  if (fast_wait_.count() <= 0 || vc.epoch != set_epoch_ || !msg::is_replica(vc.from)) return reject();
  std::set<int> seen;
  for (const auto& entry : vc.fast_p) {
    if (!entry.pre_prep || !entry.vote) return reject();
    const auto& pp = *entry.pre_prep;
    const auto& vote = *entry.vote;
    if (vote.from != vc.from || vote.epoch != set_epoch_ || vote.view <= 0 || vote.view >= vc.new_view ||
        vote.seq <= vc.min_s || vote.seq <= 0 || !seen.insert(vote.seq).second ||
        pp.epoch != vote.epoch || pp.view != vote.view || pp.seq != vote.seq || pp.digest != vote.digest) {
      return reject();
    }
    if (!valid_pre_prepare(pp)) return false;
    if (threshold_) {
      // A collector may defer share verification until combination; recovery
      // cannot, because each individual report contributes to the fast score.
      if (!vote.f_share || vote.f_share->index != msg::party_index(vc.from)) return reject();
      const auto group = tsig::full_key();
      if (!group || !(*group)->verify_share(
                        msg::all_prepared_statement(vote.epoch, vote.view, vote.seq, vote.digest),
                        *vote.f_share)) return reject();
    } else if (!keys::check(vote)) {
      return reject();
    }
  }
  return true;
}

void Node::merge_fast_candidates(const std::vector<msg::ViewChangePtr>& v, std::map<int, msg::Prepared>& best) {
  std::map<int, std::map<std::string, std::vector<const msg::FastPrepared*>>> groups;
  std::set<std::string> seen_senders;
  for (const auto& vc : v) {
    if (!vc || !seen_senders.insert(vc->from).second) continue;
    std::set<int> seen_seqs;
    for (const auto& entry : vc->fast_p) {
      if (!entry.pre_prep || !entry.vote || entry.vote->from != vc->from ||
          !seen_seqs.insert(entry.vote->seq).second) continue;
      groups[entry.vote->seq][entry.vote->digest].push_back(&entry);
    }
  }
  for (auto& [seq, digests] : groups) {
    msg::Prepared fast;
    bool qualified = false;
    for (auto& [digest, entries] : digests) {
      if (entries.size() < static_cast<std::size_t>(msg::kWeakQuorum)) continue;
      std::sort(entries.begin(), entries.end(), [](const auto* a, const auto* b) {
        if (a->vote->view != b->vote->view) return a->vote->view > b->vote->view;
        return a->vote->from < b->vote->from;
      });
      // Matching votes can span views; requiring an identical view would lose
      // a decision as honest replicas successively replace their retained vote.
      const int score = entries[static_cast<std::size_t>(msg::kWeakQuorum - 1)]->vote->view;
      if (!qualified || score > fast.view || (score == fast.view && digest < fast.digest)) {
        fast.seq = seq;
        fast.view = score;
        fast.digest = digest;
        fast.pre_prep = entries.front()->pre_prep;
        qualified = true;
      }
    }
    const auto ordinary = best.find(seq);
    // This Prepared-shaped record is selection metadata only, never a VC.P
    // certificate. Ordinary prepared evidence wins when the scores are equal.
    if (qualified && (ordinary == best.end() || fast.view > ordinary->second.view)) {
      best[seq] = std::move(fast);
    }
  }
}

}  // namespace node
