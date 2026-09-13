#include "node/node.hpp"

#include <algorithm>
#include <cstdint>

namespace node {

bool Node::in_live_window(int seq) const {
  if (checkpointing() && seq <= chk_.stable_seq) return false;
  // Existing slots retain late acknowledgements; certified recovery slots may
  // be ahead of a lagging replica or already executed on a helping replica.
  const auto it = log_.find(seq);
  if (it != log_.end() && it->second.view == view_) return true;
  if (recovery_slots_.contains(seq)) return true;
  const int low = checkpointing() ? chk_.stable_seq : last_exec_;
  const std::int64_t width = checkpointing()
      ? std::max<std::int64_t>(kSequenceWindow, 2LL * chk_.period) : kSequenceWindow;
  return seq > low && static_cast<std::int64_t>(seq) - low <= width;
}

void Node::assign_pending() {
  if (!alive_ || view_changing_ || !is_leader()) return;
  const auto order = pending_order_;
  for (const auto& d : order) {
    const auto it = pending_.find(d);
    if (it != pending_.end()) leader_assign(it->second);
  }
}

std::chrono::milliseconds backed_off_timeout(std::chrono::milliseconds base, int rounds) {
  using Millis = std::chrono::milliseconds;
  if (base.count() <= 0) base = Millis{1};
  for (int i = 0; i < rounds; ++i) {
    if (base > Millis::max() / 2) return Millis::max();
    base *= 2;
  }
  return base;
}

}  // namespace node
