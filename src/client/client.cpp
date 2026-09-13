#include "client/client.hpp"

#include <algorithm>
#include <format>
#include <print>
#include <utility>

#include "keys/keys.hpp"

namespace client {

std::string Outcome::str() const {
  const std::string what = req ? req->str() : std::string("<none>");
  const std::string who = req ? req->client : std::string("-");
  if (skipped) return std::format("{:<14} {:<8} SKIPPED ({})", what, who, gave_up);
  if (!ok) {
    if (gave_up.empty()) return std::format("{:<14} {:<8} NO REPLY after {} attempt(s)", what, who, attempts);
    return std::format("{:<14} {:<8} NO REPLY after {} attempt(s) ({})", what, who, attempts, gave_up);
  }
  return std::format("{:<14} {:<8} {:<28} balance({})={:<3} view={} replies={} attempts={} {} ({:.1f}ms)", what, who,
                     result, req ? req->sender : std::string("-"), balance, view, replies, attempts, read_path,
                     std::chrono::duration<double, std::milli>(latency).count());
}

Hub::Hub(transport::TransportPtr tr, Millis timeout, int min_attempts)
    : tr_(std::move(tr)),
      timeout_(timeout),
      min_attempts_(min_attempts),
      stall_window_(timeout * kDefaultStallWindowPeriods),
      max_attempts_(kDefaultMaxAttempts),
      last_reply_(common::Loop::Clock::now()) {
  for (const auto& c : msg::client_ids()) clients_[c] = ClientState{c, 0, 1, std::nullopt, ""};
}

Hub::~Hub() { stop(); }

void Hub::start() {
  loop_.start();
  tr_->set_sink([this](msg::EnvelopePtr env) {
    loop_.post([this, env = std::move(env)] {
      if (env) deliver(env);
    });
  });
}

void Hub::stop() {
  loop_.call([&] {
    ++epoch_;
    abandon("the client hub was stopped");
  });
  tr_->set_sink({});
  loop_.stop();
}

void Hub::reset(int set_epoch, bool verbose) {
  loop_.call([&] {
    ++epoch_;
    set_epoch_ = set_epoch;
    // The silence this set is measured against starts now, not at whatever the
    // previous set last heard.
    last_reply_ = common::Loop::Clock::now();
    if (seg_.active) abandon("the client hub was reset");
    for (auto& [id, c] : clients_) {
      c.ts = 0;
      c.view = 1;
      c.cur.reset();
      c.halted.clear();
    }
    verbose_ = verbose;
  });
}

void Hub::set_timings(Millis timeout, int min_attempts, Millis stall_window, int max_attempts) {
  loop_.call([&] {
    timeout_ = timeout;
    min_attempts_ = min_attempts;
    stall_window_ = stall_window;
    if (stall_window_.count() <= 0) stall_window_ = timeout * kDefaultStallWindowPeriods;
    max_attempts_ = max_attempts;
    if (max_attempts_ <= 0) max_attempts_ = kDefaultMaxAttempts;
  });
}

std::string Hub::read_path(const Inflight& fl) {
  if (!fl.req || !msg::is_read_only(fl.req->type)) return "consensus";
  if (fl.fell_back) return "read-only -> consensus";
  return "read-only";
}

std::vector<Outcome> Hub::run_segment(std::vector<Row> rows, Millis stagger, Millis deadline,
                                    std::optional<std::uint64_t> generation) {
  if (rows.empty()) return {};
  const auto expected_generation = generation.value_or(epoch_.load());
  const auto until = common::Loop::Clock::now() + deadline;
  std::uint64_t segment_id = 0;
  std::promise<std::vector<Outcome>> rejected;
  std::future<std::vector<Outcome>> fut;
  loop_.call([&] {
    if (epoch_ != expected_generation || seg_.active) {
      std::vector<Outcome> out;
      const std::string why = epoch_ != expected_generation ? "submission belongs to an earlier reset"
                                                           : "another segment is still awaiting replies";
      for (const auto& row : rows) out.push_back(skipped_row(row, why));
      fut = rejected.get_future();
      rejected.set_value(std::move(out));
      return;
    }
    seg_ = Segment{};
    segment_id = seg_.id = ++next_segment_;
    seg_.deadline = until;
    seg_.rows = std::move(rows);
    seg_.outcomes.assign(seg_.rows.size(), Outcome{});
    seg_.remaining = seg_.rows.size();
    seg_.active = true;
    std::vector<std::string> order;
    for (std::size_t i = 0; i < seg_.rows.size(); ++i) {
      const std::string& id = seg_.rows[i].client_id();
      if (seg_.queued.find(id) == seg_.queued.end()) order.push_back(id);
      seg_.queued[id].push_back(i);
    }
    fut = seg_.done.get_future();
    const auto epoch = epoch_.load();
    // Establish every client's stagger origin before any request construction,
    // signing or send can delay the loop.
    const auto origin = common::Loop::Clock::now();
    const auto room = std::chrono::duration_cast<Millis>(common::Loop::Clock::time_point::max() - origin);
    for (const auto& id : order) {
      if (!seg_.active) break;
      // The client's first request is staggered by its position in the file so
      // that the leader's arrival order matches the order written there. Later
      // requests of the same client follow its previous reply immediately,
      // which is what a closed-loop client does.
      const std::size_t first = seg_.queued[id].front();
      const auto index = seg_.rows[first].index;
      const auto wait = index > 0 && stagger.count() > room.count() / index ? room : stagger * index;
      const auto when = wait >= room ? common::Loop::Clock::time_point::max() : origin + wait;
      const auto ci = clients_.find(id);
      if (common::Loop::Clock::now() >= until || ci == clients_.end() || !ci->second.halted.empty() ||
          wait.count() <= 0) {
        begin_row(id);
      } else {
        seg_.starts[id] = loop_.at(when, [this, id, epoch, segment_id] {
          if (epoch_ != epoch || !seg_.active || seg_.id != segment_id) return;
          seg_.starts.erase(id);
          begin_row(id);
        });
      }
    }
  });

  if (fut.wait_until(until) != std::future_status::ready) {
    loop_.call([&] {
      if (seg_.active && seg_.id == segment_id) abandon("set deadline reached");
    });
  }
  return fut.get();
}

void Hub::begin_row(const std::string& id) {
  if (!seg_.active) return;
  if (common::Loop::Clock::now() >= seg_.deadline) {
    abandon("set deadline reached");
    return;
  }
  auto ci = clients_.find(id);
  if (ci == clients_.end()) {
    skip_queued(id, "unknown client");
    return;
  }
  ClientState& c = ci->second;
  if (c.cur) return;
  if (!c.halted.empty()) {
    skip_queued(id, "previous request has no reply: " + c.halted);
    return;
  }
  auto qi = seg_.queued.find(id);
  if (qi == seg_.queued.end() || qi->second.empty()) return;
  const auto start = common::Loop::Clock::now();
  const std::size_t pos = qi->second.front();
  qi->second.pop_front();
  const Row& row = seg_.rows[pos];

  ++c.ts;
  auto req = std::make_shared<msg::Request>();
  req->epoch = set_epoch_;
  req->client = id;
  req->type = row.type;
  req->sender = row.sender;
  req->receiver = row.receiver;
  req->amount = row.amount;
  req->timestamp = c.ts;
  req->sig = keys::sign_as(id, req->sign_bytes());
  req->seal();

  Inflight fl;
  fl.req = req;
  fl.read_only = msg::is_read_only(row.type);
  fl.attempts = 1;  // the dispatch below is the first attempt
  fl.start = start;
  fl.row = pos;
  c.cur = std::move(fl);
  dispatch(c, *c.cur);
  arm(c, *c.cur);
}

void Hub::dispatch(ClientState& c, Inflight& fl) {
  auto make = [&](msg::Kind kind) {
    auto env = std::make_shared<msg::Envelope>();
    env->kind = kind;
    env->from = msg::kClientEndpoint;
    env->request = fl.req;
    return env;
  };
  if (fl.read_only) {
    // Read-only requests are multicast to every replica.
    for (const auto& n : msg::node_ids()) tr_->send(n, make(msg::Kind::kReadRequest));
    return;
  }
  if (fl.attempts <= 1 && !fl.fell_back) {
    // First attempt of a read-write request goes to the believed leader.
    tr_->send(msg::leader_of(c.view), make(msg::Kind::kRequest));
    return;
  }
  // After a timeout the client broadcasts to all replicas.
  for (const auto& n : msg::node_ids()) tr_->send(n, make(msg::Kind::kRequest));
}

void Hub::arm(ClientState& c, Inflight& fl) {
  ++fl.gen;
  const int gen = fl.gen;
  const auto epoch = epoch_.load();
  const std::string id = c.id;
  fl.timer_armed = true;
  fl.timer = loop_.after(timeout_, [this, id, gen, epoch] { on_timeout(id, gen, epoch); });
}

void Hub::on_timeout(const std::string& id, int gen, std::uint64_t epoch) {
  if (epoch_ != epoch) return;
  auto ci = clients_.find(id);
  if (ci == clients_.end()) return;
  ClientState& c = ci->second;
  if (!c.cur || c.cur->gen != gen) return;
  Inflight& fl = *c.cur;
  fl.timer_armed = false;
  if (common::Loop::Clock::now() >= seg_.deadline) {
    abandon("set deadline reached");
    return;
  }
  if (fl.read_only) {
    // Could not gather 2f+1 matching replies: retransmit as an ordinary
    // read-write request that goes through consensus. The read-only multicast
    // counted as an attempt and stays counted - this is the same request
    // continuing on a different path, not a new one with a fresh budget.
    fl.read_only = false;
    fl.fell_back = true;
    fl.replies.clear();
    ++fl.attempts;
    if (verbose_)
      std::println("[client {}] read-only path timed out; retrying through consensus (attempt {})", id, fl.attempts);
    auto env = std::make_shared<msg::Envelope>();
    env->kind = msg::Kind::kRequest;
    env->from = msg::kClientEndpoint;
    env->request = fl.req;
    tr_->send(msg::leader_of(c.view), std::move(env));
    arm(c, fl);
    return;
  }
  const auto [why, give] = give_up(fl);
  if (give) {
    if (verbose_)
      std::println("[client {}] giving up on {} after {} attempt(s): {}", id, fl.req->str(), fl.attempts, why);
    Outcome o;
    o.req = fl.req;
    o.ok = false;
    o.attempts = fl.attempts;
    o.gave_up = why;
    o.view = c.view;
    o.read_path = read_path(fl);
    o.latency = std::chrono::duration_cast<std::chrono::nanoseconds>(common::Loop::Clock::now() - fl.start);
    finish(c, std::move(o));
    return;
  }
  ++fl.attempts;
  if (verbose_)
    std::println("[client {}] timer expired (attempt {}); broadcasting {} to all replicas", id, fl.attempts,
                 fl.req->str());
  dispatch(c, fl);
  arm(c, fl);
}

// give_up decides whether a request whose timer has just expired should be
// abandoned, and says why. A request is abandoned when it has had its floor of
// attempts *and* the whole hub has gone silent for the stall window, or when it
// hits the hard cap on attempts. Anything else is retransmitted: replies still
// arriving for other clients are evidence that the replicas are executing, and
// a request queued behind that work has not failed, it is waiting.
std::pair<std::string, bool> Hub::give_up(const Inflight& fl) const {
  if (fl.attempts >= max_attempts_) return {std::format("attempt cap of {} reached", max_attempts_), true};
  if (fl.attempts < min_attempts_) return {std::string(), false};
  const auto silent = std::chrono::duration_cast<Millis>(common::Loop::Clock::now() - last_reply_);
  if (silent < stall_window_) return {std::string(), false};
  return {std::format("no replica has answered any client for {:.1f}s", static_cast<double>(silent.count()) / 1000.0),
          true};
}

void Hub::finish(ClientState& c, Outcome o) {
  if (!c.cur) return;
  if (c.cur && c.cur->timer_armed) loop_.cancel(c.cur->timer);
  const std::size_t pos = c.cur ? c.cur->row : 0;
  const std::string id = c.id;
  if (!o.ok) c.halted = o.gave_up.empty() ? "request ended without a reply" : o.gave_up;
  c.cur.reset();
  if (!seg_.active) return;
  seg_.outcomes[pos] = std::move(o);
  if (seg_.remaining > 0) --seg_.remaining;
  const auto qi = seg_.queued.find(id);
  if (qi != seg_.queued.end() && !qi->second.empty()) {
    begin_row(id);
    return;
  }
  if (seg_.remaining == 0) complete_segment();
}

Outcome Hub::skipped_row(const Row& row, const std::string& why) const {
  Outcome o;
  auto req = std::make_shared<msg::Request>();
  req->epoch = set_epoch_;
  req->client = row.client_id();
  req->type = row.type;
  req->sender = row.sender;
  req->receiver = row.receiver;
  req->amount = row.amount;
  o.req = std::move(req);
  o.skipped = true;
  o.gave_up = why;
  o.read_path = msg::is_read_only(row.type) ? "read-only" : "consensus";
  return o;
}

void Hub::skip_queued(const std::string& id, const std::string& why) {
  auto& q = seg_.queued[id];
  while (!q.empty()) {
    const auto pos = q.front();
    q.pop_front();
    seg_.outcomes[pos] = skipped_row(seg_.rows[pos], why);
    --seg_.remaining;
  }
  if (seg_.remaining == 0) complete_segment();
}

void Hub::complete_segment() {
  if (!seg_.active) return;
  for (const auto& [id, timer] : seg_.starts) loop_.cancel(timer);
  seg_.starts.clear();
  seg_.active = false;
  seg_.done.set_value(std::move(seg_.outcomes));
}

void Hub::abandon(const std::string& why) {
  if (!seg_.active) return;
  if (verbose_) std::println("[client hub] {}", why);
  for (auto& [id, c] : clients_) {
    if (!c.cur) continue;
    if (c.cur->timer_armed) loop_.cancel(c.cur->timer);
    Outcome o;
    o.req = c.cur->req;
    o.ok = false;
    o.gave_up = why;
    o.attempts = c.cur->attempts;
    o.view = c.view;
    o.read_path = read_path(*c.cur);
    o.latency = std::chrono::duration_cast<std::chrono::nanoseconds>(common::Loop::Clock::now() - c.cur->start);
    seg_.outcomes[c.cur->row] = std::move(o);
    c.halted = why;
    c.cur.reset();
  }
  // Rows that were never started are descriptive outcomes, not transmissions.
  for (auto& [id, q] : seg_.queued) {
    while (!q.empty()) {
      const std::size_t pos = q.front();
      q.pop_front();
      seg_.outcomes[pos] = skipped_row(seg_.rows[pos], why + " before submission");
    }
  }
  seg_.remaining = 0;
  complete_segment();
}

void Hub::deliver(const msg::EnvelopePtr& env) {
  if (env->kind != msg::Kind::kReply || !env->reply) return;
  const msg::Reply& r = *env->reply;
  if (r.epoch != set_epoch_) {
    // A reply to a request of a set that has already been flushed away. The
    // timestamps restart at every flush, so without the epoch this reply would
    // look exactly like an answer to the client's current request.
    if (verbose_) std::println("[client] dropped REPLY from {}: it belongs to another set", r.from);
    return;
  }
  if (!msg::is_replica(r.from) || !keys::check(r)) {
    if (verbose_) std::println("[client] dropped REPLY from {}: invalid signature", r.from);
    return;
  }
  // The progress signal the retry rule runs on. It is recorded before the reply
  // is matched against anything, because a reply for another client, or a late
  // reply for a request this client has already abandoned, is just as good
  // evidence that the replicas are executing and answering.
  last_reply_ = common::Loop::Clock::now();
  auto ci = clients_.find(r.client);
  if (ci == clients_.end() || !ci->second.cur) return;
  ClientState& c = ci->second;
  Inflight& fl = *c.cur;
  if (r.timestamp != fl.req->timestamp || r.read_only != fl.read_only) return;
  fl.replies[r.from] = env->reply;

  const int need = fl.read_only ? msg::kQuorum : msg::kWeakQuorum;
  std::map<std::string, int> counts;
  for (const auto& [from, rep] : fl.replies) ++counts[rep->outcome()];
  for (const auto& [outcome, cnt] : counts) {
    if (cnt < need) continue;
    msg::ReplyPtr winner;
    int view = 0;
    for (const auto& [from, rep] : fl.replies) {
      if (rep->outcome() != outcome) continue;
      if (!winner) winner = rep;
      if (rep->view > view) view = rep->view;
    }
    if (view > c.view) c.view = view;
    Outcome o;
    o.req = fl.req;
    o.ok = true;
    o.result = winner->result;
    o.balance = winner->balance;
    o.view = view;
    o.replies = cnt;
    o.attempts = fl.attempts;
    o.read_path = read_path(fl);
    o.latency = std::chrono::duration_cast<std::chrono::nanoseconds>(common::Loop::Clock::now() - fl.start);
    finish(c, std::move(o));
    return;
  }
}

}  // namespace client
