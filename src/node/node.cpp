#include "node/node.hpp"

#include <algorithm>
#include <format>
#include <limits>
#include <print>
#include <set>
#include <utility>

#include "common/hash.hpp"
#include "keys/keys.hpp"

namespace node {

std::string status_label(Status s) {
  switch (s) {
    case Status::kPP: return "PP";
    case Status::kP: return "P";
    case Status::kC: return "C";
    case Status::kE: return "E";
    case Status::kNone: break;
  }
  return "X";
}

Node::Node(std::string id, transport::TransportPtr tr, bool verbose)
    : id_(std::move(id)), peers_(msg::node_ids()), tr_(std::move(tr)), verbose_(verbose) {
  reset();
}

Node::~Node() { shutdown(); }

void Node::start() {
  loop_.start();
  tr_->set_sink([this](msg::EnvelopePtr env) { deliver(std::move(env)); });
}

void Node::shutdown() {
  loop_.call([this] { alive_ = false; stop_timer(); stop_state_transfers(); });
  loop_.stop();
}

void Node::deliver(msg::EnvelopePtr env) {
  loop_.post([this, env = std::move(env)] {
    if (env) handle(*env);
  });
}

// ---------------------------------------------------------------------------
// Set lifecycle
// ---------------------------------------------------------------------------

void Node::reset() {
  ++epoch_;
  stop_timer();
  stop_state_transfers();
  view_ = 1;
  awaiting_view_progress_ = false;
  seq_counter_ = 0;
  equiv_next_base_ = 0;
  assigned_.clear();
  log_.clear();
  recovery_slots_.clear();
  last_exec_ = 0;
  balances_.clear();
  for (const auto& c : msg::client_ids()) balances_[c] = msg::kStartingBalance;
  applied_.clear();
  last_ts_.clear();
  last_reply_.clear();
  // Checkpointing is off until a flush installs a period, so a replica that was
  // never configured produces nothing.
  chk_ = CheckpointState{};
  fast_wait_ = std::chrono::milliseconds{0};
  threshold_ = false;
  bench_accounts_ = 0;
  pending_.clear();
  pending_order_.clear();
  view_changing_ = false;
  vc_target_ = 0;
  vc_msgs_.clear();
  new_view_sent_.clear();
  new_views_.clear();
  vc_rounds_.clear();
  consecutive_ = 0;
  stats_ = msg::NodeStats{};
  events_.clear();
  alive_ = false;
  live_in_set_ = false;
  set_epoch_ = 0;
  byz_ = msg::AttackSpec{};
  stall_for_ = std::chrono::milliseconds{0};
  stall_run_for_ = std::chrono::milliseconds{0};
  stall_after_ = 0;
  stall_left_ = 0;
  send_count_ = 0;
  stalling_ = false;
  stall_resume_ = common::Loop::Clock::time_point{};
  stalled_.clear();
}

msg::ControlResp Node::control(const msg::ControlReq& req) {
  return loop_.call([&]() -> msg::ControlResp {
    msg::ControlResp resp;
    resp.node = id_;
    if (req.op == msg::kOpFlush) {
      reset();
      set_number_ = req.cfg.set_number;
      set_epoch_ = req.cfg.epoch;
      alive_ = req.cfg.alive;
      live_in_set_ = req.cfg.alive;
      byz_ = req.cfg.attacks;
      if (req.cfg.replica_timeout_ms > 0) base_to_ = std::chrono::milliseconds(req.cfg.replica_timeout_ms);
      if (req.cfg.delay_ms > 0) delay_ = std::chrono::milliseconds(req.cfg.delay_ms);
      stall_for_ = std::chrono::milliseconds(req.cfg.stall_ms);
      stall_run_for_ = std::chrono::milliseconds(req.cfg.stall_run_ms);
      if (stall_run_for_.count() <= 0) stall_run_for_ = stall_for_;
      stall_after_ = req.cfg.stall_after_sends;
      chk_.period = req.cfg.checkpoint_period;
      if (req.cfg.fast_path_wait_ms > 0) fast_wait_ = std::chrono::milliseconds(req.cfg.fast_path_wait_ms);
      threshold_ = req.cfg.threshold_signatures;
      if (req.cfg.bench_accounts > 0)
        seed_benchmark(req.cfg.bench_accounts, req.cfg.bench_checking, req.cfg.bench_savings);
      stall_left_ = req.cfg.stall_cycles;
      if (stall_left_ <= 0) stall_left_ = -1;  // keep cycling for the rest of the set
      verbose_ = req.cfg.verbose;
    } else if (req.op == msg::kOpQuiesce || req.op == msg::kOpShutdown) {
      // Stop making progress but keep the state for the print functions.
      alive_ = false;
      stop_timer();
      stop_state_transfers();
    } else if (req.op == msg::kOpPrintStatus) {
      const auto it = log_.find(req.seq);
      resp.status = status_label(it == log_.end() ? Status::kNone : it->second.status);
    } else if (req.op == msg::kOpPrintLog) {
      resp.lines = log_lines();
    } else if (req.op == msg::kOpPrintView) {
      resp.new_views = new_view_dumps();
      resp.lines = view_change_round_lines();
    } else if (req.op == msg::kOpPrintCheckpoints) {
      resp.checkpoints = checkpoint_report();
    } else if (req.op == msg::kOpPrintBench) {
      auto [checking, savings] = bench_state();
      resp.bench_checking = std::move(checking);
      resp.bench_savings = std::move(savings);
    }
    resp.view = view_;
    resp.alive = alive_;
    resp.stats = stats_;
    resp.clients = msg::client_ids();
    for (const auto& c : resp.clients) resp.balances.push_back(balance_of(c));
    for (const auto& [s, inst] : log_) resp.seqs.push_back(s);
    return resp;
  });
}

Status Node::status_of(int seq) const {
  const auto it = log_.find(seq);
  return it == log_.end() ? Status::kNone : it->second.status;
}

int Node::balance_of(const std::string& client) const {
  const auto it = balances_.find(client);
  return it == balances_.end() ? 0 : it->second;
}

// ---------------------------------------------------------------------------
// Sending
// ---------------------------------------------------------------------------

msg::Sig Node::sign_msg_bytes(const std::vector<std::uint8_t>& body) const {
  auto sig = keys::sign_as(id_, body);
  if (byz_.sign) return keys::corrupt(std::move(sig));
  return sig;
}

void Node::send(const std::string& to, msg::EnvelopePtr env) {
  if (!alive_) return;
  if (to == id_) return;
  if (byz_.is_dark(to)) {
    ++stats_.dark_drops;
    return;
  }
  if (stall_for_.count() > 0 && hold_for_stall(to, env)) return;
  if (byz_.time && is_leader() && delay_.count() > 0) {
    // The timing attack is a delayed-send event in this replica's own loop,
    // not a sleeping thread: it is discarded together with the rest of the
    // set's in-flight work when the epoch changes.
    const int epoch = epoch_;
    loop_.after(delay_, [this, to, env = std::move(env), epoch] {
      if (epoch_ == epoch && alive_) tr_->send(to, env);
    });
    return;
  }
  tr_->send(to, std::move(env));
}

// hold_for_stall implements the stall hook. Once the replica has issued
// stall_after_ messages in this set it stops sending for stall_for_, queueing
// everything it would have sent; when the stall ends it releases the queue in
// order and sends freely for stall_run_for_, and then it stalls again. It keeps
// cycling until it has done so stall_left_ times, so stall_for_ and
// stall_run_for_ together set the share of the machine this replica is getting
// and stall_left_ says how long the squeeze lasts. A stall_left_ of -1 means the
// rest of the set.
//
// That is what a replica looks like from the outside on a machine that is badly
// oversubscribed: it is not crashed and it is not uniformly slow, it simply does
// not run for a while, then catches up, then does not run again. The timers keep
// running throughout — a timer callback is a wakeup, not work — which is
// precisely the asymmetry that makes a loaded cluster depose leaders it should
// have kept.
bool Node::hold_for_stall(const std::string& to, const msg::EnvelopePtr& env) {
  ++send_count_;
  if (!stalling_) {
    if (stall_left_ == 0 || send_count_ <= stall_after_ || common::Loop::Clock::now() < stall_resume_) return false;
    if (stall_left_ > 0) --stall_left_;
    stalling_ = true;
    event(std::format("stall hook: holding everything this replica sends for {}ms", stall_for_.count()));
    const int epoch = epoch_;
    loop_.after(stall_for_, [this, epoch] { release_stall(epoch); });
  }
  stalled_.push_back(StalledSend{to, env});
  return true;
}

// release_stall ends one stall, flushes what it held in the order it was
// produced, and opens the window before the next one.
void Node::release_stall(int epoch) {
  if (epoch_ != epoch) return;
  auto queued = std::move(stalled_);
  stalled_.clear();
  stalling_ = false;
  stall_resume_ = common::Loop::Clock::now() + stall_run_for_;
  event(std::format("stall hook: releasing {} held message(s)", queued.size()));
  if (!alive_) return;
  for (auto& s : queued) tr_->send(s.to, std::move(s.env));
}

void Node::broadcast(const msg::EnvelopePtr& env) {
  for (const auto& p : peers_) {
    if (p == id_) continue;
    send(p, env);
  }
}

void Node::event(std::string line) {
  if (verbose_) std::println("[{} v{}] {}", id_, view_, line);
  if (static_cast<int>(events_.size()) < kMaxEvents) events_.push_back(std::move(line));
}

// ---------------------------------------------------------------------------
// Delivery
// ---------------------------------------------------------------------------

// in_epoch compares the epoch inside the message with the one the driver
// assigned to this set. Everything a replica or a client signs carries it, so
// a message that was queued in a writer thread, delayed by the timing attack
// or retransmitted by a timer that fired late cannot be mistaken for part of
// the set that is starting.
bool Node::in_epoch(const msg::Envelope& env) {
  switch (env.kind) {
    case msg::Kind::kRequest:
    case msg::Kind::kReadRequest: return env.request && env.request->epoch == set_epoch_;
    case msg::Kind::kPrePrepare: return env.pre_prepare && env.pre_prepare->epoch == set_epoch_;
    case msg::Kind::kPrepare: return env.prepare && env.prepare->epoch == set_epoch_;
    case msg::Kind::kPrepareCert: return env.prepare_cert && env.prepare_cert->epoch == set_epoch_;
    case msg::Kind::kCommit: return env.commit && env.commit->epoch == set_epoch_;
    case msg::Kind::kCommitCert: return env.commit_cert && env.commit_cert->epoch == set_epoch_;
    case msg::Kind::kViewChange: return env.view_change && env.view_change->epoch == set_epoch_;
    case msg::Kind::kNewView: return env.new_view && env.new_view->epoch == set_epoch_;
    case msg::Kind::kCheckpoint: return env.checkpoint && env.checkpoint->epoch == set_epoch_;
    case msg::Kind::kStateRequest: return env.state_request && env.state_request->epoch == set_epoch_;
    case msg::Kind::kStateResponse: return env.state_response && env.state_response->epoch == set_epoch_;
    case msg::Kind::kFullPrepareCert: return env.full_prepare_cert && env.full_prepare_cert->epoch == set_epoch_;
    case msg::Kind::kReply:
    case msg::Kind::kNone: break;
  }
  return true;
}

void Node::handle(const msg::Envelope& env) {
  if (!alive_) return;
  if (!in_epoch(env)) {
    ++stats_.stale_epoch;
    event(std::format("dropped {} from {}: it belongs to another set", msg::kind_name(env.kind), env.from));
    return;
  }
  switch (env.kind) {
    case msg::Kind::kRequest: handle_request(env.request); break;
    case msg::Kind::kReadRequest: handle_read_request(env.request); break;
    case msg::Kind::kPrePrepare: handle_pre_prepare(env.pre_prepare); break;
    case msg::Kind::kPrepare: handle_prepare(env.prepare); break;
    case msg::Kind::kPrepareCert: handle_prepare_cert(env.prepare_cert); break;
    case msg::Kind::kFullPrepareCert: handle_full_prepare_cert(env.full_prepare_cert); break;
    case msg::Kind::kCommit: handle_commit(env.commit); break;
    case msg::Kind::kCommitCert: handle_commit_cert(env.commit_cert); break;
    case msg::Kind::kViewChange: handle_view_change(env.view_change); break;
    case msg::Kind::kNewView: handle_new_view(env.new_view); break;
    case msg::Kind::kCheckpoint: handle_checkpoint(env.checkpoint); break;
    case msg::Kind::kStateRequest: handle_state_request(env.state_request); break;
    case msg::Kind::kStateResponse: handle_state_response(env.state_response); break;
    case msg::Kind::kReply:
    case msg::Kind::kNone: break;
  }
}

void Node::bad_sig(const char* what) {
  ++stats_.invalid_sigs;
  event(std::format("dropped {}: invalid signature", what));
}

// ---------------------------------------------------------------------------
// Client requests
// ---------------------------------------------------------------------------

void Node::handle_request(const msg::RequestPtr& req) {
  if (!req) return;
  if (!keys::check(*req)) {
    bad_sig("REQUEST");
    return;
  }
  const std::string& d = req->digest;
  // Exactly once: a request that has already been executed is never executed
  // again; the stored reply is resent.
  ExecResult cached;
  if (cached_result(*req, d, cached)) {
    send_reply(cached, false);
    return;
  }
  const auto ts = last_ts_.find(req->client);
  if (ts != last_ts_.end() && req->timestamp < ts->second) return;
  add_pending(req);
  if (view_changing_) return;
  if (is_leader()) {
    leader_assign(req);
    return;
  }
  // A backup simply forwards the request to the current leader.
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kRequest;
  env->from = id_;
  env->request = req;
  send(msg::leader_of(view_), std::move(env));
}

void Node::handle_read_request(const msg::RequestPtr& req) {
  if (!req || !msg::is_read_only(req->type)) return;
  if (!keys::check(*req)) {
    bad_sig("READ-REQUEST");
    return;
  }
  if (byz_.crash) {
    // A crashed replica does not answer read-only requests.
    event(std::format("crash attack: suppressed read-only reply to {}", req->client));
    return;
  }
  ExecResult res;
  res.client = req->client;
  res.timestamp = req->timestamp;
  res.result = "SUCCESS";
  res.balance = balance_of(req->sender);
  if (req->type == msg::ReqType::kBalance) {
    // SmallBank's Balance reads the customer's total holdings.
    res.balance = balance_of(msg::checking_key(req->sender)) + balance_of(msg::savings_key(req->sender));
  }
  send_reply(res, true);
}

void Node::send_reply(const ExecResult& res, bool read_only) {
  auto r = std::make_shared<msg::Reply>();
  r->epoch = set_epoch_;
  r->view = view_;
  r->timestamp = res.timestamp;
  r->client = res.client;
  r->from = id_;
  r->result = res.result;
  r->balance = res.balance;
  r->read_only = read_only;
  sign_into(*r);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kReply;
  env->from = id_;
  env->reply = r;
  send(msg::kClientEndpoint, std::move(env));
}

void Node::add_pending(const msg::RequestPtr& req) {
  const std::string& d = req->digest;
  ExecResult cached;
  if (cached_result(*req, d, cached)) return;
  if (pending_.count(d) != 0) return;
  pending_.emplace(d, req);
  pending_order_.push_back(d);
  arm_timer();
}

void Node::remove_pending(const std::string& digest) {
  if (pending_.erase(digest) == 0) return;
  const auto it = std::find(pending_order_.begin(), pending_order_.end(), digest);
  if (it != pending_order_.end()) pending_order_.erase(it);
  if (view_changing_ || awaiting_view_progress_) {
    // A request disappearing is not evidence of progress for a view-change
    // round or the post-NEW-VIEW watchdog. Duplicates and stale requests must
    // preserve that timer's deadline and back-off.
    return;
  }
  if (pending_.empty()) {
    // The replica has caught up, which is the evidence that the current timeout
    // is long enough for this cluster, so the back-off goes away. Installing a
    // new view is not that evidence and must not clear it: under load every
    // round installed its view and then failed to execute anything before the
    // next timeout, and clearing the back-off there is what let one spurious
    // view change turn into a storm. Clearing it on the first execution instead
    // is not enough either — the timeout drops straight back to its shortest
    // value while the backlog is still there, and the cluster oscillates
    // between working and deposing. See README §5.1.
    consecutive_ = 0;
  }
  // PBFT's timer rule: the timer runs for the earliest request the replica is
  // waiting to execute. It stops when the replica is no longer waiting for
  // anything, and it is *restarted* when it is still waiting for something
  // else. Without the restart the timer measures the age of the oldest request
  // the replica has ever had rather than the time the leader has gone without
  // executing anything, and a leader that is merely slow — a burst of fifty
  // transfers on a loaded machine — is deposed while it is visibly making
  // progress. arm_timer() does nothing when there is nothing left to wait for,
  // so this covers both halves of the rule.
  stop_timer();
  arm_timer();
}

// ---------------------------------------------------------------------------
// Pre-prepare
// ---------------------------------------------------------------------------

int Node::next_seq() { return ++seq_counter_; }

msg::PrePreparePtr Node::make_pre_prepare(int view, int seq, const msg::RequestPtr& req) const {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->epoch = set_epoch_;
  pp->view = view;
  pp->seq = seq;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = id_;
  pp->sig = sign_msg_bytes(pp->sign_bytes());
  return pp;
}

// leader_assign orders one request. Under the equivocation attack the leader
// assigns two consecutive sequence numbers to the same request and sends them
// to disjoint subsets of the backups. Successive attack pairs overlap:
// (1,2), (2,3), ...; the highest issued slot is still tracked separately.
void Node::leader_assign(const msg::RequestPtr& req) {
  const std::string& d = req->digest;
  if (assigned_.count(d) != 0) return;
  ExecResult cached;
  if (cached_result(*req, d, cached)) return;
  if (!byz_.equiv.empty()) {
    if (equiv_next_base_ == 0 && seq_counter_ >= std::numeric_limits<int>::max() - 1) return;
    const int low_seq = equiv_next_base_ == 0 ? seq_counter_ + 1 : equiv_next_base_;
    if (low_seq == std::numeric_limits<int>::max()) return;
    const int high_seq = low_seq + 1;
    if (!in_live_window(low_seq) || !in_live_window(high_seq)) return;
    equiv_next_base_ = high_seq;
    seq_counter_ = std::max(seq_counter_, high_seq);
    assigned_[d] = high_seq;
    auto low = make_pre_prepare(view_, low_seq, req);
    auto high = make_pre_prepare(view_, high_seq, req);
    // The Byzantine primary signs both variants but keeps/votes only the
    // high branch. The next low variant overlaps this slot with another
    // request; it must not overwrite the primary's existing local entry.
    adopt_own_pre_prepare(high);
    for (const auto& p : peers_) {
      if (p == id_) continue;
      auto env = std::make_shared<msg::Envelope>();
      env->kind = msg::Kind::kPrePrepare;
      env->from = id_;
      env->pre_prepare = byz_.is_equiv_target(p) ? low : high;
      send(p, std::move(env));
    }
    stats_.pre_prepares_sent += 2;
    std::string targets;
    for (std::size_t k = 0; k < byz_.equiv.size(); ++k) {
      if (k > 0) targets += " ";
      targets += byz_.equiv[k];
    }
    event(std::format("equivocation attack: {} assigned seq {} to [{}] and seq {} to everyone else", req->str(),
                      low_seq, targets, high_seq));
    return;
  }

  if (seq_counter_ == std::numeric_limits<int>::max() || !in_live_window(seq_counter_ + 1)) return;
  const int seq = next_seq();
  assigned_[d] = seq;
  auto pp = make_pre_prepare(view_, seq, req);
  adopt_own_pre_prepare(pp);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kPrePrepare;
  env->from = id_;
  env->pre_prepare = pp;
  broadcast(env);
  ++stats_.pre_prepares_sent;
  event(std::format("PRE-PREPARE seq={} digest={} req={}", seq, common::short_digest(pp->digest), req->str()));
}

// adopt_own_pre_prepare records the leader's own pre-prepare and counts the
// leader's implicit prepare towards the certificate.
void Node::adopt_own_pre_prepare(const msg::PrePreparePtr& pp) {
  Instance* inst = instance_for(pp);
  if (inst == nullptr) return;
  if (inst->status < Status::kPP) inst->status = Status::kPP;
  auto pr = std::make_shared<msg::Prepare>();
  pr->epoch = set_epoch_;
  pr->view = pp->view;
  pr->seq = pp->seq;
  pr->digest = pp->digest;
  pr->from = id_;
  if (threshold_) {
    auto [q, f] = prepare_shares(pp->view, pp->seq, pp->digest);
    pr->q_share = std::move(q);
    pr->f_share = std::move(f);
  } else {
    // The leader's own vote is always well formed locally; the sign attack
    // corrupts it on the way out like any other.
    pr->sig = sign_msg_bytes(pr->sign_bytes());
  }
  inst->prepares[id_] = pr;
  inst->sent_prepare = true;
  retain_fast_vote(*inst, pr);
  check_prepare_cert(*inst);
}

// instance_for returns the log entry for pp, creating or re-basing it when the
// pre-prepare belongs to a newer view.
Instance* Node::instance_for(const msg::PrePreparePtr& pp) {
  auto it = log_.find(pp->seq);
  if (it == log_.end()) {
    Instance inst;
    inst.seq = pp->seq;
    inst.view = pp->view;
    inst.digest = pp->digest;
    inst.req = pp->req;
    inst.pre_prep = pp;
    inst.status = Status::kPP;
    return &log_.emplace(pp->seq, std::move(inst)).first->second;
  }
  Instance& inst = it->second;
  if (pp->view > inst.view) {
    // A new view re-proposes this slot. Keep the executed flag but start the
    // vote collection over.
    inst.view = pp->view;
    inst.digest = pp->digest;
    inst.req = pp->req;
    inst.pre_prep = pp;
    inst.prepares.clear();
    inst.commits.clear();
    // The votes of the abandoned view are gone, but what was prepared in it is
    // not: the prepared_view / prepared_proof snapshot survives so the next
    // VIEW-CHANGE still carries the certificate.
    inst.proof.clear();
    inst.sent_prepare = false;
    inst.sent_commit = false;
    inst.cert_sent = false;
    inst.ccert_sent = false;
    inst.proof_sig.clear();
    inst.fast_armed = false;
    inst.fast_path = false;
    if (inst.status != Status::kE) inst.status = Status::kPP;
    return &inst;
  }
  if (pp->view == inst.view && pp->digest != inst.digest) {
    ++stats_.rejected;
    event(std::format("rejected PRE-PREPARE seq={}: view {} already holds digest {}", pp->seq, inst.view,
                      common::short_digest(inst.digest)));
    return nullptr;
  }
  return &inst;
}

bool Node::valid_pre_prepare(const msg::PrePrepare& pp) {
  if (!pp.req || pp.seq < 1 || pp.view < 1) return false;
  if (pp.epoch != set_epoch_) {
    ++stats_.stale_epoch;
    return false;
  }
  if (pp.from != msg::leader_of(pp.view)) {
    ++stats_.rejected;
    event(std::format("rejected PRE-PREPARE seq={}: {} is not the leader of view {}", pp.seq, pp.from, pp.view));
    return false;
  }
  if (!keys::check(pp)) {
    bad_sig("PRE-PREPARE");
    return false;
  }
  // The no-op a new view fills a gap with is signed by nobody and carries no
  // epoch of its own; the pre-prepare around it carries both.
  if (pp.req->type != msg::ReqType::kNoOp) {
    if (pp.req->epoch != set_epoch_) {
      ++stats_.stale_epoch;
      return false;
    }
    if (!keys::check(*pp.req)) {
      bad_sig("PRE-PREPARE request");
      return false;
    }
  }
  if (pp.req->digest != pp.digest) {
    ++stats_.rejected;
    event(std::format("rejected PRE-PREPARE seq={}: digest mismatch", pp.seq));
    return false;
  }
  return true;
}

void Node::handle_pre_prepare(const msg::PrePreparePtr& pp) {
  if (!pp || !valid_pre_prepare(*pp)) return;
  if (view_changing_ || pp->view != view_ || !in_live_window(pp->seq)) return;
  Instance* inst = instance_for(pp);
  if (inst == nullptr) return;
  if (pp->req->type != msg::ReqType::kNoOp) add_pending(pp->req);
  event(std::format("PP seq={} digest={} req={}", pp->seq, common::short_digest(pp->digest), pp->req->str()));
  send_prepare(*inst);
}

void Node::send_prepare(Instance& inst) {
  if (inst.sent_prepare) return;
  if (byz_.crash) {
    // A crashed replica logs the pre-prepare but never votes.
    event(std::format("crash attack: withheld PREPARE for seq={}", inst.seq));
    return;
  }
  auto pr = std::make_shared<msg::Prepare>();
  pr->epoch = set_epoch_;
  pr->view = inst.view;
  pr->seq = inst.seq;
  pr->digest = inst.digest;
  pr->from = id_;
  if (threshold_) {
    auto [q, f] = prepare_shares(inst.view, inst.seq, inst.digest);
    pr->q_share = std::move(q);
    pr->f_share = std::move(f);
  } else {
    sign_into(*pr);
  }
  inst.sent_prepare = true;
  retain_fast_vote(inst, pr);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kPrepare;
  env->from = id_;
  env->prepare = pr;
  send(msg::leader_of(inst.view), std::move(env));
}

// ---------------------------------------------------------------------------
// Prepare and the prepare certificate
// ---------------------------------------------------------------------------

void Node::handle_prepare(const msg::PreparePtr& pr) {
  if (!pr) return;
  if (!valid_prepare_vote(*pr)) return;
  if (view_changing_ || pr->view != view_ || !is_leader() || !in_live_window(pr->seq)) return;
  auto it = log_.find(pr->seq);
  if (it == log_.end() || it->second.view != pr->view || it->second.digest != pr->digest) {
    ++stats_.rejected;
    return;
  }
  it->second.prepares[pr->from] = pr;
  check_prepare_cert(it->second);
}

namespace {

template <class T>
std::vector<std::shared_ptr<const T>> first_quorum(const std::map<std::string, std::shared_ptr<const T>>& m) {
  std::vector<std::shared_ptr<const T>> out;
  out.reserve(static_cast<std::size_t>(msg::kQuorum));
  for (const auto& [id, v] : m) {
    out.push_back(v);
    if (static_cast<int>(out.size()) == msg::kQuorum) break;
  }
  return out;
}

}  // namespace

void Node::check_prepare_cert(Instance& inst) {
  if (!is_leader() || inst.cert_sent || inst.view != view_) return;
  if (static_cast<int>(inst.prepares.size()) < msg::kQuorum) return;
  if (byz_.crash) {
    // The crashed leader meets the requirement but never announces it and never
    // becomes prepared itself.
    if (!inst.crash_noted) {
      inst.crash_noted = true;
      event(std::format("crash attack: withheld PREPARE-CERTIFICATE for seq={} ({} prepares logged)", inst.seq,
                        inst.prepares.size()));
    }
    return;
  }
  if (fast_wait_.count() > 0) {
    if (static_cast<int>(inst.prepares.size()) >= msg::kN) {
      // Everybody prepared: one more linear hop and the request is committed,
      // with no commit phase at all.
      send_full_prepare_cert(inst);
      return;
    }
    // Give the stragglers a moment. The wait is well under the view-change
    // timer, so a fallback costs latency and nothing else.
    arm_fast_path(inst);
    return;
  }
  send_prepare_cert(inst);
}

// send_prepare_cert announces the ordinary 2f+1 prepare certificate and enters
// the commit phase.
void Node::send_prepare_cert(Instance& inst) {
  auto prepares = first_quorum(inst.prepares);
  auto cert = std::make_shared<msg::PrepareCert>();
  cert->epoch = set_epoch_;
  cert->view = inst.view;
  cert->seq = inst.seq;
  cert->digest = inst.digest;
  cert->from = id_;
  if (threshold_) {
    // One combined signature stands in for the 2f+1 votes. A sign attacker
    // among them is dropped share by share, so the certificate can still be
    // built out of the shares that verify -- which is why the collector hands
    // every share it holds to the combiner, not just a quorum's worth.
    cert->thresh_sig = combine_prepared(inst.view, inst.seq, inst.digest, all_prepares_of(inst.prepares));
    if (cert->thresh_sig.empty()) return;
    ++stats_.thresh_certs;
  } else {
    cert->prepares = prepares;
  }
  sign_into(*cert);
  inst.cert_sent = true;
  measure_cert(*cert);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kPrepareCert;
  env->from = id_;
  env->prepare_cert = cert;
  broadcast(env);
  apply_prepared(inst, std::move(prepares), cert->thresh_sig);
}

// apply_prepared moves the instance to prepared and votes commit. Exactly one
// of proof and sig is the evidence, depending on whether threshold signatures
// are on; whichever it is has to be kept, because it is what the P set of every
// later VIEW-CHANGE carries.
void Node::apply_prepared(Instance& inst, std::vector<msg::PreparePtr> proof, msg::Sig sig) {
  if (byz_.crash) {
    event(std::format("crash attack: did not become prepared for seq={}", inst.seq));
    return;
  }
  inst.proof = std::move(proof);
  inst.proof_sig = std::move(sig);
  if (inst.status < Status::kP) inst.status = Status::kP;
  // Remember what was prepared, and in which view, independently of the live
  // status: a later new view re-proposes this slot and puts the status back to
  // PP, but this certificate has to keep appearing in the P set of every
  // VIEW-CHANGE this replica sends from now on. Dropping it is how a second
  // view change loses the work the first one had already agreed on.
  if (inst.view >= inst.prepared_view) {
    inst.prepared_view = inst.view;
    inst.prepared_digest = inst.digest;
    inst.prepared_pre_prep = inst.pre_prep;
    inst.prepared_proof = inst.proof;
    inst.prepared_sig = inst.proof_sig;
  }
  if (inst.sent_commit) return;
  auto cm = std::make_shared<msg::Commit>();
  cm->epoch = set_epoch_;
  cm->view = inst.view;
  cm->seq = inst.seq;
  cm->digest = inst.digest;
  cm->from = id_;
  if (threshold_) {
    cm->q_share = commit_share(inst.view, inst.seq, inst.digest);
  } else {
    sign_into(*cm);
  }
  inst.sent_commit = true;
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kCommit;
  env->from = id_;
  env->commit = cm;
  send(msg::leader_of(inst.view), std::move(env));
  // The collector counts its own commit locally.
  if (is_leader()) {
    inst.commits[id_] = cm;
    check_commit_cert(inst);
  }
}

void Node::handle_prepare_cert(const msg::PrepareCertPtr& cert) {
  if (!cert) return;
  if (cert->from != msg::leader_of(cert->view)) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*cert)) {
    bad_sig("PREPARE-CERT");
    return;
  }
  if (view_changing_ || cert->view != view_ || !in_live_window(cert->seq)) return;
  if (!valid_prepare_proof(cert->view, cert->seq, cert->digest, cert->prepares, cert->thresh_sig)) return;

  auto it = log_.find(cert->seq);
  // The certificate contains votes, not a proposal or the client request.
  // It cannot create a slot or replace a conflicting local pre-prepare.
  if (it == log_.end() || !it->second.pre_prep || it->second.view != cert->view ||
      it->second.digest != cert->digest) {
    ++stats_.rejected;
    event(std::format("rejected PREPARE-CERT seq={}: no matching local PRE-PREPARE", cert->seq));
    return;
  }
  apply_prepared(it->second, cert->prepares, cert->thresh_sig);
}

// valid_prepare_proof checks the evidence that a quorum prepared: either one
// combined threshold signature over the prepare statement, or the 2f+1
// individual votes. A replica accepts whichever it is sent, so a set can be run
// either way and a certificate built under one rule is still readable under the
// other.
//
// The n-of-n signature over the all-prepared statement counts too, because it
// is strictly the stronger claim: it says all 3f+1 prepared, and a quorum is
// 2f+1 of them. It is the only proof a replica which committed on the fast path
// with threshold signatures on can offer -- no quorum signature was ever made
// for that instance, and the votes are shares carrying no ed25519 signature of
// their own -- and it is what the P set of its VIEW-CHANGE carries, so without
// this branch a view change after a threshold fast-path commit rejects the
// whole VIEW-CHANGE and the slot cannot be re-proposed. The
// two keys sign different statements (msg::all_prepared_statement), so neither
// signature stands in for the other by accident: a quorum of shares can sign
// PREPARED and nothing else, which is what keeps a 2f+1 signature from passing
// as a full certificate in handle_full_prepare_cert.
bool Node::valid_prepare_proof(int view, int seq, const std::string& digest,
                               const std::vector<msg::PreparePtr>& prepares, const msg::Sig& sig) {
  if (!sig.empty()) {
    if (!verify_prepared_sig(view, seq, digest, sig) && !verify_full_sig(view, seq, digest, sig)) {
      ++stats_.invalid_sigs;
      event(std::format("rejected certificate seq={}: the threshold signature does not verify", seq));
      return false;
    }
    return true;
  }
  if (static_cast<int>(prepares.size()) < msg::kQuorum) {
    ++stats_.rejected;
    event(std::format("rejected certificate seq={}: only {} prepares", seq, prepares.size()));
    return false;
  }
  std::set<std::string> seen;
  for (const auto& pr : prepares) {
    if (!pr || !msg::is_replica(pr->from) || pr->epoch != set_epoch_ || pr->view != view || pr->seq != seq || pr->digest != digest) {
      ++stats_.rejected;
      return false;
    }
    if (seen.count(pr->from) != 0) {
      ++stats_.rejected;
      return false;
    }
    if (!keys::check(*pr)) {
      bad_sig("PREPARE inside certificate");
      return false;
    }
    seen.insert(pr->from);
  }
  return true;
}

// ---------------------------------------------------------------------------
// Commit and the commit certificate
// ---------------------------------------------------------------------------

void Node::handle_commit(const msg::CommitPtr& cm) {
  if (!cm) return;
  if (!valid_commit_vote(*cm)) return;
  if (view_changing_ || cm->view != view_ || !is_leader() || !in_live_window(cm->seq)) return;
  auto it = log_.find(cm->seq);
  if (it == log_.end() || it->second.view != cm->view || it->second.digest != cm->digest) {
    ++stats_.rejected;
    return;
  }
  it->second.commits[cm->from] = cm;
  check_commit_cert(it->second);
}

void Node::check_commit_cert(Instance& inst) {
  if (!is_leader() || inst.ccert_sent || inst.view != view_ || byz_.crash) return;
  if (static_cast<int>(inst.commits.size()) < msg::kQuorum) return;
  auto cert = std::make_shared<msg::CommitCert>();
  cert->epoch = set_epoch_;
  cert->view = inst.view;
  cert->seq = inst.seq;
  cert->digest = inst.digest;
  cert->from = id_;
  if (threshold_) {
    std::vector<msg::CommitPtr> all;
    all.reserve(inst.commits.size());
    for (const auto& [who, cm] : inst.commits) all.push_back(cm);
    cert->thresh_sig = combine_committed(inst.view, inst.seq, inst.digest, all);
    if (cert->thresh_sig.empty()) return;
    ++stats_.thresh_certs;
  } else {
    cert->commits = first_quorum(inst.commits);
  }
  sign_into(*cert);
  inst.ccert_sent = true;
  measure_cert(*cert);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kCommitCert;
  env->from = id_;
  env->commit_cert = cert;
  broadcast(env);
  apply_committed(inst);
}

void Node::handle_commit_cert(const msg::CommitCertPtr& cert) {
  if (!cert) return;
  if (cert->from != msg::leader_of(cert->view)) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*cert)) {
    bad_sig("COMMIT-CERT");
    return;
  }
  if (view_changing_ || cert->view != view_ || !in_live_window(cert->seq)) return;
  if (!cert->thresh_sig.empty()) {
    if (!verify_committed_sig(cert->view, cert->seq, cert->digest, cert->thresh_sig)) {
      ++stats_.invalid_sigs;
      event(std::format("rejected COMMIT-CERT seq={}: the threshold signature does not verify", cert->seq));
      return;
    }
    auto found = log_.find(cert->seq);
    if (found == log_.end() || found->second.view != cert->view || found->second.digest != cert->digest ||
        (found->second.proof.empty() && found->second.proof_sig.empty())) {
      ++stats_.rejected;
      event(std::format("rejected COMMIT-CERT seq={}: no matching locally prepared instance", cert->seq));
      return;
    }
    apply_committed(found->second);
    return;
  }
  if (static_cast<int>(cert->commits.size()) < msg::kQuorum) {
    ++stats_.rejected;
    return;
  }
  std::set<std::string> seen;
  for (const auto& cm : cert->commits) {
    if (!cm || !msg::is_replica(cm->from) || cm->epoch != set_epoch_ || cm->view != cert->view || cm->seq != cert->seq ||
        cm->digest != cert->digest || seen.count(cm->from) != 0) {
      ++stats_.rejected;
      return;
    }
    if (!keys::check(*cm)) {
      bad_sig("COMMIT inside certificate");
      return;
    }
    seen.insert(cm->from);
  }
  auto it = log_.find(cert->seq);
  // committed-local requires prepared in this view as well as commit votes.
  // Historical prepared evidence and an E status can survive a new view, but
  // proof/proof_sig are cleared when the slot is re-proposed there.
  if (it == log_.end() || it->second.view != cert->view || it->second.digest != cert->digest ||
      (it->second.proof.empty() && it->second.proof_sig.empty())) {
    ++stats_.rejected;
    event(std::format("rejected COMMIT-CERT seq={}: no matching locally prepared instance", cert->seq));
    return;
  }
  apply_committed(it->second);
}

void Node::apply_committed(Instance& inst) {
  if (byz_.crash) return;
  if (inst.status < Status::kC) {
    inst.status = Status::kC;
    if (inst.fast_path) {
      ++stats_.fast_path_commits;
    } else {
      ++stats_.slow_path_commits;
    }
  }
  try_execute();
}

bool Node::fast_path_of(int seq) const {
  const auto it = log_.find(seq);
  return it != log_.end() && it->second.fast_path;
}

// ---------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------

void Node::try_execute() {
  for (;;) {
    auto it = log_.find(last_exec_ + 1);
    if (it == log_.end() || it->second.status < Status::kC) {
      assign_pending();
      return;
    }
    ++last_exec_;
    execute(it->second);
    maybe_checkpoint();
  }
}

void Node::execute(Instance& inst) {
  inst.status = Status::kE;
  const msg::RequestPtr req = inst.req;
  if (!req || req->type == msg::ReqType::kNoOp) {
    event(std::format("executed seq={} no-op", inst.seq));
    return;
  }
  const std::string d = inst.digest;
  ExecResult cached;
  if (cached_result(*req, d, cached)) {
    // Exactly once: the same request landed at a second sequence number.
    event(std::format("seq={} is a duplicate of an executed request; not re-executed", inst.seq));
    remove_pending(d);
    send_reply(cached, false);
    return;
  }
  const auto ts = last_ts_.find(req->client);
  if (ts != last_ts_.end() && req->timestamp < ts->second) {
    event(std::format("seq={} carries a stale timestamp for {}; not executed", inst.seq, req->client));
    // The client has moved on, so nobody is waiting for this reply — but the
    // request has to leave the pending set all the same. Leaving it there keeps
    // the view-change timer running for a request that can never be executed,
    // which is an endless supply of view changes.
    remove_pending(d);
    return;
  }
  ExecResult res;
  res.client = req->client;
  res.timestamp = req->timestamp;
  if (msg::is_small_bank(req->type)) {
    res = execute_small_bank(*req);
  } else {
    switch (req->type) {
      case msg::ReqType::kTransfer:
        if (balances_[req->sender] >= req->amount && req->amount >= 0) {
          balances_[req->sender] -= req->amount;
          balances_[req->receiver] += req->amount;
          res.result = "SUCCESS";
        } else {
          res.result = "FAILED (insufficient balance)";
        }
        res.balance = balances_[req->sender];
        break;
      case msg::ReqType::kRead:
        res.result = "SUCCESS";
        res.balance = balances_[req->sender];
        break;
      default: break;
    }
  }
  applied_[d] = res;
  last_ts_[req->client] = req->timestamp;
  last_reply_[req->client] = res;
  ++stats_.executed;
  awaiting_view_progress_ = false;
  event(std::format("executed seq={} {} -> {} balance({})={}", inst.seq, req->str(), res.result, req->sender,
                    res.balance));
  remove_pending(d);
  send_reply(res, false);
}

// ---------------------------------------------------------------------------
// View change
// ---------------------------------------------------------------------------

void Node::arm_timer() {
  if (timer_armed_ || byz_.crash || !alive_) return;
  if (!view_changing_ && !awaiting_view_progress_ && is_leader()) return;
  if (pending_.empty() && !view_changing_ && !awaiting_view_progress_) return;
  if (view_changing_) {
    const auto round = vc_msgs_.find(vc_target_);
    if (round == vc_msgs_.end() || round->second.size() < static_cast<std::size_t>(msg::kQuorum)) return;
  }
  ++timer_gen_;
  const int gen = timer_gen_;
  const int epoch = epoch_;
  const auto d = backed_off_timeout(base_to_, consecutive_);
  timer_armed_ = true;
  timer_id_ = loop_.after(d, [this, epoch, gen] { on_timeout(epoch, gen); });
}

void Node::stop_timer() {
  if (timer_armed_) {
    loop_.cancel(timer_id_);
    timer_armed_ = false;
  }
  ++timer_gen_;
}

void Node::on_timeout(int epoch, int gen) {
  if (epoch_ != epoch || timer_gen_ != gen || !alive_) return;
  timer_armed_ = false;
  int target = view_ + 1;
  if (view_changing_ && vc_target_ >= target) target = vc_target_ + 1;
  if (!view_changing_ && !awaiting_view_progress_ && is_leader()) return;
  if (pending_.empty() && !view_changing_ && !awaiting_view_progress_) return;
  if (view_changing_ || consecutive_ > 0 || !new_views_.empty()) ++consecutive_;
  event(std::format("timer expired with {} pending request(s); moving towards view {}", pending_.size(), target));
  begin_view_change(target);
}

// prepared_set collects the P set carried by a view-change message: everything
// the replica prepared *above* min_s. Entries at or below the latest stable
// checkpoint are covered by the certificate that travels with it, which is the
// whole point of carrying one.
std::vector<msg::Prepared> Node::prepared_set(int min_s) const {
  std::vector<msg::Prepared> out;
  for (const auto& [s, inst] : log_) {
    if (s <= min_s) continue;
    // The entry comes from what was prepared, not from the live status: see the
    // comment on Instance::prepared_view.
    if (!inst.prepared_pre_prep) continue;
    if (static_cast<int>(inst.prepared_proof.size()) < msg::kQuorum && inst.prepared_sig.empty()) continue;
    msg::Prepared p;
    p.seq = inst.seq;
    p.view = inst.prepared_view;
    p.digest = inst.prepared_digest;
    p.pre_prep = inst.prepared_pre_prep;
    p.prepares = inst.prepared_proof;
    p.thresh_sig = inst.prepared_sig;
    out.push_back(std::move(p));
  }
  return out;
}

void Node::begin_view_change(int target) {
  if (byz_.crash) {
    // A crashed replica does nothing that would advance the protocol.
    return;
  }
  if (target <= view_ || target <= vc_target_) return;
  awaiting_view_progress_ = false;
  vc_target_ = target;
  view_changing_ = true;
  vc_rounds_.push_back(target);
  auto vc = std::make_shared<msg::ViewChange>();
  vc->epoch = set_epoch_;
  vc->new_view = target;
  vc->min_s = chk_.stable_seq;
  vc->min_s_digest = chk_.stable_dig;
  vc->c = chk_.stable_cert;
  vc->p = prepared_set(vc->min_s);
  vc->fast_p = fast_prepared_set(vc->min_s);
  vc->from = id_;
  sign_into(*vc);
  ++stats_.view_changes_sent;
  if (checkpointing()) {
    event(std::format("VIEW-CHANGE to view {} with min-s={} and {} prepared certificate(s)", target, vc->min_s,
                      vc->p.size()));
  } else {
    event(std::format("VIEW-CHANGE to view {} with {} prepared certificate(s)", target, vc->p.size()));
  }
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kViewChange;
  env->from = id_;
  env->view_change = vc;
  broadcast(env);
  record_view_change(vc);
  stop_timer();
  arm_timer();
  maybe_send_new_view(target);
}

void Node::record_view_change(const msg::ViewChangePtr& vc) { vc_msgs_[vc->new_view][vc->from] = vc; }

bool Node::valid_view_change(const msg::ViewChange& vc) {
  if (!msg::is_replica(vc.from) || vc.new_view < 2 || vc.min_s < 0) return false;
  if (vc.epoch != set_epoch_) {
    ++stats_.stale_epoch;
    return false;
  }
  if (!keys::check(vc)) {
    bad_sig("VIEW-CHANGE");
    return false;
  }
  // min-s is only worth what its certificate proves, and the P set is only
  // allowed to omit what min-s covers.
  if (!valid_checkpoint_cert(vc.min_s, vc.min_s_digest, vc.c)) return false;
  std::set<int> seen_seq;
  for (const auto& p : vc.p) {
    if (!p.pre_prep) {
      ++stats_.rejected;
      return false;
    }
    if (p.seq <= vc.min_s || p.view >= vc.new_view || !seen_seq.insert(p.seq).second) {
      ++stats_.rejected;
      event(std::format("rejected VIEW-CHANGE from {}: P entry at seq={} is below min-s={}", vc.from, p.seq,
                        vc.min_s));
      return false;
    }
    if (p.pre_prep->seq != p.seq || p.pre_prep->digest != p.digest || p.pre_prep->view != p.view) {
      ++stats_.rejected;
      return false;
    }
    if (!valid_pre_prepare(*p.pre_prep)) return false;
    if (!valid_prepare_proof(p.view, p.seq, p.digest, p.prepares, p.thresh_sig)) return false;
  }
  return valid_fast_prepared_set(vc);
}

void Node::handle_view_change(const msg::ViewChangePtr& vc) {
  if (!vc || !valid_view_change(*vc)) return;
  if (vc->new_view <= view_) return;
  record_view_change(vc);
  adopt_cert(vc->min_s, vc->c);
  if (checkpointing()) {
    event(std::format("received VIEW-CHANGE for view {} from {} (min-s={})", vc->new_view, vc->from, vc->min_s));
  } else {
    event(std::format("received VIEW-CHANGE for view {} from {}", vc->new_view, vc->from));
  }

  // PBFT liveness rule: on f+1 view-change messages for views above our own,
  // join the smallest of them even if our own timer has not expired.
  if (!byz_.crash) {
    std::map<std::string, int> by_sender;
    for (const auto& [v, m] : vc_msgs_) {
      if (v <= view_ || v <= vc_target_) continue;
      for (const auto& [sender, ignored] : m) {
        if (sender != id_) by_sender[sender] = std::max(by_sender[sender], v);
      }
    }
    if (by_sender.size() >= static_cast<std::size_t>(msg::kWeakQuorum)) {
      int best = std::numeric_limits<int>::max();
      for (const auto& [sender, target] : by_sender) best = std::min(best, target);
      event(std::format("f+1 view-change messages seen for view {}; joining", best));
      begin_view_change(best);
    }
  }
  arm_timer();
  maybe_send_new_view(vc->new_view);
}

void Node::maybe_send_new_view(int view) {
  if (msg::leader_of(view) != id_ || new_view_sent_[view] || view <= view_ || view < vc_target_) return;
  auto& msgs = vc_msgs_[view];
  if (static_cast<int>(msgs.size()) < msg::kQuorum) return;
  if (byz_.crash) {
    event(std::format("crash attack: withheld NEW-VIEW for view {} ({} view-change messages logged)", view,
                      msgs.size()));
    new_view_sent_[view] = true;
    return;
  }
  std::vector<std::string> froms;
  froms.reserve(msgs.size());
  for (const auto& [from, vc] : msgs) froms.push_back(from);
  if (static_cast<int>(froms.size()) > msg::kQuorum) froms.resize(static_cast<std::size_t>(msg::kQuorum));
  // Always include our own view-change message if we have one.
  if (msgs.count(id_) != 0 && std::find(froms.begin(), froms.end(), id_) == froms.end()) froms.back() = id_;

  std::vector<msg::ViewChangePtr> v;
  v.reserve(froms.size());
  for (const auto& f : froms) v.push_back(msgs[f]);

  auto signer = [this](const std::vector<std::uint8_t>& body) { return sign_msg_bytes(body); };
  auto o = build_o(set_epoch_, view, v, id_, signer);
  auto nv = std::make_shared<msg::NewView>();
  nv->epoch = set_epoch_;
  nv->view = view;
  nv->v = v;
  nv->o = o;
  nv->from = id_;
  sign_into(*nv);
  new_view_sent_[view] = true;
  ++stats_.new_views_sent;
  event(std::format("NEW-VIEW {} with {} view-change message(s) and {} pre-prepare(s)", view, v.size(), o.size()));
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kNewView;
  env->from = id_;
  env->new_view = nv;
  broadcast(env);
  enter_new_view(nv);
}

// build_o reconstructs the O set of a new-view message: for every sequence
// number from min-s+1 to the highest prepared one, the request from the P-set
// entry with the highest view, or a no-op when nothing was prepared there.
// min-s is the highest stable checkpoint any view-change in v proves, and it is
// 0 -- so O starts at 1, PBFT's un-checkpointed case -- whenever no replica has
// a stable checkpoint yet.
std::vector<msg::PrePreparePtr> Node::build_o(int epoch, int view, const std::vector<msg::ViewChangePtr>& v,
                                              const std::string& from, const Signer& sign) {
  std::map<int, msg::Prepared> best;
  const int min_s = min_s_of(v);
  int max_s = min_s;
  for (const auto& vc : v) {
    if (!vc) continue;
    for (const auto& p : vc->p) {
      const auto it = best.find(p.seq);
      if (it == best.end() || p.view > it->second.view) best[p.seq] = p;
    }
  }
  merge_fast_candidates(v, best);
  for (const auto& [seq, p] : best) max_s = std::max(max_s, seq);
  std::vector<msg::PrePreparePtr> o;
  o.reserve(static_cast<std::size_t>(std::max(max_s - min_s, 0)));
  for (int s = min_s + 1; s <= max_s; ++s) {
    auto pp = std::make_shared<msg::PrePrepare>();
    pp->epoch = epoch;
    pp->view = view;
    pp->seq = s;
    pp->from = from;
    const auto it = best.find(s);
    if (it != best.end()) {
      pp->digest = it->second.digest;
      pp->req = it->second.pre_prep->req;
    } else {
      auto noop = msg::no_op_request();
      pp->digest = noop->digest;
      pp->req = noop;
    }
    if (sign) pp->sig = sign(pp->sign_bytes());
    o.push_back(std::move(pp));
  }
  return o;
}

void Node::handle_new_view(const msg::NewViewPtr& nv) {
  if (!nv) return;
  if (nv->from != msg::leader_of(nv->view)) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*nv)) {
    bad_sig("NEW-VIEW");
    return;
  }
  if (nv->view <= view_ || nv->view < vc_target_) return;
  if (static_cast<int>(nv->v.size()) < msg::kQuorum) {
    ++stats_.rejected;
    event(std::format("rejected NEW-VIEW {}: only {} view-change messages", nv->view, nv->v.size()));
    return;
  }
  std::set<std::string> seen;
  for (const auto& vc : nv->v) {
    if (!vc || vc->new_view != nv->view || seen.count(vc->from) != 0) {
      ++stats_.rejected;
      return;
    }
    if (!valid_view_change(*vc)) return;
    seen.insert(vc->from);
  }
  // Re-derive O and compare it with the one the new leader proposed.
  const auto want = build_o(set_epoch_, nv->view, nv->v, nv->from, nullptr);
  if (want.size() != nv->o.size()) {
    ++stats_.rejected;
    event(std::format("rejected NEW-VIEW {}: O has {} entries, expected {}", nv->view, nv->o.size(), want.size()));
    return;
  }
  for (std::size_t i = 0; i < want.size(); ++i) {
    if (!nv->o[i] || nv->o[i]->view != nv->view || want[i]->seq != nv->o[i]->seq || want[i]->digest != nv->o[i]->digest) {
      ++stats_.rejected;
      event(std::format("rejected NEW-VIEW {}: O entry {} does not match", nv->view, i));
      return;
    }
    if (!valid_pre_prepare(*nv->o[i])) return;
  }
  enter_new_view(nv);
}

void Node::enter_new_view(const msg::NewViewPtr& nv) {
  view_ = nv->view;
  awaiting_view_progress_ = true;
  equiv_next_base_ = 0;
  // Establish recovered slots and assignments before checkpoint callbacks can
  // drain pending work or allocate any fresh sequence number.
  view_changing_ = true;
  recovery_slots_.clear();
  vc_target_ = 0;
  assigned_.clear();
  for (const auto& pp : nv->o) {
    recovery_slots_.insert(pp->seq);
    if (id_ == nv->from && pp->req->type != msg::ReqType::kNoOp) assigned_[pp->digest] = pp->seq;
  }
  new_views_.push_back(nv);
  // consecutive_ is deliberately *not* cleared here. Installing a view is not
  // evidence that the timeout is long enough for this cluster; catching up is,
  // so remove_pending() clears it when the pending set empties. See README §5.1.
  //
  // The checkpoint certificates in V are adopted first. O starts above min-s,
  // so a replica whose own execution point is below min-s would otherwise have
  // a hole it can never fill: the requests between its execution point and
  // min-s are in nobody's O set. Adopting the certificates makes the replica
  // see f+1 matching checkpoints ahead of itself and fetch the state behind
  // them, which is exactly the case checkpointing exists for.
  const int min_s = min_s_of(nv->v);
  for (const auto& vc : nv->v)
    if (vc) adopt_cert(vc->min_s, vc->c);
  int max_s = min_s;
  for (const auto& pp : nv->o)
    if (pp->seq > max_s) max_s = pp->seq;
  seq_counter_ = std::max(max_s, last_exec_);
  if (checkpointing()) {
    event(std::format("entered view {} (leader {}), min-s={}, replaying {} pre-prepare(s)", nv->view, nv->from, min_s,
                      nv->o.size()));
  } else {
    event(std::format("entered view {} (leader {}), replaying {} pre-prepare(s)", nv->view, nv->from, nv->o.size()));
  }

  std::set<std::string> in_o;
  for (const auto& pp : nv->o) {
    in_o.insert(pp->digest);
    Instance* inst = instance_for(pp);
    if (inst == nullptr) continue;
    if (pp->req && pp->req->type != msg::ReqType::kNoOp) add_pending(pp->req);
    if (id_ == nv->from) {
      adopt_own_pre_prepare(pp);
    } else {
      send_prepare(*inst);
    }
  }
  view_changing_ = false;
  if (id_ == nv->from) {
    // The new leader orders whatever it already knows about and that the O set
    // did not cover.
    const std::vector<std::string> order = pending_order_;
    for (const auto& d : order) {
      if (in_o.count(d) != 0) continue;
      const auto it = pending_.find(d);
      if (it != pending_.end()) leader_assign(it->second);
    }
  } else {
    // Help the new leader: forward the requests we are still waiting for.
    const std::vector<std::string> order = pending_order_;
    for (const auto& d : order) {
      if (in_o.count(d) != 0) continue;
      const auto it = pending_.find(d);
      if (it == pending_.end()) continue;
      auto env = std::make_shared<msg::Envelope>();
      env->kind = msg::Kind::kRequest;
      env->from = id_;
      env->request = it->second;
      send(nv->from, std::move(env));
    }
  }
  try_execute();
  stop_timer();
  arm_timer();
}

}  // namespace node
