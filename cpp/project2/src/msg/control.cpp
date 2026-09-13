#include "msg/control.hpp"

#include <algorithm>

namespace msg {

bool AttackSpec::any() const { return sign || crash || time || !dark.empty() || !equiv.empty(); }

bool AttackSpec::is_dark(const std::string& id) const {
  return std::find(dark.begin(), dark.end(), id) != dark.end();
}

bool AttackSpec::is_equiv_target(const std::string& id) const {
  return std::find(equiv.begin(), equiv.end(), id) != equiv.end();
}

namespace {

void write_strings(common::Writer& w, const std::vector<std::string>& v) {
  w.count(v.size());
  for (const auto& s : v) w.str(s);
}

std::vector<std::string> read_strings(common::Reader& r) {
  const std::size_t n = r.count();
  std::vector<std::string> out;
  out.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) out.push_back(r.str());
  return out;
}

void write_ints(common::Writer& w, const std::vector<int>& v) {
  w.count(v.size());
  for (int x : v) w.i32(x);
}

std::vector<int> read_ints(common::Reader& r) {
  const std::size_t n = r.count();
  std::vector<int> out;
  out.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) out.push_back(r.i32());
  return out;
}

}  // namespace

void encode(common::Writer& w, const ControlReq& m) {
  w.str(m.op);
  w.i32(m.cfg.set_number);
  w.i32(m.cfg.epoch);
  w.boolean(m.cfg.alive);
  w.boolean(m.cfg.attacks.sign);
  w.boolean(m.cfg.attacks.crash);
  w.boolean(m.cfg.attacks.time);
  write_strings(w, m.cfg.attacks.dark);
  write_strings(w, m.cfg.attacks.equiv);
  w.i32(m.cfg.replica_timeout_ms);
  w.i32(m.cfg.delay_ms);
  w.i32(m.cfg.stall_ms);
  w.i32(m.cfg.stall_run_ms);
  w.i32(m.cfg.stall_after_sends);
  w.i32(m.cfg.stall_cycles);
  w.i32(m.cfg.checkpoint_period);
  w.i32(m.cfg.fast_path_wait_ms);
  w.boolean(m.cfg.threshold_signatures);
  w.i32(m.cfg.bench_accounts);
  w.i32(m.cfg.bench_checking);
  w.i32(m.cfg.bench_savings);
  w.boolean(m.cfg.verbose);
  w.i32(m.seq);
}

common::Result<ControlReq> decode_control_req(common::Reader& r) {
  ControlReq m;
  m.op = r.str();
  m.cfg.set_number = r.i32();
  m.cfg.epoch = r.i32();
  m.cfg.alive = r.boolean();
  m.cfg.attacks.sign = r.boolean();
  m.cfg.attacks.crash = r.boolean();
  m.cfg.attacks.time = r.boolean();
  m.cfg.attacks.dark = read_strings(r);
  m.cfg.attacks.equiv = read_strings(r);
  m.cfg.replica_timeout_ms = r.i32();
  m.cfg.delay_ms = r.i32();
  m.cfg.stall_ms = r.i32();
  m.cfg.stall_run_ms = r.i32();
  m.cfg.stall_after_sends = r.i32();
  m.cfg.stall_cycles = r.i32();
  m.cfg.checkpoint_period = r.i32();
  m.cfg.fast_path_wait_ms = r.i32();
  m.cfg.threshold_signatures = r.boolean();
  m.cfg.bench_accounts = r.i32();
  m.cfg.bench_checking = r.i32();
  m.cfg.bench_savings = r.i32();
  m.cfg.verbose = r.boolean();
  m.seq = r.i32();
  return common::finish(r, "CONTROL-REQ", std::move(m));
}

void encode(common::Writer& w, const ControlResp& m) {
  w.str(m.node);
  write_strings(w, m.lines);
  write_ints(w, m.balances);
  write_strings(w, m.clients);
  w.str(m.status);
  w.i32(m.view);
  w.boolean(m.alive);
  w.count(m.new_views.size());
  for (const auto& nv : m.new_views) {
    w.i32(nv.view);
    w.str(nv.leader);
    w.count(nv.view_changes.size());
    for (const auto& vc : nv.view_changes) {
      w.str(vc.from);
      w.i32(vc.new_view);
      w.i32(vc.min_s);
      w.str(vc.min_s_digest);
      w.i32(vc.num_c);
      w.count(vc.prepared.size());
      for (const auto& p : vc.prepared) {
        w.i32(p.seq);
        w.i32(p.view);
        w.str(p.digest);
        w.str(p.summary);
        w.i32(p.num_prepares);
      }
      w.count(vc.fast_votes.size());
      for (const auto& p : vc.fast_votes) {
        w.i32(p.seq);
        w.i32(p.view);
        w.str(p.digest);
        w.str(p.summary);
        w.i32(p.num_prepares);
      }
    }
    w.count(nv.o.size());
    for (const auto& o : nv.o) {
      w.i32(o.seq);
      w.str(o.digest);
      w.str(o.summary);
      w.boolean(o.no_op);
    }
  }
  write_ints(w, m.seqs);
  w.i32(m.stats.executed);
  w.i32(m.stats.pre_prepares_sent);
  w.i32(m.stats.view_changes_sent);
  w.i32(m.stats.new_views_sent);
  w.i32(m.stats.invalid_sigs);
  w.i32(m.stats.stale_epoch);
  w.i32(m.stats.dark_drops);
  w.i32(m.stats.rejected);
  w.i32(m.stats.checkpoints_sent);
  w.i32(m.stats.stable_checkpoint);
  w.i32(m.stats.state_transfers);
  w.i32(m.stats.states_served);
  w.i32(m.stats.fast_path_certs);
  w.i32(m.stats.fast_path_commits);
  w.i32(m.stats.slow_path_commits);
  w.i32(m.stats.fast_path_fallback);
  w.i32(m.stats.bad_shares);
  w.i32(m.stats.thresh_certs);
  w.i32(m.stats.cert_bytes_sum);
  w.i32(m.stats.cert_count);
  w.i32(m.checkpoints.period);
  w.i32(m.checkpoints.last_exec);
  w.i32(m.checkpoints.stable_seq);
  w.str(m.checkpoints.stable_digest);
  w.count(m.checkpoints.points.size());
  for (const auto& p : m.checkpoints.points) {
    w.i32(p.seq);
    w.str(p.digest);
    w.i32(p.matching);
    w.i32(p.total);
    w.boolean(p.stable);
    write_strings(w, p.signers);
  }
  write_strings(w, m.checkpoints.transfers);
  write_ints(w, m.bench_checking);
  write_ints(w, m.bench_savings);
}

common::Result<ControlResp> decode_control_resp(common::Reader& r) {
  ControlResp m;
  m.node = r.str();
  m.lines = read_strings(r);
  m.balances = read_ints(r);
  m.clients = read_strings(r);
  m.status = r.str();
  m.view = r.i32();
  m.alive = r.boolean();
  const std::size_t nvs = r.count();
  m.new_views.reserve(nvs);
  for (std::size_t k = 0; k < nvs && r.ok(); ++k) {
    NewViewDump nv;
    nv.view = r.i32();
    nv.leader = r.str();
    const std::size_t nvc = r.count();
    nv.view_changes.reserve(nvc);
    for (std::size_t j = 0; j < nvc && r.ok(); ++j) {
      ViewChangeDump vc;
      vc.from = r.str();
      vc.new_view = r.i32();
      vc.min_s = r.i32();
      vc.min_s_digest = r.str();
      vc.num_c = r.i32();
      const std::size_t np = r.count();
      vc.prepared.reserve(np);
      for (std::size_t q = 0; q < np && r.ok(); ++q) {
        PreparedDump p;
        p.seq = r.i32();
        p.view = r.i32();
        p.digest = r.str();
        p.summary = r.str();
        p.num_prepares = r.i32();
        vc.prepared.push_back(std::move(p));
      }
      const std::size_t nf = r.count();
      vc.fast_votes.reserve(nf);
      for (std::size_t q = 0; q < nf && r.ok(); ++q) {
        PreparedDump p;
        p.seq = r.i32();
        p.view = r.i32();
        p.digest = r.str();
        p.summary = r.str();
        p.num_prepares = r.i32();
        vc.fast_votes.push_back(std::move(p));
      }
      nv.view_changes.push_back(std::move(vc));
    }
    const std::size_t no = r.count();
    nv.o.reserve(no);
    for (std::size_t j = 0; j < no && r.ok(); ++j) {
      ODump o;
      o.seq = r.i32();
      o.digest = r.str();
      o.summary = r.str();
      o.no_op = r.boolean();
      nv.o.push_back(std::move(o));
    }
    m.new_views.push_back(std::move(nv));
  }
  m.seqs = read_ints(r);
  m.stats.executed = r.i32();
  m.stats.pre_prepares_sent = r.i32();
  m.stats.view_changes_sent = r.i32();
  m.stats.new_views_sent = r.i32();
  m.stats.invalid_sigs = r.i32();
  m.stats.stale_epoch = r.i32();
  m.stats.dark_drops = r.i32();
  m.stats.rejected = r.i32();
  m.stats.checkpoints_sent = r.i32();
  m.stats.stable_checkpoint = r.i32();
  m.stats.state_transfers = r.i32();
  m.stats.states_served = r.i32();
  m.stats.fast_path_certs = r.i32();
  m.stats.fast_path_commits = r.i32();
  m.stats.slow_path_commits = r.i32();
  m.stats.fast_path_fallback = r.i32();
  m.stats.bad_shares = r.i32();
  m.stats.thresh_certs = r.i32();
  m.stats.cert_bytes_sum = r.i32();
  m.stats.cert_count = r.i32();
  m.checkpoints.period = r.i32();
  m.checkpoints.last_exec = r.i32();
  m.checkpoints.stable_seq = r.i32();
  m.checkpoints.stable_digest = r.str();
  const std::size_t ncp = r.count();
  m.checkpoints.points.reserve(ncp);
  for (std::size_t k = 0; k < ncp && r.ok(); ++k) {
    CheckpointDump p;
    p.seq = r.i32();
    p.digest = r.str();
    p.matching = r.i32();
    p.total = r.i32();
    p.stable = r.boolean();
    p.signers = read_strings(r);
    m.checkpoints.points.push_back(std::move(p));
  }
  m.checkpoints.transfers = read_strings(r);
  m.bench_checking = read_ints(r);
  m.bench_savings = read_ints(r);
  return common::finish(r, "CONTROL-RESP", std::move(m));
}

}  // namespace msg
