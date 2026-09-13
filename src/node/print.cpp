// PrintLog and PrintView render structured data out of the replica's state.
// Nothing is scraped from stdout: the driver asks over the control channel and
// formats what comes back.
#include <format>

#include "common/hash.hpp"
#include "node/node.hpp"

namespace node {
namespace {

std::string join_comma(const std::vector<std::string>& xs) {
  std::string s;
  for (std::size_t i = 0; i < xs.size(); ++i) {
    if (i > 0) s += ", ";
    s += xs[i];
  }
  return s;
}

std::string describe_attacks(const msg::AttackSpec& a) {
  std::vector<std::string> parts;
  if (a.sign) parts.emplace_back("sign");
  if (a.crash) parts.emplace_back("crash");
  if (a.time) parts.emplace_back("time");
  if (!a.dark.empty()) parts.push_back("dark(" + join_comma(a.dark) + ")");
  if (!a.equiv.empty()) parts.push_back("equivocation(" + join_comma(a.equiv) + ")");
  if (parts.empty()) return "none";
  return "[" + join_comma(parts) + "]";
}

std::string request_summary(const msg::RequestPtr& req) { return req ? req->str() : std::string("<no-op>"); }

}  // namespace

// log_lines renders PrintLog for this replica: its header, its counters, one
// line per sequence number with the request metadata and the protocol stage it
// reached, the requests still pending, and the ordered event trace.
std::vector<std::string> Node::log_lines() const {
  std::vector<std::string> out;
  // live_in_set_, not alive_: the driver quiesces the replicas before it
  // collects their logs, so alive_ is false for all seven by the time this runs
  // and the header used to claim every replica had been dead. What the reader
  // needs is the liveness the set was configured with.
  out.push_back(std::format("node={} alive={} view={} leader={} byzantine={}", id_, live_in_set_, view_,
                            msg::leader_of(view_), describe_attacks(byz_)));
  out.push_back(std::format(
      "executed={} pre-prepares-sent={} view-changes-sent={} new-views-sent={} "
      "invalid-signatures-dropped={} foreign-epoch-drops={} in-dark-drops={} other-rejects={}",
      stats_.executed, stats_.pre_prepares_sent, stats_.view_changes_sent, stats_.new_views_sent,
      stats_.invalid_sigs, stats_.stale_epoch, stats_.dark_drops, stats_.rejected));
  // The certificate accounting belongs to the threshold-signature bonus and is
  // printed only when that is switched on; on a plain run a certificate is the
  // quorum of ed25519 votes it always was and there is nothing new to report.
  if (threshold_ && stats_.cert_count > 0) {
    out.push_back(std::format(
        "certificates-issued={} authentication=\"threshold signature\" mean-encoded-size={} bytes "
        "bad-shares-dropped={}",
        stats_.cert_count, stats_.cert_bytes_sum / stats_.cert_count, stats_.bad_shares));
  }
  if (fast_wait_.count() > 0) {
    out.push_back(std::format(
        "fast-path-wait={}ms full-certificates-issued={} committed-fast={} committed-slow={} fallbacks={}",
        fast_wait_.count(), stats_.fast_path_certs, stats_.fast_path_commits, stats_.slow_path_commits,
        stats_.fast_path_fallback));
  }
  if (chk_.period > 0) {
    out.push_back(std::format(
        "checkpoint-period={} checkpoints-sent={} stable-checkpoint={} state-transfers-in={} "
        "state-responses-served={}",
        chk_.period, stats_.checkpoints_sent, chk_.stable_seq, stats_.state_transfers, stats_.states_served));
  }

  if (log_.empty()) out.emplace_back("  (log is empty)");
  for (const auto& [s, inst] : log_) {
    std::string client = "-";
    std::int64_t ts = 0;
    if (inst.req) {
      client = inst.req->client;
      ts = inst.req->timestamp;
    }
    if (client.empty()) client = "-";
    // path= says which of the two ordering paths the instance took, and it
    // exists only because the fast path does. With the fast path off there is
    // one path, so the column is left out and the row is the row the plain
    // protocol always printed.
    const std::string path = fast_wait_.count() > 0 ? std::format("path={:<6} ", path_of(inst)) : std::string();
    out.push_back(std::format(
        "  seq={:<3} view={:<2} status={:<2} {}digest={} req={:<14} client={} ts={} "
        "prepares-collected={} commits-collected={} prepare-certificate={}",
        inst.seq, inst.view, status_label(inst.status), path, common::short_digest(inst.digest),
        request_summary(inst.req), client, ts, inst.prepares.size(), inst.commits.size(), inst.proof.size()));
  }
  if (!pending_.empty()) {
    std::vector<std::string> ds;
    for (const auto& d : pending_order_) {
      const auto it = pending_.find(d);
      if (it != pending_.end()) ds.push_back(it->second->str() + "@" + common::short_digest(d));
    }
    out.push_back("  pending (not yet executed): " + join_comma(ds));
  }
  if (!events_.empty()) {
    out.emplace_back("  events:");
    for (const auto& e : events_) out.push_back("    " + e);
  }
  return out;
}

// new_view_dumps renders every new-view message this replica holds, including
// the view-change messages that justified it and the full O set.
std::vector<msg::NewViewDump> Node::new_view_dumps() const {
  std::vector<msg::NewViewDump> out;
  for (const auto& nv : new_views_) {
    msg::NewViewDump d;
    d.view = nv->view;
    d.leader = nv->from;
    for (const auto& vc : nv->v) {
      msg::ViewChangeDump vd;
      vd.from = vc->from;
      vd.new_view = vc->new_view;
      vd.min_s = vc->min_s;
      vd.min_s_digest = common::short_digest(vc->min_s_digest);
      vd.num_c = static_cast<int>(vc->c.size());
      for (const auto& p : vc->p) {
        msg::PreparedDump pd;
        pd.seq = p.seq;
        pd.view = p.view;
        pd.digest = common::short_digest(p.digest);
        pd.summary = (p.pre_prep && p.pre_prep->req) ? p.pre_prep->req->str() : std::string("<unknown>");
        pd.num_prepares = static_cast<int>(p.prepares.size());
        vd.prepared.push_back(std::move(pd));
      }
      for (const auto& p : vc->fast_p) {
        msg::PreparedDump pd;
        pd.seq = p.vote->seq;
        pd.view = p.vote->view;
        pd.digest = common::short_digest(p.vote->digest);
        pd.summary = p.pre_prep->req->str();
        pd.num_prepares = 1;
        vd.fast_votes.push_back(std::move(pd));
      }
      d.view_changes.push_back(std::move(vd));
    }
    for (const auto& pp : nv->o) {
      msg::ODump od;
      const bool noop = !pp->req || pp->req->type == msg::ReqType::kNoOp;
      od.seq = pp->seq;
      od.digest = common::short_digest(pp->digest);
      od.summary = noop ? std::string("<no-op>") : pp->req->str();
      od.no_op = noop;
      d.o.push_back(std::move(od));
    }
    out.push_back(std::move(d));
  }
  return out;
}

// view_change_round_lines reports the view-change rounds this replica took part
// in. A round that produced no new-view message, because the designated leader
// was faulty, shows up here and nowhere else.
std::vector<std::string> Node::view_change_round_lines() const {
  std::vector<std::string> out;
  for (const auto& [v, senders] : vc_msgs_) {
    std::vector<std::string> froms;
    froms.reserve(senders.size());
    for (const auto& [from, vc] : senders) froms.push_back(from);
    bool installed = false;
    for (const auto& nv : new_views_)
      if (nv->view == v) installed = true;
    out.push_back(std::format(
        "view-change round for view {}: leader={} view-change messages from [{}] new-view installed={}", v,
        msg::leader_of(v), join_comma(froms), installed));
  }
  return out;
}

}  // namespace node
