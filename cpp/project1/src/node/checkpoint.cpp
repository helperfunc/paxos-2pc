// The spec's first bonus part: checkpointing.
//
// Every checkpoint_period executed requests the leader takes the sequence
// number n of the last request reflected in its state, hashes that state, and
// sends <CHECKPOINT, n, d> to every replica. A replica that has executed n
// checks the digest against its own; one that is behind fetches the state
// itself with STATE-REQUEST / STATE-RESPONSE instead of replaying the log.
// Installing a checkpoint at n lets a replica throw away everything at or below
// n: log entries, the accept/commit bookkeeping that goes with them, and the
// new-view, prepare and promise material for those sequence numbers.
#include <cstdio>
#include <format>
#include <print>

#include "common/sha256.hpp"
#include "node/replica.hpp"

namespace pb::node {
namespace {

// entries_above copies the entries above seq. It copies rather than filtering
// in place, because the same vector may still be on its way to a peer inside an
// envelope.
std::vector<msg::LogEntry> entries_above(const std::vector<msg::LogEntry>& in, int seq) {
    std::vector<msg::LogEntry> out;
    for (const auto& e : in) {
        if (e.seq > seq) out.push_back(e);
    }
    return out;
}

}  // namespace

// state_digest is the SHA-256 of a canonical encoding of the replicated state:
// every key of the datastore with its balance in key order, followed by the
// per-client last-reply table (timestamp and result) in client order. Two
// replicas that have executed the same prefix of the log encode the same bytes
// and so produce the same digest. Both maps are std::map, so iteration is
// already in the sorted order the encoding needs.
std::string Replica::state_digest() const {
    std::string b;
    for (const auto& [k, v] : balances_) b += std::format("bal {}={}\n", k, v);
    for (const auto& [c, r] : last_rep_) b += std::format("rep {}={}:{}\n", c, r.ts, r.result);
    return sha256_hex(b);
}

// reply_records flattens the last-reply table for a state transfer.
std::vector<msg::ReplyRecord> Replica::reply_records() const {
    std::vector<msg::ReplyRecord> out;
    out.reserve(last_rep_.size());
    for (const auto& [c, r] : last_rep_) {  // std::map is already in client order
        out.push_back(msg::ReplyRecord{c, r.ts, r.result, r.ballot});
    }
    return out;
}

// maybe_checkpoint is called after every execution: once the leader's execution
// point has advanced a whole period past the last checkpoint it publishes a new
// one.
void Replica::maybe_checkpoint() {
    const int p = cfg_.checkpoint_period;
    if (!is_leader_ || p <= 0 || last_exec_ - chk_seq_ < p) return;
    const int seq = last_exec_;
    const std::string d = state_digest();
    if (cfg_.verbose) vlog(std::format("CHECKPOINT {} {}", seq, msg::short_digest(d)));
    msg::Envelope e;
    e.kind = msg::Kind::Checkpoint;
    e.seq = seq;
    e.digest = d;
    broadcast(e);
    install_checkpoint(seq, d, "made");
}

// install_checkpoint records a checkpoint at seq and discards everything it
// makes redundant.
void Replica::install_checkpoint(int seq, const std::string& digest, const std::string& how) {
    if (seq <= chk_seq_) return;
    chk_seq_ = seq;
    chk_digest_ = digest;
    chk_history_.push_back(msg::CheckpointRecord{seq, digest, cur_set_, how});
    std::erase_if(log_, [seq](const auto& kv) { return kv.first <= seq; });
    for (auto& v : views_) v.entries = entries_above(v.entries, seq);
    for (auto& [id, a] : acks_) a.entries = entries_above(a.entries, seq);
    buf_prepare_.clear();
    if (max_seq_ < seq) max_seq_ = seq;
    if (next_seq_ <= seq) next_seq_ = seq + 1;
}

void Replica::on_checkpoint(const msg::Envelope& e) {
    if (e.seq <= chk_seq_) return;
    if (e.seq == last_exec_) {
        const std::string d = state_digest();
        if (d != e.digest) {
            std::println(stderr,
                         "[{}] checkpoint {}: my digest {} does not match {} from {}; "
                         "requesting a state transfer",
                         id_, e.seq, msg::short_digest(d), msg::short_digest(e.digest), e.from);
            request_state(e.seq, e.from);
            return;
        }
        install_checkpoint(e.seq, e.digest, "verified");
        return;
    }
    if (e.seq < last_exec_) {
        // We are past the checkpoint, so we cannot recompute the state as it was
        // at e.seq and cannot check the digest; the instances it covers are
        // executed, so the checkpoint is safe to install anyway.
        install_checkpoint(e.seq, e.digest, "adopted");
        return;
    }
    // Behind the checkpoint: fetch the state instead of the log.
    request_state(e.seq, e.from);
}

// request_state asks for the state up to seq. It goes to the node that told us
// about the checkpoint if we know one, and to everybody otherwise, because any
// node that has executed seq can answer.
//
// Asking for a sequence number we have executed ourselves means we are
// repairing state that failed its digest check, so the answer is installed even
// though it does not move the execution point forward.
void Replica::request_state(int seq, const std::string& from) {
    if (seq <= last_exec_) state_repair_ = true;
    if (seq > want_state_) want_state_ = seq;
    msg::Envelope e;
    e.kind = msg::Kind::StateReq;
    e.seq = seq;
    if (!from.empty() && from != id_) {
        send(from, e);
        return;
    }
    broadcast(e);
}

// retry_state re-sends an outstanding state request on the catch-up tick, so
// that a state transfer still completes if the node it asked has died.
void Replica::retry_state() {
    if (want_state_ <= last_exec_) {
        want_state_ = 0;
        return;
    }
    msg::Envelope e;
    e.kind = msg::Kind::StateReq;
    e.seq = want_state_;
    broadcast(e);
}

void Replica::on_state_req(const msg::Envelope& e) {
    if (last_exec_ < e.seq || last_exec_ == 0) return;  // we do not have what was asked for
    msg::Envelope resp;
    resp.kind = msg::Kind::StateResp;
    resp.ballot = view_;
    resp.seq = last_exec_;
    resp.digest = state_digest();
    resp.balances = balances_;
    resp.replies = reply_records();
    send(e.from, resp);
}

void Replica::on_state_resp(const msg::Envelope& e) {
    adopt_view(e.ballot);
    if (e.seq < last_exec_ || (e.seq == last_exec_ && !state_repair_)) return;
    balances_ = e.balances;
    last_rep_.clear();
    for (const auto& r : e.replies) {
        msg::Envelope rep;
        rep.kind = msg::Kind::Reply;
        rep.from = id_;
        rep.ballot = r.ballot;
        rep.ts = r.ts;
        rep.client = r.client;
        rep.result = r.result;
        last_rep_[r.client] = rep;
    }
    last_exec_ = e.seq;
    // Anything we were waiting for that the transferred reply table already
    // answers is done.
    std::erase_if(pending_, [this](const auto& kv) {
        auto last = last_rep_.find(kv.second.req.client);
        return last != last_rep_.end() && kv.second.req.ts <= last->second.ts;
    });
    if (cfg_.verbose) {
        vlog(std::format("installed state up to seq {} from {}", e.seq, e.from));
    }
    install_checkpoint(e.seq, e.digest, "state transfer");
    want_state_ = 0;
    state_repair_ = false;
    try_execute();
    update_timer();
}

}  // namespace pb::node
