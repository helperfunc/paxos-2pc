#include "node/replica.hpp"

#include <algorithm>
#include <cstdio>
#include <format>
#include <print>

namespace pb::node {
namespace {

bool elapsed_at_least(const std::optional<TimePoint>& last, TimePoint now, Millis d) {
    return !last.has_value() || (now - *last) >= d;
}

}  // namespace

std::string Instance::status() const {
    if (executed) return msg::kStatusExecuted;
    if (committed) return msg::kStatusCommitted;
    if (accepted) return msg::kStatusAccepted;
    return msg::kStatusNone;
}

void Config::defaults() {
    if (tick.count() == 0) tick = Millis(20);
    if (election_timeout.count() == 0) election_timeout = Millis(300);
    if (prepare_quiet.count() == 0) prepare_quiet = Millis(150);
    if (retransmit.count() == 0) retransmit = Millis(200);
    if (sync_every.count() == 0) sync_every = Millis(500);
    if (initial_balance == 0) initial_balance = 10;
}

Replica::Replica(Config cfg) : cfg_(std::move(cfg)) {
    cfg_.defaults();
    id_ = cfg_.id;
    idx_ = msg::node_index(cfg_.id);
    all_ = cfg_.peers;
    std::ranges::sort(all_);
    quorum_ = all_.size() / 2 + 1;
    rng_.seed(static_cast<std::uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count() +
        static_cast<long long>(idx_) * 7919));
    for (const auto& c : cfg_.clients) balances_[c] = cfg_.initial_balance;
    now_ = Clock::now();
}

// ------------------------------------------------------------------- plumbing

void Replica::send(const std::string& to, msg::Envelope e) {
    if (!live_ || !sender_) return;
    e.from = id_;
    sender_(to, e);
}

void Replica::broadcast(const msg::Envelope& e) {
    for (const auto& p : all_) {
        if (p != id_) send(p, e);
    }
}

void Replica::vlog(const std::string& text) const {
    if (!cfg_.verbose) return;
    std::println(stderr, "[{}] {}", id_, text);
}

std::string Replica::describe() const {
    return std::format("view={} leader={} lastExec={} maxSeq={} pending={}", view_.str(), leader_,
                       last_exec_, max_seq_, pending_.size());
}

Millis Replica::election_timeout() {
    const auto backoff = Millis(100 * std::min(attempts_, 8));
    std::uniform_int_distribution<long long> jitter(0, 199);
    return cfg_.election_timeout + backoff + Millis(jitter(rng_));
}

// Strategy 2 times one request, not the pending set as a whole. Once that
// request finishes, the oldest remaining arrival receives a fresh timeout.
// Unrelated completions and duplicate arrivals leave the owner's deadline alone.
void Replica::update_timer() {
    if (pending_.empty()) {
        timer_running_ = false;
        timer_request_.reset();
        deadline_ = TimePoint{};
        stalled_ = false;
        attempts_ = 0;
        return;
    }
    if (timer_running_ && timer_request_.has_value() && pending_.contains(*timer_request_)) {
        return;
    }
    const auto oldest = std::ranges::min_element(pending_, [](const auto& a, const auto& b) {
        return a.second.arrival < b.second.arrival;
    });
    timer_request_ = oldest->first;
    stalled_ = false;
    attempts_ = 0;
    timer_running_ = true;
    deadline_ = now_ + election_timeout();
}

std::vector<msg::LogEntry> Replica::accept_log() const {
    std::vector<msg::LogEntry> out;
    out.reserve(log_.size());
    for (const auto& [seq, inst] : log_) {  // std::map iterates in sequence order
        if (inst.accepted || inst.committed) {
            out.push_back(msg::LogEntry{inst.accept_b, inst.seq, inst.req});
        }
    }
    return out;
}

// seq_of finds the sequence number that already holds the given request key, or
// 0. It keeps a leader from proposing the same client request twice.
int Replica::seq_of(const std::string& key) const {
    for (const auto& [seq, inst] : log_) {
        if (!inst.req.noop && inst.req.key() == key) return seq;
    }
    return 0;
}

// -------------------------------------------------------------- control plane

void Replica::set_live(bool live, TimePoint now) {
    now_ = now;
    if (live_ == live) return;
    live_ = live;
    if (!live) {
        vlog("disconnected");
        timer_running_ = false;
        timer_request_.reset();
        deadline_ = TimePoint{};
        electing_ = false;
        elect_deadline_.reset();
        buf_prepare_.clear();
        return;
    }
    vlog("reconnected");
    // Resume as a backup: never assume we are still the leader.
    is_leader_ = false;
    electing_ = false;
    leader_.clear();
    stalled_ = false;
    attempts_ = 0;
    buf_prepare_.clear();
    timer_running_ = false;
    update_timer();
    send_sync();
}

msg::NodeStatus Replica::status() const {
    msg::NodeStatus s;
    s.id = id_;
    s.live = live_;
    s.is_leader = is_leader_;
    s.leader = leader_;
    s.ballot = view_;
    s.promised = promised_;
    s.last_exec = last_exec_;
    s.max_seq = max_seq_;
    s.pending = static_cast<int>(pending_.size());
    s.checkpoint = chk_seq_;
    s.balances = balances_;
    return s;
}

std::vector<msg::LogLine> Replica::log_lines() const {
    std::vector<msg::LogLine> out;
    out.reserve(log_.size());
    for (const auto& [seq, inst] : log_) {
        out.push_back(msg::LogLine{inst.seq, inst.accept_b, inst.req, inst.status(), inst.result});
    }
    return out;
}

// seq_status returns the A/C/E/X label for one sequence number. A sequence
// number a checkpoint has covered reports E: the instance itself has been
// discarded, but its execution is reflected in the checkpointed state.
std::string Replica::seq_status(int seq) const {
    if (seq <= chk_seq_) return msg::kStatusExecuted;
    auto it = log_.find(seq);
    if (it == log_.end()) return msg::kStatusNone;
    return it->second.status();
}

// ------------------------------------------------------------- entry points

void Replica::deliver(const msg::Envelope& e, TimePoint now) {
    if (!live_) return;  // disconnected: drop every inbound message
    now_ = now;
    if (cfg_.verbose) vlog(std::format("recv {}  [{}]", e.str(), describe()));
    switch (e.kind) {
        case msg::Kind::Request: on_request(e); break;
        case msg::Kind::Prepare: on_prepare(e); break;
        case msg::Kind::Ack: on_ack(e); break;
        case msg::Kind::NewView: on_new_view(e); break;
        case msg::Kind::Accept: on_accept(e); break;
        case msg::Kind::Accepted: on_accepted(e); break;
        case msg::Kind::Nack: on_nack(e); break;
        case msg::Kind::Commit: on_commit(e); break;
        case msg::Kind::Sync: on_sync(e); break;
        case msg::Kind::SyncResp: on_sync_resp(e); break;
        case msg::Kind::Checkpoint: on_checkpoint(e); break;
        case msg::Kind::StateReq: on_state_req(e); break;
        case msg::Kind::StateResp: on_state_resp(e); break;
        case msg::Kind::Reply: break;  // replicas never receive replies
    }
}

void Replica::tick(TimePoint now) {
    if (!live_) return;
    now_ = now;
    // Finish an election whose promise quorum has been collected.
    if (electing_ && elect_deadline_.has_value() && now >= *elect_deadline_) {
        become_leader();
    }
    // Election timer (spec strategy 2).
    if (timer_running_ && now >= deadline_) {
        on_timer_expired();
    }
    // Leader retransmission of uncommitted ACCEPTs and of recent COMMITs.
    if (is_leader_ && elapsed_at_least(last_retx_, now, cfg_.retransmit)) {
        last_retx_ = now;
        retransmit();
    }
    // Catch-up probe plus re-relay of pending requests to the leader.
    if (elapsed_at_least(last_sync_, now, cfg_.sync_every)) {
        last_sync_ = now;
        send_sync();
        relay_pending();
        // Re-ask for an outstanding state transfer: the node we asked may have
        // died, and any node that has the state can answer.
        if (want_state_ > 0) retry_state();
    }
}

// ----------------------------------------------------------- client requests

void Replica::on_request(const msg::Envelope& e) {
    const msg::Request& req = e.req;
    if (req.noop || req.client.empty()) return;
    // Exactly-once semantics: a request whose timestamp is not newer than the
    // last reply we sent this client is answered from the reply table and is
    // never executed again.
    auto last = last_rep_.find(req.client);
    if (last != last_rep_.end() && req.ts <= last->second.ts) {
        send(msg::kClientID, last->second);
        return;
    }
    if (req.txn.op == msg::kOpBalance) {
        // A read: the leader answers it from its own state, without consensus
        // and without an entry in the reply table (spec bonus 2).
        answer_balance(req);
        return;
    }
    note_request(req);
    if (is_leader_) {
        if (seq_of(req.key()) == 0) propose(req);
        return;
    }
    if (!leader_.empty() && leader_ != id_) {
        // Not the leader: relay to the leader and let our own election timer
        // run, so that a dead leader is eventually replaced.
        msg::Envelope relay;
        relay.kind = msg::Kind::Request;
        relay.req = req;
        send(leader_, relay);
        if (e.from == msg::kClientID) {
            // The client addressed us directly, so its hint is stale. Redirect
            // it with our current view so its next request goes straight to the
            // leader instead of taking this extra hop. A relay from a peer is
            // not redirected: the client never addressed us.
            msg::Envelope nack;
            nack.kind = msg::Kind::Nack;
            nack.high = view_;
            nack.client = req.client;
            send(msg::kClientID, nack);
        }
    }
}

// note_request records a request the replica is waiting to execute. An already
// running strategy-2 timer keeps timing its original request.
void Replica::note_request(const msg::Request& req) {
    if (req.noop || req.client.empty()) return;
    auto last = last_rep_.find(req.client);
    if (last != last_rep_.end() && req.ts <= last->second.ts) return;
    const std::string key = req.key();
    if (!pending_.contains(key)) {
        ++arrival_cnt_;
        pending_.emplace(key, PendingReq{req, arrival_cnt_});
    }
    update_timer();
}

std::vector<msg::Request> Replica::pending_sorted() const {
    std::vector<const PendingReq*> ps;
    ps.reserve(pending_.size());
    for (const auto& [key, p] : pending_) ps.push_back(&p);
    std::ranges::sort(ps, [](const PendingReq* a, const PendingReq* b) {
        return a->arrival < b->arrival;
    });
    std::vector<msg::Request> out;
    out.reserve(ps.size());
    for (const auto* p : ps) out.push_back(p->req);
    return out;
}

// relay_pending re-sends everything we are still waiting on to the current
// leader, so a request whose relay was lost - or that was outstanding across a
// view change - always reaches the new leader.
void Replica::relay_pending() {
    if (is_leader_ || leader_.empty() || leader_ == id_ || pending_.empty()) return;
    for (const auto& r : pending_sorted()) {
        msg::Envelope e;
        e.kind = msg::Kind::Request;
        e.req = r;
        send(leader_, e);
    }
}

void Replica::propose_pending() {
    for (const auto& r : pending_sorted()) {
        auto last = last_rep_.find(r.client);
        if (last != last_rep_.end() && r.ts <= last->second.ts) {
            pending_.erase(r.key());
            continue;
        }
        if (seq_of(r.key()) > 0) continue;
        propose(r);
    }
    update_timer();
}

// propose assigns the next sequence number to req and broadcasts ACCEPT. The
// leader does this without waiting for earlier instances, i.e. out of order.
void Replica::propose(const msg::Request& req) {
    const int seq = next_seq_++;
    if (seq > max_seq_) max_seq_ = seq;
    Instance inst;
    inst.seq = seq;
    inst.accept_b = view_;
    inst.req = req;
    inst.accepted = true;
    inst.votes.insert(id_);
    log_[seq] = std::move(inst);
    if (cfg_.verbose) vlog(std::format("propose seq={} {}", seq, req.str()));
    msg::Envelope e;
    e.kind = msg::Kind::Accept;
    e.ballot = view_;
    e.seq = seq;
    e.req = req;
    broadcast(e);
    check_commit(log_[seq]);
}

// ---------------------------------------------------------- leader election

void Replica::on_timer_expired() {
    stalled_ = true;
    const bool promised = flush_prepares();
    ++attempts_;
    deadline_ = now_ + election_timeout();
    if (promised || is_leader_ || pending_.empty()) return;
    if (!elapsed_at_least(last_prepare_, now_, cfg_.prepare_quiet)) {
        return;  // someone else is already trying; give them a chance
    }
    start_election();
}

void Replica::start_election() {
    int round = promised_.round;
    if (view_.round > round) round = view_.round;
    for (const auto& [seq, inst] : log_) {
        if (inst.accept_b.round > round) round = inst.accept_b.round;
    }
    const msg::Ballot b{round + 1, idx_};
    promised_ = b;
    electing_ = true;
    elect_b_ = b;
    elect_deadline_.reset();
    is_leader_ = false;
    if (leader_ == id_) leader_.clear();
    acks_.clear();
    acks_[id_] = AckInfo{accept_log(), chk_seq_};
    if (cfg_.verbose) vlog(std::format("PREPARE {}", b.str()));
    msg::Envelope e;
    e.kind = msg::Kind::Prepare;
    e.ballot = b;
    broadcast(e);
}

void Replica::on_prepare(const msg::Envelope& e) {
    last_prepare_ = now_;
    if (e.ballot.cmp(promised_) <= 0) {
        msg::Envelope nack;
        nack.kind = msg::Kind::Nack;
        nack.ballot = e.ballot;
        nack.high = promised_;
        send(e.from, nack);
        return;
    }
    if (defending()) {
        // Timer still running: buffer the prepare and answer the highest one
        // once the timer expires.
        buf_prepare_.push_back(e);
        return;
    }
    promise_to(e.ballot, e.from);
}

// flush_prepares answers the highest buffered prepare, if any is still useful.
bool Replica::flush_prepares() {
    if (buf_prepare_.empty()) return false;
    const msg::Envelope* best = nullptr;
    for (const auto& e : buf_prepare_) {
        if (e.ballot.cmp(promised_) <= 0) continue;
        if (best == nullptr || e.ballot.cmp(best->ballot) > 0) best = &e;
    }
    if (best == nullptr) {
        buf_prepare_.clear();
        return false;
    }
    const msg::Ballot b = best->ballot;
    const std::string to = best->from;
    buf_prepare_.clear();
    promise_to(b, to);
    return true;
}

void Replica::promise_to(const msg::Ballot& b, const std::string& to) {
    promised_ = b;
    electing_ = false;
    elect_deadline_.reset();
    is_leader_ = false;
    if (leader_ == id_) leader_.clear();
    if (cfg_.verbose) vlog(std::format("ACK {} -> {}", b.str(), to));
    msg::Envelope e;
    e.kind = msg::Kind::Ack;
    e.ballot = b;
    e.entries = accept_log();
    e.chk_seq = chk_seq_;
    send(to, e);
}

void Replica::on_ack(const msg::Envelope& e) {
    if (!electing_ || e.ballot.cmp(elect_b_) != 0) return;
    acks_[e.from] = AckInfo{e.entries, e.chk_seq};
    if (acks_.size() < quorum_) return;
    if (acks_.size() == all_.size()) {
        become_leader();
        return;
    }
    if (!elect_deadline_.has_value()) elect_deadline_ = now_ + kPromiseGrace;
}

// become_leader turns the promise quorum into a new-view message: for every
// sequence number from 1 to the highest one seen in the quorum it picks the
// value accepted under the highest ballot, and inserts a no-op where nobody in
// the quorum has a value.
void Replica::become_leader() {
    electing_ = false;
    elect_deadline_.reset();
    is_leader_ = true;
    view_ = elect_b_;
    if (elect_b_.cmp(promised_) > 0) promised_ = elect_b_;
    leader_ = id_;
    attempts_ = 0;
    stalled_ = false;

    // The new view starts above the highest checkpoint in the promise quorum:
    // everything at or below it is already reflected in the state, and no node
    // still keeps accept entries for it (spec bonus 1).
    int chk_high = chk_seq_;
    std::string chk_from;
    for (const auto& [from, a] : acks_) {
        if (a.chk > chk_high) {
            chk_high = a.chk;
            chk_from = from;
        }
    }
    std::map<int, msg::LogEntry> best;
    int max_s = std::max(last_exec_, chk_high);
    for (const auto& [from, a] : acks_) {
        for (const auto& en : a.entries) {
            if (en.seq <= chk_high) continue;
            auto it = best.find(en.seq);
            if (it == best.end() || en.ballot.cmp(it->second.ballot) > 0) best[en.seq] = en;
            if (en.seq > max_s) max_s = en.seq;
        }
    }
    std::vector<msg::LogEntry> entries;
    entries.reserve(static_cast<std::size_t>(std::max(max_s - chk_high, 0)));
    for (int s = chk_high + 1; s <= max_s; ++s) {
        msg::Request req;
        req.noop = true;
        auto it = best.find(s);
        if (it != best.end()) req = it->second.req;
        entries.push_back(msg::LogEntry{view_, s, req});
    }
    views_.push_back(msg::ViewRecord{cur_set_, view_, entries, "sent", chk_high});
    if (cfg_.verbose) {
        vlog(std::format("NEW-VIEW {} with {} entries above checkpoint {}", view_.str(),
                         entries.size(), chk_high));
    }
    msg::Envelope nv;
    nv.kind = msg::Kind::NewView;
    nv.ballot = view_;
    nv.entries = entries;
    nv.chk_seq = chk_high;
    broadcast(nv);

    for (const auto& en : entries) {
        if (Instance* inst = adopt_or_null(view_, en.seq, en.req)) {
            inst->votes.clear();
            inst->votes.insert(id_);
        }
        note_request(en.req);
    }
    next_seq_ = max_s + 1;
    if (chk_high > last_exec_) {
        // We are behind the checkpoint the quorum agreed on and cannot execute
        // up to it from our own log; fetch the state.
        request_state(chk_high, chk_from);
    }
    try_execute();
    propose_pending();
    last_retx_.reset();
}

void Replica::on_new_view(const msg::Envelope& e) {
    if (e.ballot.cmp(promised_) < 0) return;
    promised_ = e.ballot;
    view_ = e.ballot;
    leader_ = e.ballot.leader_id();
    is_leader_ = false;
    electing_ = false;
    elect_deadline_.reset();
    attempts_ = 0;
    stalled_ = false;
    views_.push_back(msg::ViewRecord{cur_set_, e.ballot, e.entries, "received", e.chk_seq});
    if (e.chk_seq > last_exec_) {
        // The new view starts above a checkpoint we do not have: the spec's "it
        // may be missing some request message or a checkpoint" case. Fetch the
        // state from the new leader.
        request_state(e.chk_seq, e.from);
    }
    // Send an accepted message for every entry, even entries we had already
    // accepted in an earlier view.
    for (const auto& en : e.entries) {
        if (en.seq <= chk_seq_) continue;  // our own checkpoint already covers it
        adopt(e.ballot, en.seq, en.req);
        note_request(en.req);
        msg::Envelope acc;
        acc.kind = msg::Kind::Accepted;
        acc.ballot = e.ballot;
        acc.seq = en.seq;
        acc.req = en.req;
        send(e.from, acc);
    }
    try_execute();
    relay_pending();
    update_timer();
}

// -------------------------------------------------------- normal operation

void Replica::on_accept(const msg::Envelope& e) {
    if (e.ballot.cmp(promised_) < 0) {
        // Stale leader: tell it about the higher ballot so it steps down.
        msg::Envelope nack;
        nack.kind = msg::Kind::Nack;
        nack.ballot = e.ballot;
        nack.high = promised_;
        send(e.from, nack);
        return;
    }
    adopt_view(e.ballot);
    if (e.seq <= chk_seq_) return;  // a checkpoint already covers this sequence number
    adopt(e.ballot, e.seq, e.req);
    note_request(e.req);
    msg::Envelope acc;
    acc.kind = msg::Kind::Accepted;
    acc.ballot = e.ballot;
    acc.seq = e.seq;
    acc.req = e.req;
    send(e.from, acc);
    maybe_sync();
}

void Replica::on_accepted(const msg::Envelope& e) {
    if (!is_leader_ || e.ballot.cmp(view_) != 0) return;
    auto it = log_.find(e.seq);
    if (it == log_.end()) return;
    it->second.votes.insert(id_);
    it->second.votes.insert(e.from);
    check_commit(it->second);
}

void Replica::check_commit(Instance& inst) {
    if (inst.committed || inst.votes.size() < quorum_) return;
    inst.committed = true;
    if (cfg_.verbose) vlog(std::format("COMMIT seq={} {}", inst.seq, inst.req.str()));
    msg::Envelope e;
    e.kind = msg::Kind::Commit;
    e.ballot = view_;
    e.seq = inst.seq;
    e.req = inst.req;
    broadcast(e);
    try_execute();
}

void Replica::on_commit(const msg::Envelope& e) {
    if (e.ballot.cmp(promised_) < 0) return;
    adopt_view(e.ballot);
    commit_value(e.ballot, e.seq, e.req);
    note_request(e.req);
    try_execute();
    maybe_sync();
}

void Replica::on_nack(const msg::Envelope& e) {
    if (e.high.cmp(promised_) <= 0) return;
    promised_ = e.high;
    is_leader_ = false;
    electing_ = false;
    elect_deadline_.reset();
    if (leader_ == id_) leader_.clear();
}

// adopt_view follows a leader whose ballot is at least as high as ours. It
// never promotes this replica to leader: only become_leader does that, so a
// reconnected ex-leader stays a backup.
void Replica::adopt_view(const msg::Ballot& b) {
    if (b.cmp(promised_) > 0) promised_ = b;
    if (b.cmp(view_) < 0) return;
    if (b.cmp(view_) > 0) {
        view_ = b;
        electing_ = false;
        elect_deadline_.reset();
        attempts_ = 0;
        stalled_ = false;
    }
    if (b.leader_id() != id_) {
        const bool changed = leader_ != b.leader_id();
        leader_ = b.leader_id();
        is_leader_ = false;
        if (changed) {
            // We have just learned who leads this view. Hand it everything we
            // are still waiting on straight away instead of on the next
            // catch-up tick, so a request we picked up before we were
            // disconnected reaches the new leader while it can still be
            // proposed.
            relay_pending();
        }
    } else if (!is_leader_) {
        leader_.clear();  // we are not really the leader of this ballot any more
    }
}

// adopt records an accepted value at seq. A committed value is never
// overwritten.
Instance& Replica::adopt(const msg::Ballot& b, int seq, const msg::Request& req) {
    return *adopt_or_null(b, seq, req);
}

// adopt_or_null is adopt, except that it returns nullptr for a sequence number a
// checkpoint has discarded: those are never resurrected.
Instance* Replica::adopt_or_null(const msg::Ballot& b, int seq, const msg::Request& req) {
    if (seq <= chk_seq_) return nullptr;
    Instance& inst = log_[seq];
    inst.seq = seq;
    if (seq > max_seq_) max_seq_ = seq;
    if (inst.committed) return &inst;
    if (!inst.accepted || b.cmp(inst.accept_b) >= 0) {
        if (inst.accepted && b.cmp(inst.accept_b) > 0) inst.votes.clear();
        inst.accept_b = b;
        inst.req = req;
        inst.accepted = true;
    }
    return &inst;
}

void Replica::commit_value(const msg::Ballot& b, int seq, const msg::Request& req) {
    if (seq <= chk_seq_) return;  // discarded by a checkpoint; it is already in the state
    Instance& inst = log_[seq];
    inst.seq = seq;
    if (seq > max_seq_) max_seq_ = seq;
    if (inst.committed) return;
    inst.accept_b = b;
    inst.req = req;
    inst.accepted = true;
    inst.committed = true;
}

// try_execute applies committed instances in sequence order; an instance is
// only executed once every lower sequence number has been executed.
void Replica::try_execute() {
    for (;;) {
        auto it = log_.find(last_exec_ + 1);
        if (it == log_.end() || !it->second.committed) break;
        if (!it->second.executed) execute(it->second);
        ++last_exec_;
    }
    maybe_checkpoint();
    update_timer();
}

void Replica::execute(Instance& inst) {
    inst.executed = true;
    const msg::Request r = inst.req;
    if (r.noop) {
        inst.result = msg::kResultNoOp;
        return;
    }
    auto last = last_rep_.find(r.client);
    if (last != last_rep_.end() && r.ts <= last->second.ts) {
        // Already answered for this client: do not apply the transfer a second
        // time.
        if (r.ts == last->second.ts) {
            // The same request committed at two sequence numbers; the client
            // already holds the reply this instance would produce.
            inst.result = last->second.result;
            pending_.erase(r.key());
            return;
        }
        // The client gave up on this request and moved on, and the newer
        // request committed first, so this one can never take effect. Tell the
        // client, so that no request ends without an outcome. The reply table
        // is left alone: it must keep the newest reply.
        inst.result = msg::kResultSuperseded;
        pending_.erase(r.key());
        if (cfg_.verbose) {
            vlog(std::format("execute seq={} {} -> {}", inst.seq, r.str(),
                             msg::kResultSuperseded));
        }
        if (is_leader_) {
            msg::Envelope rep;
            rep.kind = msg::Kind::Reply;
            rep.ballot = view_;
            rep.ts = r.ts;
            rep.client = r.client;
            rep.result = msg::kResultSuperseded;
            send(msg::kClientID, rep);
        }
        return;
    }
    std::string res = msg::kResultFailed;
    if (r.txn.op != msg::kOpTransfer) {
        res = apply_smallbank(r.txn);
    } else if (balances_[r.txn.from] >= r.txn.amt) {
        balances_[r.txn.from] -= r.txn.amt;
        balances_[r.txn.to] += r.txn.amt;
        res = msg::kResultSuccess;
    }
    inst.result = res;
    msg::Envelope rep;
    rep.kind = msg::Kind::Reply;
    rep.from = id_;
    rep.ballot = view_;
    rep.ts = r.ts;
    rep.client = r.client;
    rep.result = res;
    last_rep_[r.client] = rep;
    pending_.erase(r.key());
    if (cfg_.verbose) {
        vlog(std::format("execute seq={} {} -> {}", inst.seq, r.str(), res));
    }
    if (is_leader_) send(msg::kClientID, rep);
}

// retransmit re-sends ACCEPT for instances that are not committed yet and
// COMMIT for the committed ones. This is what lets an instance accepted by a
// minority complete once enough replicas reconnect.
void Replica::retransmit() {
    for (int s = last_exec_ + 1; s <= max_seq_; ++s) {
        auto it = log_.find(s);
        if (it == log_.end()) continue;
        msg::Envelope e;
        e.kind = it->second.committed ? msg::Kind::Commit : msg::Kind::Accept;
        e.ballot = view_;
        e.seq = s;
        e.req = it->second.req;
        broadcast(e);
    }
}

// ------------------------------------------------------------------ catch-up

// send_sync asks every peer for committed instances at or above our first
// missing sequence number. Peers stay silent when they have nothing to add, so
// a converged system generates no catch-up traffic at all.
void Replica::send_sync() {
    if (!live_) return;
    msg::Envelope e;
    e.kind = msg::Kind::Sync;
    e.from_seq = last_exec_ + 1;
    broadcast(e);
}

void Replica::maybe_sync() {
    if (max_seq_ > last_exec_ + 1 && elapsed_at_least(last_sync_, now_, Millis(100))) {
        last_sync_ = now_;
        send_sync();
    }
}

void Replica::on_sync(const msg::Envelope& e) {
    int from = e.from_seq;
    if (from < 1) from = 1;
    if (from > last_exec_) return;
    if (from <= chk_seq_) {
        // What it is asking for has been checkpointed away. Offer it the
        // checkpoint instead, so that it fetches the state rather than the log
        // (spec bonus 1).
        msg::Envelope cp;
        cp.kind = msg::Kind::Checkpoint;
        cp.seq = chk_seq_;
        cp.digest = chk_digest_;
        send(e.from, cp);
        return;
    }
    std::vector<msg::LogEntry> entries;
    for (int s = from; s <= last_exec_ && static_cast<int>(entries.size()) < kSyncBatch; ++s) {
        auto it = log_.find(s);
        if (it == log_.end() || !it->second.committed) continue;
        entries.push_back(msg::LogEntry{it->second.accept_b, s, it->second.req});
    }
    if (entries.empty()) return;
    msg::Envelope resp;
    resp.kind = msg::Kind::SyncResp;
    resp.ballot = view_;
    resp.entries = std::move(entries);
    send(e.from, resp);
}

void Replica::on_sync_resp(const msg::Envelope& e) {
    adopt_view(e.ballot);
    for (const auto& en : e.entries) {
        commit_value(en.ballot, en.seq, en.req);
        note_request(en.req);
    }
    try_execute();
}

void Replica::set_election(msg::Ballot b, std::map<std::string, AckInfo> acks) {
    electing_ = true;
    elect_b_ = b;
    acks_ = std::move(acks);
}

}  // namespace pb::node
