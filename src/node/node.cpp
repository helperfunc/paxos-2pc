#include "node/node.hpp"

#include <cstdio>
#include <format>
#include <thread>
#include <utility>

namespace node {

std::expected<std::unique_ptr<Node>, std::string> Node::create(Options o)
{
    const int idx = msg::node_index(o.id);
    if (idx == 0) {
        return std::unexpected("node: bad id \"" + o.id + "\"");
    }
    auto db = store::Store::open(o.dir, o.id, o.durable || o.resume, o.resume);
    if (!db) {
        return std::unexpected(db.error());
    }
    std::unique_ptr<Node> n(new Node());
    n->id_ = o.id;
    n->idx_ = idx;
    n->tm_ = o.timers;
    n->dir_ = o.dir;
    n->verbose_ = o.verbose;
    n->db_ = std::move(*db);
    n->durable_ = o.durable || o.resume;
    try {
        if (o.resume) {
            n->restore_state(n->db_->load_state(o.id), true);
            if ((o.config.clusters > 0 && n->cfg_.clusters != o.config.clusters)
                || (o.config.per_cluster > 0 && n->cfg_.per_cluster != o.config.per_cluster)
                || (o.config.items > 0 && n->cfg_.items != o.config.items)
                || (o.config.start > 0 && n->cfg_.start != o.config.start)) {
                return std::unexpected("resume configuration differs from stored topology");
            }
        } else if (n->durable_) {
            n->db_->begin_event();
            n->reset(o.config);
            n->db_->commit_event(n->id_, n->encode_state());
        } else { n->reset(o.config); }
    } catch (const store::Error& e) {
        return std::unexpected(e.what());
    }
    return n;
}

Node::~Node() { stop(); }

void Node::start()
{
    if (started_) {
        return;
    }
    started_ = true;
    loop_.start(tm_.tick, [this] { tick(); });
}

void Node::stop()
{
    if (!started_) {
        return;
    }
    started_ = false;
    loop_.stop();
}

void Node::deliver(msg::Message&& m)
{
    loop_.post([this, m = std::move(m)]() mutable { handle(m); });
}

void Node::vlog(const std::string& text) const
{
    if (verbose_) {
        std::fprintf(stderr, "[%s] %s\n", id_.c_str(), text.c_str());
    }
}

// reset re-initialises every piece of per-test-set state.  It is the FLUSH
// operation: the database is recreated, and the log, locks, WAL, views,
// leadership and the client reply cache are all dropped.
void Node::reset(const msg::Config& cfg)
{
    msg::Config next = cfg;
    if (next.per_cluster <= 0) {
        next.per_cluster = 3;
    }
    if (next.clusters <= 0) {
        next.clusters = 3;
    }
    if (next.items <= 0) {
        next.items = 9000;
    }
    if (next.start == 0) {
        next.start = 10;
    }
    const int next_cluster = msg::cluster_of_node(idx_, next.per_cluster);
    // A failed FLUSH must retain the old protocol state and its undo records.
    db_->reset(next.items, next.start, [&](int id) { return next.cluster_of(id) == next_cluster; });
    cfg_ = std::move(next);
    cl_ = msg::cluster_of_node(idx_, cfg_.per_cluster);
    peers_ = msg::nodes_of(cl_, cfg_.per_cluster);
    quorum_ = cfg_.per_cluster / 2 + 1;

    promised_ = {};
    ballot_ = {};
    is_leader_ = false;
    leader_.clear();
    last_leader_ = {};
    candidate_ = false;
    promises_.clear();
    elect_at_ = {};
    pending_prepare_.reset();
    last_prepare_ = {};
    seq_log_.clear();
    ca_log_.clear();
    votes_.clear();
    sent_.clear();
    ca_done_.clear();
    ca_waiting_.clear();
    last_exec_ = 0;
    max_seq_ = 0;
    next_seq_ = 1;
    locks_.clear();
    wal_.clear();
    prep_.clear();
    done_.clear();
    executed_txns_.clear();
    live_txns_.clear();
    coords_.clear();
    parts_.clear();
    views_.clear();
    pending_.clear();
    reads_.clear();
    read_probe_ = 0;
    last_beat_ = {};
    last_sync_ = {};
    stuck_exec_ = 0;
    stuck_exec_at_ = {};
    stuck_ca_ = 0;
    stuck_ca_at_ = {};
    ca_scan_ = 0;
    failed_ = false;
    if (!cfg.live.empty()) {
        auto it = cfg.live.find(id_);
        failed_ = it == cfg.live.end() || !it->second;
    }
    storage_fault_.clear();
}

void Node::fail_storage(const std::string& error)
{
    if (storage_fault_.empty()) {
        storage_fault_ = error;
        std::fprintf(stderr, "[%s] storage error: %s\n", id_.c_str(), error.c_str());
    }
    // The chosen log and application state stay available for diagnosis. A
    // storage failure cannot be converted into a different consensus outcome.
    elect_at_ = {};
    candidate_ = false;
    is_leader_ = false;
}

void Node::send(const std::string& to, msg::Message m)
{
    if (failed_ || !storage_fault_.empty() || tr_ == nullptr) {
        return;
    }
    m.from = id_;
    m.to = to;
    m.cluster = cl_;
    m.epoch = cfg_.epoch;
    if (durable_event_) { durable_sends_.push_back(std::move(m)); return; }
    tr_->send(to, std::move(m));
}

// send_admin bypasses the failure check: the driver must be able to inspect a
// disconnected node (PrintBalance shows its stale balance).
void Node::send_admin(const std::string& to, msg::Message m)
{
    if (tr_ == nullptr) {
        return;
    }
    m.from = id_;
    m.to = to;
    m.cluster = cl_;
    m.epoch = cfg_.epoch;
    if (durable_event_) { durable_sends_.push_back(std::move(m)); return; }
    tr_->send(to, std::move(m));
}

void Node::broadcast(const msg::Message& m)
{
    for (const auto& p : peers_) {
        if (p == id_) {
            continue;
        }
        send(p, m);
    }
}

void Node::broadcast_cluster(int cl, const msg::Message& m)
{
    for (const auto& p : msg::nodes_of(cl, cfg_.per_cluster)) {
        send(p, m);
    }
}

// handle dispatches one message.  It runs on the loop thread.
void Node::handle(msg::Message& m)
{
    if (durable_) { durable_event([&] { handle_impl(m); }, &m); }
    else { handle_impl(m); }
}

void Node::handle_impl(msg::Message& m) try
{
    if (msg::is_admin(m.kind)) {
        handle_admin(m);
        return;
    }
    if (failed_ || !storage_fault_.empty()) {
        return; // a disconnected node logs nothing and answers nothing
    }
    if (m.epoch != cfg_.epoch) {
        return; // left over from a previous test set: the flush voided it
    }
    // Only validated leader messages renew silence in their handlers.
    // PREPARE from a previously promised candidate is not leader activity:
    // renewing here would defer every retry before its ballot is examined.
    switch (m.kind) {
    case msg::Kind::Prepare: on_prepare(m); break;
    case msg::Kind::Promise: on_promise(m); break;
    case msg::Kind::NewView: on_new_view(m); break;
    case msg::Kind::Accept: on_accept(m); break;
    case msg::Kind::Accepted: on_accepted(m); break;
    case msg::Kind::Commit: on_commit(m); break;
    case msg::Kind::Sync: on_sync(m); break;
    case msg::Kind::SyncRep: on_sync_reply(m); break;
    case msg::Kind::Heartbeat: on_heartbeat(m); break;
    case msg::Kind::HeartbeatAck: on_heartbeat_ack(m); break;
    case msg::Kind::Request: on_request(m); break;
    case msg::Kind::TPCPrepare:
    case msg::Kind::TPCPrepared:
    case msg::Kind::TPCAbortVote:
    case msg::Kind::TPCCommit:
    case msg::Kind::TPCAbort:
    case msg::Kind::TPCAck:
    case msg::Kind::TPCDecisionReq:
    case msg::Kind::TPCDecision:
        on_two_pc(m);
        break;
    default: break;
    }
} catch (const store::Error& e) {
    if (durable_) { throw; }
    fail_storage(e.what());
}

// tick drives every timer: elections, heartbeats, ACCEPT retransmission, the
// 2PC coordinator deadlines and deferred read-only replies.
void Node::tick()
{
    if (durable_) { durable_event([&] { tick_impl(); }); }
    else { tick_impl(); }
}

void Node::tick_impl() try
{
    if (failed_ || !storage_fault_.empty()) {
        // The timers of a failed node are stopped so its ballot cannot grow
        // while it is disconnected.
        return;
    }
    const TimePoint now = Clock::now();
    if (pending_prepare_ && elapsed(now, last_leader_) >= tm_.election) {
        const auto prepare = *pending_prepare_;
        pending_prepare_.reset();
        promise_prepare(prepare);
    }
    if (elect_at_ != TimePoint{} && now > elect_at_) {
        elect_at_ = {};
        if (!is_leader_ && !candidate_ && (leader_.empty() || elapsed(now, last_leader_) > tm_.election)) {
            start_election();
        } else if (!candidate_) {
            replay_pending();
        }
    }
    if (!is_leader_ && (!leader_.empty() || candidate_) && elapsed(now, last_leader_) > tm_.election) {
        leader_.clear();
        candidate_ = false;
        schedule_election();
    }
    if (is_leader_) {
        if (elapsed(now, last_beat_) >= tm_.heartbeat) {
            last_beat_ = now;
            msg::Message hb;
            hb.kind = msg::Kind::Heartbeat;
            hb.ballot = ballot_;
            hb.commit_upto = last_exec_;
            broadcast(hb);
        }
        retransmit(now);
        tick_coordinators(now);
    }
    tick_participants(now);
    tick_reads(now);
} catch (const store::Error& e) {
    if (durable_) { throw; }
    fail_storage(e.what());
}

void Node::schedule_election()
{
    // Buffered traffic must not reset phase one and discard its promises.
    // The election timeout above clears candidate_ before scheduling a retry.
    if (is_leader_ || candidate_ || elect_at_ != TimePoint{}) {
        return;
    }
    const int first = (cl_ - 1) * cfg_.per_cluster + 1;
    elect_at_ = Clock::now() + (idx_ - first) * tm_.elect_delay;
}

// replay_pending re-delivers buffered client and 2PC messages once leadership
// is settled.
void Node::replay_pending()
{
    if (pending_.empty()) {
        return;
    }
    std::vector<msg::Message> p;
    p.swap(pending_);
    for (auto& m : p) {
        if (m.kind == msg::Kind::Request) {
            on_request(m);
        } else {
            on_two_pc(m);
        }
    }
}

void Node::buffer(const msg::Message& m)
{
    if (pending_.size() >= 4096) {
        return;
    }
    pending_.push_back(m);
    schedule_election();
}

// ---------------------------------------------------------- administration --

void Node::handle_admin(const msg::Message& m) try
{
    msg::Message rep;
    rep.kind = msg::Kind::AdminReply;
    rep.req_id = m.req_id;
    rep.ok = true;
    if (!storage_fault_.empty() && (m.kind == msg::Kind::AdminRecover
        || m.kind == msg::Kind::AdminImport || m.kind == msg::Kind::AdminDelete
        || m.kind == msg::Kind::AdminSetMapping)) {
        throw store::Error(storage_fault_ + "; successful FLUSH required before resuming");
    }
    switch (m.kind) {
    case msg::Kind::AdminFlush:
        reset(m.config);
        rep.text = "flushed";
        break;
    case msg::Kind::AdminFail:
        failed_ = true;
        elect_at_ = {};
        candidate_ = false;
        is_leader_ = false;
        rep.text = "failed";
        break;
    case msg::Kind::AdminRecover:
        failed_ = false;
        candidate_ = false;
        is_leader_ = false;
        leader_.clear();
        last_leader_ = {};
        request_sync();
        rep.text = "recovered";
        break;
    case msg::Kind::AdminPrintBalance: {
        const int id = m.items.empty() ? 0 : m.items.front();
        const auto v = db_->read(id);
        rep.ok = v.has_value();
        rep.balance = v.value_or(0);
        rep.items = {id};
        rep.values = {rep.balance};
        break;
    }
    case msg::Kind::AdminPrintDB: {
        const auto stored = db_->snapshot();
        rep.items = db_->modified();
        rep.values.reserve(rep.items.size());
        for (int id : rep.items) {
            const auto value = stored.find(id);
            if (value == stored.end()) { throw store::Error("modified item is missing from database"); }
            rep.values.push_back(value->second);
        }
        for (const auto& [id, value] : stored) {
            (void)id;
            rep.balance += value;
        }
        break;
    }
    case msg::Kind::AdminPrintView:
        rep.views = views_;
        break;
    case msg::Kind::AdminStatus: {
        rep.config = cfg_;
        rep.leader = leader_;
        rep.ballot = ballot_;
        rep.seq = last_exec_;
        rep.commit_upto = max_seq_;
        rep.status = failed_ ? "failed" : (!pending_.empty() || !reads_.empty() || candidate_
                     || !locks_.empty() || last_exec_ != max_seq_) ? "busy" : "ready";
        rep.ok = is_leader_;
        for (const auto& [id, value] : db_->snapshot()) {
            (void)id;
            rep.balance += value;
        }
        rep.items = locked_items();
        std::string locks;
        for (const auto& [item, holder] : locks_) {
            locks += (locks.empty() ? "" : " ") + std::to_string(item) + ":" + holder;
        }
        rep.text = std::format("failed={} leader={} ballot=({},{}) lastExec={} maxSeq={} locks=[{}]",
                               failed_, is_leader_, ballot_.round, ballot_.node, last_exec_, max_seq_, locks);
        if (!storage_fault_.empty()) {
            rep.ok = false;
            rep.status = "storage_error";
            rep.text += " storage error: " + storage_fault_;
        }
        break;
    }
    case msg::Kind::AdminOutcome:
        // What became of transactions the client was only told "accepted" for.
        // The answer is the reply this replica would give a duplicate request:
        // the entry in the exactly-once cache, or "pending" while the
        // transaction is still working its way through consensus.
        rep.txn_ids = m.txn_ids;
        for (const auto& id : m.txn_ids) {
            auto it = done_.find(id);
            rep.statuses.push_back(it == done_.end() ? "pending" : it->second.status);
        }
        break;
    case msg::Kind::AdminExport:
        for (int id : m.items) {
            if (auto v = db_->read(id)) {
                rep.items.push_back(id);
                rep.values.push_back(*v);
            }
        }
        break;
    case msg::Kind::AdminImport: {
        std::map<int, std::int64_t> vals;
        for (std::size_t i = 0; i < m.items.size(); ++i) {
            if (i < m.values.size()) {
                vals[m.items[i]] = m.values[i];
            }
        }
        db_->put(vals);
        rep.ok = true;
        break;
    }
    case msg::Kind::AdminDelete:
        db_->del(m.items);
        rep.ok = true;
        break;
    case msg::Kind::AdminSetMapping:
        for (const auto& [item, cl] : m.config.overrides) {
            cfg_.overrides[item] = cl;
        }
        rep.ok = true;
        break;
    case msg::Kind::AdminShutdown:
        send_admin(m.from, rep);
        if (durable_event_) { shutdown_pending_ = true; return; }
        std::thread([] {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            std::exit(0);
        }).detach();
        return;
    default: break;
    }
    send_admin(m.from, std::move(rep));
} catch (const store::Error& e) {
    if (durable_) { throw; }
    fail_storage(e.what());
    msg::Message rep;
    rep.kind = msg::Kind::AdminReply;
    rep.req_id = m.req_id;
    rep.ok = false;
    rep.status = "storage_error";
    rep.text = e.what();
    send_admin(m.from, std::move(rep));
}

std::vector<int> Node::locked_items() const
{
    std::vector<int> out;
    out.reserve(locks_.size());
    for (const auto& [id, holder] : locks_) {
        (void)holder;
        out.push_back(id);
    }
    return out;
}

} // namespace node
