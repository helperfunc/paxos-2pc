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
    auto db = store::Store::open(o.dir, o.id);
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
    n->reset(o.config);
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
    cfg_ = cfg;
    if (cfg_.per_cluster <= 0) {
        cfg_.per_cluster = 3;
    }
    if (cfg_.clusters <= 0) {
        cfg_.clusters = 3;
    }
    if (cfg_.items <= 0) {
        cfg_.items = 9000;
    }
    if (cfg_.start == 0) {
        cfg_.start = 10;
    }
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
    acks_.clear();
    seq_log_.clear();
    ca_log_.clear();
    votes_.clear();
    sent_.clear();
    ca_done_.clear();
    last_exec_ = 0;
    max_seq_ = 0;
    next_seq_ = 1;
    locks_.clear();
    wal_.clear();
    prep_.clear();
    done_.clear();
    live_txns_.clear();
    coords_.clear();
    parts_.clear();
    views_.clear();
    pending_.clear();
    reads_.clear();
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
    db_->reset(cfg_.items, cfg_.start, [this](int id) { return owns(id); });
}

void Node::send(const std::string& to, msg::Message m)
{
    if (failed_ || tr_ == nullptr) {
        return;
    }
    m.from = id_;
    m.to = to;
    m.cluster = cl_;
    m.epoch = cfg_.epoch;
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
    if (msg::is_admin(m.kind)) {
        handle_admin(m);
        return;
    }
    if (failed_) {
        return; // a disconnected node logs nothing and answers nothing
    }
    if (m.epoch != cfg_.epoch) {
        return; // left over from a previous test set: the flush voided it
    }
    if (!m.from.empty() && m.from == leader_) {
        last_leader_ = Clock::now();
    }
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
}

// tick drives every timer: elections, heartbeats, ACCEPT retransmission, the
// 2PC coordinator deadlines and deferred read-only replies.
void Node::tick()
{
    if (failed_) {
        // The timers of a failed node are stopped so its ballot cannot grow
        // while it is disconnected.
        return;
    }
    const TimePoint now = Clock::now();
    if (elect_at_ != TimePoint{} && now > elect_at_) {
        elect_at_ = {};
        if (!is_leader_ && (leader_.empty() || elapsed(now, last_leader_) > tm_.election)) {
            start_election();
        } else {
            replay_pending();
        }
    }
    if (!is_leader_ && !leader_.empty() && leader_ != id_ && elapsed(now, last_leader_) > tm_.election) {
        leader_.clear();
        // Elections are demand-driven: a cluster with nothing to do does not
        // elect a leader just because the old one went quiet.  Buffered client
        // or 2PC work is one demand; an in-doubt participant entry is the
        // other, and it is a demand no message will ever create, because the
        // transaction that raised it is already in this replica's log.
        // Without this the termination protocol would stop dead the moment the
        // participant's own leader failed.
        if (!pending_.empty() || in_doubt_participant()) {
            schedule_election();
        }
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
}

void Node::schedule_election()
{
    if (is_leader_ || elect_at_ != TimePoint{}) {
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
    if (pending_.size() > 4096) {
        return;
    }
    pending_.push_back(m);
    schedule_election();
}

// ---------------------------------------------------------- administration --

void Node::handle_admin(const msg::Message& m)
{
    msg::Message rep;
    rep.kind = msg::Kind::AdminReply;
    rep.req_id = m.req_id;
    rep.ok = true;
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
        const auto v = db_->get(id);
        rep.ok = v.has_value();
        rep.balance = v.value_or(0);
        rep.items = {id};
        rep.values = {rep.balance};
        break;
    }
    case msg::Kind::AdminPrintDB: {
        rep.items = db_->modified();
        rep.values.reserve(rep.items.size());
        for (int id : rep.items) {
            rep.values.push_back(db_->get(id).value_or(0));
        }
        rep.balance = db_->total();
        break;
    }
    case msg::Kind::AdminPrintView:
        rep.views = views_;
        break;
    case msg::Kind::AdminStatus: {
        rep.leader = leader_;
        rep.ballot = ballot_;
        rep.seq = last_exec_;
        rep.ok = is_leader_;
        rep.balance = db_->total();
        rep.items = locked_items();
        std::string locks;
        for (const auto& [item, holder] : locks_) {
            locks += (locks.empty() ? "" : " ") + std::to_string(item) + ":" + holder;
        }
        rep.text = std::format("failed={} leader={} ballot=({},{}) lastExec={} maxSeq={} locks=[{}]",
                               failed_, is_leader_, ballot_.round, ballot_.node, last_exec_, max_seq_, locks);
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
            if (auto v = db_->get(id)) {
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
        std::thread([] {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            std::exit(0);
        }).detach();
        return;
    default: break;
    }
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
