#include "node/node.hpp"

#include <limits>
#include <tuple>
#include <thread>

namespace node {
namespace {
void message(common::Writer& w, const msg::Message& m) {
    common::Writer encoded;
    m.encode(encoded);
    const auto& b = encoded.bytes();
    w.str(std::string_view(reinterpret_cast<const char*>(b.data()), b.size()));
}
msg::Message message(common::Reader& r) {
    const auto bytes = r.str();
    const auto decoded = msg::Message::decode(std::as_bytes(std::span(bytes.data(), bytes.size())));
    if (!r.ok() || !decoded) { throw store::Error("invalid durable message"); }
    return *decoded;
}
void transaction(common::Writer& w, const msg::Txn& t) { msg::Message m; m.txn = t; message(w, m); }
msg::Txn transaction(common::Reader& r) { return message(r).txn; }
template<class Range> void integers(common::Writer& w, const Range& values) {
    w.u32(static_cast<std::uint32_t>(values.size()));
    for (const auto v : values) { w.integer(v); }
}
std::vector<int> integers(common::Reader& r) {
    std::vector<int> values;
    for (auto n = r.count(); n > 0; --n) { values.push_back(r.integer()); }
    return values;
}
}

std::vector<std::byte> Node::encode_state() const
{
    common::Writer w;
    w.str("shardbank-durable-v1");
    w.str(id_);
    msg::Message h;
    h.config = cfg_;
    h.ballot = promised_;
    h.seq = last_exec_;
    h.commit_upto = max_seq_;
    h.req_id = next_seq_;
    h.entries = snapshot_entries();
    h.views = views_;
    h.txn_ids.assign(executed_txns_.begin(), executed_txns_.end());
    message(w, h);
    w.integer(ballot_.round); w.integer(ballot_.node);
    w.boolean(failed_); w.i64(read_probe_);
    integers(w, ca_done_); integers(w, ca_waiting_); integers(w, db_->modified());
    w.u32(static_cast<std::uint32_t>(locks_.size()));
    for (const auto& [item, txn] : locks_) { w.integer(item); w.str(txn); }
    w.u32(static_cast<std::uint32_t>(wal_.size()));
    for (const auto& [txn, deltas] : wal_) {
        w.str(txn); w.u32(static_cast<std::uint32_t>(deltas.size()));
        for (const auto& [item, value] : deltas) { w.integer(item); w.i64(value); }
    }
    w.u32(static_cast<std::uint32_t>(prep_.size()));
    for (const auto& [txn, prepared] : prep_) { w.str(txn); w.boolean(prepared); }
    w.u32(static_cast<std::uint32_t>(done_.size()));
    for (const auto& [txn, result] : done_) {
        w.str(txn); w.str(result.status); w.str(result.reason); w.i64(result.balance);
    }
    w.u32(static_cast<std::uint32_t>(live_txns_.size()));
    for (const auto& txn : live_txns_) { w.str(txn); }
    w.u32(static_cast<std::uint32_t>(coords_.size()));
    for (const auto& [id, c] : coords_) {
        w.str(id); transaction(w, c.txn); w.integer(c.seq); w.integer(c.part);
        w.boolean(c.prepared); w.boolean(c.part_aborted); w.boolean(c.own_done); w.boolean(c.own_ok);
        w.boolean(c.proposed); w.boolean(c.decided); w.u8(static_cast<std::uint8_t>(c.decision)); w.boolean(c.acked);
    }
    w.u32(static_cast<std::uint32_t>(parts_.size()));
    for (const auto& [id, p] : parts_) {
        w.str(id); transaction(w, p.txn); w.integer(p.seq);
        w.boolean(p.prepared); w.boolean(p.voted); w.boolean(p.vote_abort);
        w.boolean(p.proposed); w.boolean(p.decided); w.u8(static_cast<std::uint8_t>(p.pending));
    }
    w.u32(static_cast<std::uint32_t>(pending_.size()));
    for (const auto& m : pending_) { message(w, m); }
    return w.take();
}

void Node::restore_state(const std::vector<std::byte>& state, bool restart)
{
    common::Reader r(state);
    if (r.str() != "shardbank-durable-v1" || r.str() != id_) {
        throw store::Error("durable snapshot identity/version mismatch");
    }
    const auto h = message(r);
    cfg_ = h.config;
    if (cfg_.clusters <= 0 || cfg_.per_cluster <= 0 || cfg_.items <= 0 || cfg_.start <= 0
        || cfg_.epoch < 0 || idx_ > static_cast<std::int64_t>(cfg_.clusters) * cfg_.per_cluster
        || h.seq < 0 || h.commit_upto < h.seq || h.req_id <= 0
        || h.req_id > std::numeric_limits<int>::max()) {
        throw store::Error("invalid durable configuration or execution cursor");
    }
    for (const auto& [item, cluster] : cfg_.overrides) {
        if (item <= 0 || item > cfg_.items || cluster <= 0 || cluster > cfg_.clusters) {
            throw store::Error("invalid durable shard mapping");
        }
    }
    cl_ = msg::cluster_of_node(idx_, cfg_.per_cluster);
    peers_ = msg::nodes_of(cl_, cfg_.per_cluster);
    quorum_ = cfg_.per_cluster / 2 + 1;
    promised_ = h.ballot;
    ballot_.round = r.integer(); ballot_.node = r.integer();
    if (promised_.round < 0 || ballot_.round < 0) { throw store::Error("invalid durable ballot"); }
    last_exec_ = h.seq; max_seq_ = h.commit_upto; next_seq_ = static_cast<int>(h.req_id);
    seq_log_.clear(); ca_log_.clear();
    for (const auto& e : h.entries) {
        if (e.seq <= 0 || (!e.second && e.seq > max_seq_) || e.ballot.round < 0) { throw store::Error("invalid durable log entry"); }
        auto& log = e.second ? ca_log_ : seq_log_;
        if (!log.emplace(e.seq, e).second) { throw store::Error("duplicate durable log entry"); }
    }
    views_ = h.views;
    executed_txns_ = {h.txn_ids.begin(), h.txn_ids.end()};
    failed_ = r.boolean(); read_probe_ = r.i64();
    if (read_probe_ < 0) { throw store::Error("invalid durable read probe"); }
    auto ids = integers(r); ca_done_ = {ids.begin(), ids.end()};
    ids = integers(r); ca_waiting_ = {ids.begin(), ids.end()};
    db_->restore_modified(integers(r));
    locks_.clear(); wal_.clear(); prep_.clear(); done_.clear(); live_txns_.clear();
    for (auto n = r.count(); n > 0; --n) { const int item = r.integer(); locks_[item] = r.str(); }
    for (auto n = r.count(); n > 0; --n) {
        const auto id = r.str();
        auto& deltas = wal_[id];
        for (auto k = r.count(); k > 0; --k) { const int item = r.integer(); deltas[item] = r.i64(); }
    }
    for (auto n = r.count(); n > 0; --n) { const auto id = r.str(); prep_[id] = r.boolean(); }
    for (auto n = r.count(); n > 0; --n) {
        const auto id = r.str(); Outcome value;
        value.status = r.str(); value.reason = r.str(); value.balance = r.i64(); done_[id] = value;
    }
    for (auto n = r.count(); n > 0; --n) { live_txns_.insert(r.str()); }
    coords_.clear(); parts_.clear();
    const auto now = Clock::now();
    for (auto n = r.count(); n > 0; --n) {
        const auto id = r.str(); CoordState c;
        c.txn = transaction(r); c.seq = r.integer(); c.part = r.integer();
        c.prepared = r.boolean(); c.part_aborted = r.boolean(); c.own_done = r.boolean(); c.own_ok = r.boolean();
        c.proposed = r.boolean(); c.decided = r.boolean(); c.decision = static_cast<msg::Phase>(r.u8()); c.acked = r.boolean();
        c.deadline = now + tm_.prepared; coords_[id] = c;
    }
    for (auto n = r.count(); n > 0; --n) {
        const auto id = r.str(); PartState p;
        p.txn = transaction(r); p.seq = r.integer();
        p.prepared = r.boolean(); p.voted = r.boolean(); p.vote_abort = r.boolean();
        p.proposed = r.boolean(); p.decided = r.boolean(); p.pending = static_cast<msg::Kind>(r.u8());
        p.next_ask = now + tm_.decision; parts_[id] = p;
    }
    pending_.clear();
    for (auto n = r.count(4096); n > 0; --n) { pending_.push_back(message(r)); }
    if (!r.ok() || r.left() != 0) { throw store::Error("corrupt durable snapshot"); }
    for (const auto seq : ca_done_) {
        if (seq > last_exec_ || !ca_log_.contains(seq) || !ca_log_.at(seq).committed) {
            throw store::Error("invalid durable decision marker");
        }
    }
    for (int seq = 1; seq <= last_exec_; ++seq) {
        if (!seq_log_.contains(seq) || !seq_log_.at(seq).committed) {
            throw store::Error("durable execution cursor crosses an unchosen entry");
        }
    }
    for (const auto& [id, deltas] : wal_) {
        if (!prep_.contains(id) || !prep_.at(id)) { throw store::Error("durable undo lacks prepared state"); }
        for (const auto& [item, delta] : deltas) {
            (void)delta;
            if (!db_->get(item) || !locks_.contains(item) || locks_.at(item) != id) {
                throw store::Error("durable undo lacks balance or lock");
            }
        }
    }
    if (restart) {
        // Persistent ballots constrain future elections; old leadership,
        // quorum votes and read certificates cannot authorize new work.
        is_leader_ = false; candidate_ = false; leader_.clear();
        promises_.clear(); votes_.clear(); sent_.clear(); reads_.clear();
        pending_prepare_.reset(); last_prepare_ = {}; elect_at_ = {};
        last_leader_ = {}; last_beat_ = {}; last_sync_ = {};
        stuck_exec_ = last_exec_; stuck_exec_at_ = now;
        stuck_ca_ = 0; stuck_ca_at_ = now; ca_scan_ = 0;
        storage_fault_.clear();
        if (!failed_) { schedule_election(); }
    }
}

void Node::durable_event(const std::function<void()>& action, const msg::Message* request)
{
    if (durable_event_) { action(); return; }
    // Faulted replicas remain inspectable; only FLUSH is allowed to reset them.
    const auto before = encode_state();
    const auto volatile_before = std::tuple{is_leader_, candidate_, leader_, promises_, votes_, sent_, reads_,
        elect_at_, last_leader_, last_beat_, pending_prepare_, last_prepare_, coords_, parts_};
    try {
        db_->begin_event();
        durable_event_ = true;
        shutdown_pending_ = false;
        durable_sends_.clear();
        action();
        const auto after = encode_state();
        db_->commit_event(id_, after, before != after);
        durable_event_ = false;
        auto sends = std::move(durable_sends_);
        durable_sends_.clear();
        for (auto& m : sends) { if (tr_ != nullptr) { const auto to = m.to; tr_->send(to, std::move(m)); } }
        if (shutdown_pending_) {
            shutdown_pending_ = false;
            std::thread([] {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                std::exit(0);
            }).detach();
        }
    } catch (const store::Error& e) {
        std::string error = e.what();
        durable_event_ = false; shutdown_pending_ = false; durable_sends_.clear();
        try { db_->rollback_event(); restore_state(before, false); }
        catch (const store::Error& rollback) { error += "; rollback: "; error += rollback.what(); }
        std::tie(is_leader_, candidate_, leader_, promises_, votes_, sent_, reads_, elect_at_, last_leader_,
                 last_beat_, pending_prepare_, last_prepare_, coords_, parts_) = volatile_before;
        fail_storage(error);
        if (request != nullptr && msg::is_admin(request->kind)) {
            msg::Message reply; reply.kind = msg::Kind::AdminReply; reply.req_id = request->req_id;
            reply.status = "storage_error"; reply.text = error; reply.ok = false;
            send_admin(request->from, std::move(reply));
        }
    }
}
} // namespace node
