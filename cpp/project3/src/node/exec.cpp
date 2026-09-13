#include <format>
#include <vector>

#include "node/node.hpp"

namespace node {

// ------------------------------------------------------------ lock table --

void Node::lock(int id, const std::string& txn)
{
    if (id > 0 && owns(id)) {
        locks_[id] = txn;
        vlog(std::format("lock {} by {}", id, txn));
    }
}

void Node::release(const std::string& txn)
{
    for (auto it = locks_.begin(); it != locks_.end();) {
        if (it->second == txn) {
            vlog(std::format("unlock {} by {}", it->first, txn));
            it = locks_.erase(it);
        } else {
            ++it;
        }
    }
}

// ------------------------------------------------------- client interface --

// reply answers the client.  reason is empty unless it refines an aborted
// status; the client uses it to decide whether re-submitting is worth while.
void Node::reply(const msg::Txn& t, const std::string& status, const std::string& reason, std::int64_t bal)
{
    if (t.client.empty()) {
        return;
    }
    msg::Message m;
    m.kind = msg::Kind::Reply;
    m.txn = t;
    m.status = status;
    m.reason = reason;
    m.balance = bal;
    m.leader = leader_;
    m.ballot = ballot_;
    send(t.client, std::move(m));
}

void Node::finish(const msg::Txn& t, const std::string& status, const std::string& reason, std::int64_t bal)
{
    done_[t.id] = Outcome{status, reason, bal};
    live_txns_.erase(t.id);
    if (is_leader_) {
        reply(t, status, reason, bal);
    }
}

// on_request is the client entry point.  A replica that is not the leader
// forwards to the leader it knows, or triggers an election when there is none.
void Node::on_request(const msg::Message& m)
{
    const msg::Txn t = m.txn;
    if (auto it = done_.find(t.id); it != done_.end()) {
        // exactly-once: replay the cached reply
        reply(t, it->second.status, it->second.reason, it->second.balance);
        return;
    }
    // A sequential or eventual read is answered by whichever replica the client
    // happened to pick, out of that replica's own executed state.  It never
    // goes to the leader, never waits for the log to drain and never waits for
    // a lock, which is precisely what makes it cheap -- and possibly stale.
    if (t.stale()) {
        replica_read(t);
        return;
    }
    if (!can_propose()) {
        if (!leader_.empty() && leader_ != id_ && elapsed(Clock::now(), last_leader_) <= tm_.election) {
            send(leader_, m);
            reply(t, msg::kStatusNotLeader, "", 0);
            return;
        }
        buffer(m);
        return;
    }
    if (live_txns_.contains(t.id)) {
        return; // already in flight; the reply will follow
    }
    if (t.read_only) {
        if (cfg_.cluster_of(t.sender) != cl_) {
            reply(t, msg::kStatusNotLeader, "", 0);
            return;
        }
        start_read(t);
        return;
    }
    const int sc = cfg_.cluster_of(t.sender);
    const int rc = cfg_.cluster_of(t.receiver);
    if (sc != cl_) {
        reply(t, msg::kStatusNotLeader, "", 0);
        return;
    }
    if (sc == rc) {
        start_intra(t);
        return;
    }
    start_cross(t, rc);
}

// start_intra runs the single-cluster path: check the lock table, skip the
// transaction if either record is locked, otherwise lock both and replicate.
void Node::start_intra(const msg::Txn& t)
{
    if (locked(t.sender) || locked(t.receiver)) {
        vlog(std::format("skip {}: locked", t.id));
        done_[t.id] = Outcome{msg::kStatusAborted, msg::kReasonLocked, 0};
        reply(t, msg::kStatusAborted, msg::kReasonLocked, 0);
        return;
    }
    lock(t.sender, t.id);
    lock(t.receiver, t.id);
    const int seq = next_seq_++;
    live_txns_.insert(t.id);
    msg::Entry e;
    e.seq = seq;
    e.phase = msg::Phase::Intra;
    e.txn = t;
    propose(e);
    reply_accepted(t);
}

// reply_accepted answers an eventual-consistency write the moment its entry has
// been appended and its ACCEPT broadcast.  Consensus and execution carry on
// behind the reply; the real outcome lands in the reply cache, where a later
// read -- or the driver's end-of-set report -- picks it up.  Nothing is written
// to that cache here, so the final status still overwrites this one.
void Node::reply_accepted(const msg::Txn& t)
{
    if (msg::norm_level(t.level) != msg::kEventual) {
        return;
    }
    vlog(std::format("accepted {} without waiting for consensus", t.id));
    reply(t, msg::kStatusAccepted, "", 0);
}

// --------------------------------------------------------------- read-only --

// Eventual reads may use a replica's stale state, but a prepare is provisional:
// subtract its outstanding WAL deltas until the final C/A entry executes.
void Node::replica_read(const msg::Txn& t)
{
    auto v = db_->get(t.sender);
    if (v) {
        for (const auto& [id, deltas] : wal_) {
            (void)id;
            if (const auto it = deltas.find(t.sender); it != deltas.end()) {
                *v -= it->second;
            }
        }
    }
    const std::string st = v ? msg::kStatusReadOK : msg::kStatusNotLeader;
    done_[t.id] = Outcome{st, "", v.value_or(0)};
    reply(t, st, "", v.value_or(0));
}

void Node::start_read(const msg::Txn& t)
{
    if (!can_propose()) {
        return;
    }
    const auto now = Clock::now();
    PendingRead read;
    read.txn = t;
    read.wait_seq = next_seq_ - 1;
    read.deadline = now + tm_.read_wait;
    read.probe_id = ++read_probe_;
    read.ballot = ballot_;
    read.votes.insert(id_);
    reads_.push_back(std::move(read));
    probe_read(reads_.back(), now);
    tick_reads(now);
}

// Reads require a quorum response to a probe issued after this request, plus
// execution of the preceding log and release of the record's 2PC lock. A
// timeout abandons the attempt; it never makes a provisional value readable.
void Node::tick_reads(TimePoint now)
{
    if (!can_propose()) {
        reads_.clear();
        return;
    }
    std::vector<PendingRead> keep;
    std::vector<PendingRead> ready;
    keep.reserve(reads_.size());
    for (auto& read : reads_) {
        if (!(read.ballot == ballot_)) {
            continue;
        }
        const bool confirmed = static_cast<int>(read.votes.size()) >= quorum_;
        const bool drained = last_exec_ >= read.wait_seq && !locked(read.txn.sender);
        if (confirmed && drained) {
            ready.push_back(std::move(read));
        } else if (now < read.deadline) {
            if (!confirmed && elapsed(now, read.last_probe) >= tm_.heartbeat) {
                probe_read(read, now);
            }
            keep.push_back(std::move(read));
        }
    }
    reads_.swap(keep);
    for (const auto& read : ready) {
        const auto v = db_->get(read.txn.sender);
        const std::string st = v ? msg::kStatusReadOK : msg::kStatusNotLeader;
        done_[read.txn.id] = Outcome{st, "", v.value_or(0)};
        reply(read.txn, st, "", v.value_or(0));
    }
}

// ----------------------------------------------------------- execution ----

// exec_seq executes a sequenced entry (no-op, intra-shard transfer,
// cross-shard prepare, or a participant's standalone abort vote).
void Node::exec_seq(const msg::Entry& e)
{
    const msg::Txn t = e.txn;
    if (e.phase != msg::Phase::Noop && executed_txns_.contains(t.id)) {
        return;
    }
    if (e.phase != msg::Phase::Noop) {
        // A local admission refusal is not a chosen outcome. A later learned
        // instance for this request takes precedence over that cached reply.
        done_.erase(t.id);
    }
    switch (e.phase) {
    case msg::Phase::Noop:
        return;
    case msg::Phase::Intra: {
        const auto bal = db_->get(t.sender);
        std::string status = msg::kStatusFailed;
        if (bal && *bal >= t.amount) {
            std::map<int, std::int64_t> deltas;
            deltas[t.sender] -= t.amount;
            deltas[t.receiver] += t.amount;
            db_->apply(deltas);
            status = msg::kStatusSuccess;
        }
        release(t.id);
        finish(t, status, "", 0);
        break;
    }
    case msg::Phase::Prep:
        exec_prepare(e);
        break;
    case msg::Phase::Abrt:
        // A standalone participant abort vote: nothing to undo, the record was
        // never touched.  The leader reports the vote to the coordinator.
        if (e.abort_vote) {
            auto it = parts_.find(t.id);
            if (it == parts_.end()) {
                PartState p;
                p.txn = t;
                p.seq = e.seq;
                it = parts_.emplace(t.id, p).first;
            }
            it->second.voted = true;
            it->second.vote_abort = true;
            it->second.decided = true;
            done_[t.id] = Outcome{msg::kStatusAborted, msg::kReasonLocked, 0};
            if (is_leader_) {
                msg::Message vote;
                vote.kind = msg::Kind::TPCAbortVote;
                vote.txn = t;
                broadcast_cluster(cfg_.cluster_of(t.sender), vote);
            }
        }
        break;
    default:
        break;
    }
    if (e.phase != msg::Phase::Noop) {
        executed_txns_.insert(t.id);
    }
}

// exec_prepare applies the prepare phase of a cross-shard transaction: the
// coordinator cluster debits the sender, the participant cluster credits the
// receiver, both record an undo entry in the WAL and keep their locks.
void Node::exec_prepare(const msg::Entry& e)
{
    const msg::Txn t = e.txn;
    if (prep_.contains(t.id)) {
        return;
    }
    const int sc = cfg_.cluster_of(t.sender);
    const int rc = cfg_.cluster_of(t.receiver);
    if (sc == cl_) { // coordinator side
        lock(t.sender, t.id);
        const auto bal = db_->get(t.sender);
        if (bal && *bal >= t.amount) {
            db_->apply({{t.sender, -t.amount}});
            wal_[t.id] = {{t.sender, -t.amount}};
            prep_[t.id] = true;
        } else {
            prep_[t.id] = false;
        }
        if (is_leader_) {
            auto it = coords_.find(t.id);
            if (it == coords_.end()) {
                // A new leader inherited an in-doubt prepare entry.
                CoordState c;
                c.txn = t;
                c.seq = e.seq;
                c.part = rc;
                c.deadline = Clock::now();
                it = coords_.emplace(t.id, c).first;
            }
            it->second.own_done = true;
            it->second.own_ok = prep_[t.id];
        }
        return;
    }
    if (rc == cl_) { // participant side
        lock(t.receiver, t.id);
        db_->apply({{t.receiver, t.amount}});
        wal_[t.id] = {{t.receiver, t.amount}};
        prep_[t.id] = true;
        auto it = parts_.find(t.id);
        if (it == parts_.end()) {
            PartState p;
            p.txn = t;
            p.seq = e.seq;
            it = parts_.emplace(t.id, p).first;
        }
        it->second.prepared = true;
        if (is_leader_) {
            it->second.voted = true;
            msg::Message ok;
            ok.kind = msg::Kind::TPCPrepared;
            ok.txn = t;
            broadcast_cluster(sc, ok);
            // From the moment the vote is out we are in doubt: only the
            // coordinator may decide this transaction now.  Arm the
            // termination protocol, which stays silent as long as the
            // decision arrives within one period -- the ordinary case.
            PartState& p = it->second;
            if (!p.decided && !p.proposed && p.pending == msg::Kind::Unknown) {
                p.next_ask = Clock::now() + tm_.decision;
            }
        }
    }
}

// exec_ca executes the second consensus round of a cross-shard transaction.
void Node::exec_ca(const msg::Entry& e)
{
    const msg::Txn t = e.txn;
    const int sc = cfg_.cluster_of(t.sender);
    const int rc = cfg_.cluster_of(t.receiver);
    const bool commit = e.phase == msg::Phase::Cmt;
    if (commit) {
        // The prepare was the balance write. Before discarding its undo
        // record, verify that the database can still read our local item.
        const int item = sc == cl_ ? t.sender : t.receiver;
        if (!db_->read(item)) { throw store::Error("prepared item is missing from database"); }
    }
    if (!commit) {
        // Undo whatever the prepare phase applied, then release the locks.
        if (auto it = wal_.find(t.id); it != wal_.end()) {
            std::map<int, std::int64_t> neg;
            for (const auto& [id, d] : it->second) {
                neg[id] = -d;
            }
            db_->apply(neg);
        }
    }
    ca_waiting_.erase(e.seq);
    wal_.erase(t.id);
    release(t.id);

    std::string status = msg::kStatusSuccess;
    std::string reason;
    if (!commit) {
        status = msg::kStatusAborted;
        if (auto c = coords_.find(t.id); c != coords_.end() && c->second.part_aborted) {
            // The participant refused because the receiver was locked by
            // another in-flight transaction; the transfer is worth retrying.
            reason = msg::kReasonLocked;
        }
        if (auto p = prep_.find(t.id); p != prep_.end() && !p->second && sc == cl_) {
            status = msg::kStatusFailed; // the sender did not have the funds
            reason.clear();
        }
    }
    prep_.erase(t.id);

    if (sc == cl_) { // coordinator
        if (auto it = coords_.find(t.id); it != coords_.end()) {
            it->second.proposed = true;
            it->second.decided = true;
            it->second.decision = e.phase;
        }
        finish(t, status, reason, 0);
        if (is_leader_) {
            auto it = coords_.find(t.id);
            if (it == coords_.end()) {
                CoordState c;
                c.txn = t;
                c.seq = e.seq;
                c.part = rc;
                it = coords_.emplace(t.id, c).first;
            }
            it->second.proposed = true;
            it->second.decided = true;
            it->second.decision = e.phase;
            if (commit || !it->second.part_aborted) {
                send_decision(it->second, Clock::now());
            } else {
                it->second.acked = true;
            }
        }
        return;
    }
    if (rc == cl_) { // participant
        auto it = parts_.find(t.id);
        if (it == parts_.end()) {
            PartState p;
            p.txn = t;
            p.seq = e.seq;
            it = parts_.emplace(t.id, p).first;
        }
        it->second.decided = true;
        done_[t.id] = Outcome{status, reason, 0};
        if (is_leader_) {
            msg::Message ack;
            ack.kind = msg::Kind::TPCAck;
            ack.txn = t;
            ack.outcome = msg::phase_name(e.phase);
            broadcast_cluster(sc, ack);
        }
    }
}

} // namespace node
