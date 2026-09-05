#include <format>

#include "node/node.hpp"

namespace node {

// send_decision broadcasts the 2PC outcome to the participant cluster.  It is
// repeated until an acknowledgment arrives.
void Node::send_decision(CoordState& c, TimePoint now)
{
    const msg::Kind k = c.decision == msg::Phase::Cmt ? msg::Kind::TPCCommit : msg::Kind::TPCAbort;
    c.last_send = now;
    c.sends++;
    vlog(std::format("2pc decision {} for {} to c{}", msg::kind_name(k), c.txn.id, c.part));
    msg::Message m;
    m.kind = k;
    m.txn = c.txn;
    m.seq = c.seq;
    broadcast_cluster(c.part, m);
}

// start_cross runs the coordinator side of a cross-shard transfer: check the
// lock and the balance, lock the sender, replicate a P entry and ask the
// participant cluster to prepare.
void Node::start_cross(const msg::Txn& t, int rc)
{
    if (locked(t.sender)) {
        vlog(std::format("skip {}: sender locked", t.id));
        done_[t.id] = Outcome{msg::kStatusAborted, msg::kReasonLocked, 0};
        reply(t, msg::kStatusAborted, msg::kReasonLocked, 0);
        return;
    }
    const auto bal = db_->get(t.sender);
    if (!bal || *bal < t.amount) {
        done_[t.id] = Outcome{msg::kStatusFailed, "", 0};
        reply(t, msg::kStatusFailed, "", 0);
        return;
    }
    lock(t.sender, t.id);
    const int seq = next_seq_++;
    live_txns_.insert(t.id);
    CoordState c;
    c.txn = t;
    c.seq = seq;
    c.part = rc;
    c.deadline = Clock::now() + tm_.prepared;
    coords_[t.id] = c;

    msg::Entry e;
    e.seq = seq;
    e.phase = msg::Phase::Prep;
    e.txn = t;
    propose(e);

    msg::Message prep;
    prep.kind = msg::Kind::TPCPrepare;
    prep.txn = t;
    broadcast_cluster(rc, prep);
}

// on_two_pc handles every cross-cluster message.  Cross-cluster traffic is
// addressed to the whole remote cluster because the sender cannot know which
// replica is currently the leader there; a replica that is not the leader
// forwards to the leader it knows, or triggers an election.
void Node::on_two_pc(const msg::Message& m)
{
    const msg::Txn t = m.txn;
    switch (m.kind) {
    case msg::Kind::TPCPrepare:
        if (!leader_or_defer(m)) {
            return;
        }
        on_prepare_request(t);
        break;
    case msg::Kind::TPCPrepared:
        if (auto it = coords_.find(t.id); it != coords_.end()) {
            it->second.prepared = true;
            tick_coordinators(Clock::now());
        }
        break;
    case msg::Kind::TPCAbortVote:
        if (auto it = coords_.find(t.id); it != coords_.end()) {
            it->second.part_aborted = true;
            tick_coordinators(Clock::now());
        }
        break;
    case msg::Kind::TPCCommit:
    case msg::Kind::TPCAbort:
        if (!leader_or_defer(m)) {
            return;
        }
        on_decision(m);
        break;
    case msg::Kind::TPCAck:
        if (auto it = coords_.find(t.id); it != coords_.end()) {
            it->second.acked = true;
        }
        break;
    case msg::Kind::TPCInquire:
        on_inquire(m);
        break;
    case msg::Kind::TPCOutcome: {
        auto it = parts_.find(t.id);
        if (it == parts_.end() || it->second.decided || it->second.proposed || !is_leader_) {
            return;
        }
        const msg::Phase ph = m.outcome == "C" ? msg::Phase::Cmt : msg::Phase::Abrt;
        it->second.proposed = true;
        it->second.inquire = false;
        msg::Entry e;
        e.seq = it->second.seq;
        e.phase = ph;
        e.second = true;
        e.txn = t;
        propose(e);
        break;
    }
    default:
        break;
    }
}

// leader_or_defer reports whether this replica may act on a cross-cluster
// message.  Otherwise it forwards or buffers it.
bool Node::leader_or_defer(const msg::Message& m)
{
    if (is_leader_) {
        return true;
    }
    if (!leader_.empty() && leader_ != id_ && elapsed(Clock::now(), last_leader_) <= tm_.election) {
        send(leader_, m);
        return false;
    }
    buffer(m);
    return false;
}

// on_prepare_request is the participant leader's reaction to PREPARE: lock the
// receiver and replicate a P record, or replicate an abort record when the
// receiver is already locked.
void Node::on_prepare_request(const msg::Txn& t)
{
    const int sc = cfg_.cluster_of(t.sender);
    if (auto it = parts_.find(t.id); it != parts_.end()) {
        // Duplicate PREPARE: repeat whatever vote we already made.
        if (it->second.vote_abort) {
            msg::Message m;
            m.kind = msg::Kind::TPCAbortVote;
            m.txn = t;
            broadcast_cluster(sc, m);
        } else if (it->second.prepared) {
            msg::Message m;
            m.kind = msg::Kind::TPCPrepared;
            m.txn = t;
            broadcast_cluster(sc, m);
        }
        return;
    }
    const int seq = next_seq_++;
    PartState p;
    p.txn = t;
    p.seq = seq;
    if (locked(t.receiver)) {
        p.vote_abort = true;
        parts_[t.id] = p;
        vlog(std::format("participant abort {}: receiver locked", t.id));
        msg::Entry e;
        e.seq = seq;
        e.phase = msg::Phase::Abrt;
        e.abort_vote = true;
        e.txn = t;
        propose(e);
        return;
    }
    parts_[t.id] = p;
    lock(t.receiver, t.id);
    msg::Entry e;
    e.seq = seq;
    e.phase = msg::Phase::Prep;
    e.txn = t;
    propose(e);
}

// on_decision is the participant leader's reaction to the 2PC outcome.
void Node::on_decision(const msg::Message& m)
{
    const msg::Txn t = m.txn;
    vlog(std::format("2pc decision {} received for {}", msg::kind_name(m.kind), t.id));
    const int sc = cfg_.cluster_of(t.sender);
    auto it = parts_.find(t.id);
    if (it == parts_.end()) {
        msg::Message ack;
        ack.kind = msg::Kind::TPCAck;
        ack.txn = t;
        if (!done_.contains(t.id)) {
            // We never saw the prepare: there is nothing to commit or undo.
            ack.outcome = "unknown";
        }
        broadcast_cluster(sc, ack);
        return;
    }
    PartState& p = it->second;
    if (p.decided || p.vote_abort) {
        msg::Message ack;
        ack.kind = msg::Kind::TPCAck;
        ack.txn = t;
        broadcast_cluster(sc, ack);
        return;
    }
    const msg::Phase ph = m.kind == msg::Kind::TPCCommit ? msg::Phase::Cmt : msg::Phase::Abrt;
    if (!p.prepared) {
        p.pending = m.kind; // our own prepare entry has not executed yet
        return;
    }
    if (p.proposed) {
        return;
    }
    p.proposed = true;
    p.inquire = false;
    msg::Entry e;
    e.seq = p.seq;
    e.phase = ph;
    e.second = true;
    e.txn = t;
    propose(e);
}

// on_inquire answers a participant that lost its coordinator mid-transaction.
void Node::on_inquire(const msg::Message& m)
{
    auto it = done_.find(m.txn.id);
    if (it == done_.end()) {
        return;
    }
    msg::Message rep;
    rep.kind = msg::Kind::TPCOutcome;
    rep.txn = m.txn;
    rep.outcome = it->second.status == msg::kStatusSuccess ? "C" : "A";
    send(m.from, std::move(rep));
}

// tick_coordinators applies the coordinator's decision rules and re-sends the
// outcome until the participant acknowledges it.
void Node::tick_coordinators(TimePoint now)
{
    for (auto& [id, c] : coords_) {
        (void)id;
        if (!c.proposed) {
            if (c.prepared && c.own_done && c.own_ok) {
                c.proposed = true;
                msg::Entry e;
                e.seq = c.seq;
                e.phase = msg::Phase::Cmt;
                e.second = true;
                e.txn = c.txn;
                propose(e);
            } else if (c.part_aborted || (c.own_done && !c.own_ok) || now > c.deadline) {
                c.proposed = true;
                vlog(std::format("coordinator abort {} (partAbort={} ownOK={} timeout={})",
                                 c.txn.id, c.part_aborted, c.own_ok, now > c.deadline));
                msg::Entry e;
                e.seq = c.seq;
                e.phase = msg::Phase::Abrt;
                e.second = true;
                e.txn = c.txn;
                propose(e);
            }
            continue;
        }
        if (c.decided && !c.acked && c.sends < 20 && elapsed(now, c.last_send) >= tm_.resend) {
            send_decision(c, now);
        }
    }
}

// tick_participants drives deferred decisions and in-doubt resolution.
void Node::tick_participants(TimePoint now)
{
    if (!is_leader_) {
        return;
    }
    for (auto& [id, p] : parts_) {
        (void)id;
        if (p.decided || p.proposed) {
            continue;
        }
        if (p.pending != msg::Kind::Unknown && p.prepared) {
            const msg::Phase ph = p.pending == msg::Kind::TPCCommit ? msg::Phase::Cmt : msg::Phase::Abrt;
            p.proposed = true;
            msg::Entry e;
            e.seq = p.seq;
            e.phase = ph;
            e.second = true;
            e.txn = p.txn;
            propose(e);
            continue;
        }
        if (!p.inquire) {
            continue;
        }
        if (now > p.give_up) {
            // The coordinator cluster never answered.  Abort unilaterally so
            // the locks and the WAL entry are not held forever.
            p.proposed = true;
            p.inquire = false;
            vlog(std::format("participant giving up on {}, aborting", p.txn.id));
            msg::Entry e;
            e.seq = p.seq;
            e.phase = msg::Phase::Abrt;
            e.second = true;
            e.txn = p.txn;
            propose(e);
            continue;
        }
        if (now > p.next_ask) {
            p.next_ask = now + tm_.resend;
            msg::Message q;
            q.kind = msg::Kind::TPCInquire;
            q.txn = p.txn;
            broadcast_cluster(cfg_.cluster_of(p.txn.sender), q);
        }
    }
}

// recover_in_doubt rebuilds the 2PC state a freshly elected leader inherits.
// A prepare entry with no matching commit or abort entry means the previous
// leader died mid-transaction.  As coordinator we may safely abort (a commit
// decision would have left a committed C entry in the log we just merged); as
// participant we must ask the coordinator cluster what happened.
void Node::recover_in_doubt()
{
    const TimePoint now = Clock::now();
    for (const auto& [seq, e] : seq_log_) {
        if (!e.committed || e.phase != msg::Phase::Prep) {
            continue;
        }
        if (auto ca = ca_log_.find(seq); ca != ca_log_.end() && ca->second.committed) {
            continue;
        }
        const msg::Txn t = e.txn;
        if (done_.contains(t.id)) {
            continue;
        }
        const int sc = cfg_.cluster_of(t.sender);
        const int rc = cfg_.cluster_of(t.receiver);
        if (sc == cl_) {
            if (!coords_.contains(t.id)) {
                vlog(std::format("in-doubt coordinator entry seq={} txn={}", seq, t.id));
                CoordState c;
                c.txn = t;
                c.seq = seq;
                c.part = rc;
                c.deadline = now;
                coords_[t.id] = c;
            }
            continue;
        }
        if (rc == cl_ && !parts_.contains(t.id)) {
            vlog(std::format("in-doubt participant entry seq={} txn={}", seq, t.id));
            PartState p;
            p.txn = t;
            p.seq = seq;
            p.prepared = seq <= last_exec_;
            p.inquire = true;
            p.give_up = now + tm_.inquire_wait;
            parts_[t.id] = p;
        }
    }
}

} // namespace node
