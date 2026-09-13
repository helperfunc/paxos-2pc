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

// ask_decision sends one round of the termination protocol.  It goes to every
// node of the coordinator cluster, not just its leader: the cluster may have
// none, and any node that knows the outcome can answer.
void Node::ask_decision(PartState& p, TimePoint now)
{
    p.next_ask = now + tm_.decision;
    vlog(std::format("2pc decision request for {} to c{}", p.txn.id, cfg_.cluster_of(p.txn.sender)));
    msg::Message q;
    q.kind = msg::Kind::TPCDecisionReq;
    q.txn = p.txn;
    q.seq = p.seq;
    broadcast_cluster(cfg_.cluster_of(p.txn.sender), q);
}

// in_doubt_participant reports whether this replica holds a transaction it has
// prepared as a participant and has not yet been told the outcome of.  Its
// locks cannot be released until a leader of this cluster runs the termination
// protocol, so the cluster needs one even when no client is asking for
// anything.
bool Node::in_doubt_participant() const
{
    for (const auto& [id, p] : parts_) {
        (void)id;
        if (p.prepared && !p.decided && !p.proposed) {
            return true;
        }
    }
    return false;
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
    // An eventual-consistency transfer is answered here, once the coordinator's
    // prepare entry has been accepted; the two-phase commit runs behind the
    // reply exactly as the intra-shard consensus does.
    reply_accepted(t);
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
        if (!leader_or_defer(m)) {
            return;
        }
        if (auto it = coords_.find(t.id); it != coords_.end()) {
            it->second.prepared = true;
            tick_coordinators(Clock::now());
        }
        break;
    case msg::Kind::TPCAbortVote:
        if (!leader_or_defer(m)) {
            return;
        }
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
    case msg::Kind::TPCDecisionReq:
        on_decision_request(m);
        break;
    case msg::Kind::TPCDecision: {
        auto it = parts_.find(t.id);
        if (it == parts_.end() || it->second.decided || it->second.proposed || !it->second.prepared
            || !can_propose()) {
            return;
        }
        const msg::Phase ph = m.outcome == "C" ? msg::Phase::Cmt : msg::Phase::Abrt;
        vlog(std::format("2pc decision {} learned for {}", m.outcome, t.id));
        it->second.proposed = true;
        it->second.next_ask = {};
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
    if (can_propose()) {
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
        if (it->second.vote_abort && it->second.voted) {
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
    if (p.decided) {
        msg::Message ack;
        ack.kind = msg::Kind::TPCAck;
        ack.txn = t;
        broadcast_cluster(sc, ack);
        return;
    }
    if (p.vote_abort) {
        return; // the abort vote has not yet been replicated and executed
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
    p.next_ask = {};
    msg::Entry e;
    e.seq = p.seq;
    e.phase = ph;
    e.second = true;
    e.txn = t;
    propose(e);
}

// on_decision_request is the coordinator cluster's side of the termination
// protocol.  Every node of the cluster receives the request, because the
// participant cannot know which of them leads -- or whether any of them does.
//
//   - A node that already knows the decision answers it, leader or not.  That
//     is what lets a participant finish the moment a single coordinator replica
//     comes back, with no election at all.
//   - A node that has a P entry but no decision treats the request as a pending
//     client request: the leader resolves the in-doubt entry, and a cluster
//     with no leader starts its election timer, so an inquiry alone can wake a
//     recovered coordinator cluster that has had no client request since.
//   - A node that has never heard of the transaction stays silent.  Answering
//     "abort" here would be wrong: it may simply be a replica that missed the
//     prepare round, while a majority of its cluster committed the C entry.
void Node::on_decision_request(const msg::Message& m)
{
    const msg::Txn t = m.txn;
    if (const auto out = decision_for(t.id)) {
        msg::Message rep;
        rep.kind = msg::Kind::TPCDecision;
        rep.txn = t;
        rep.outcome = *out;
        send(m.from, std::move(rep));
        return;
    }
    if (prep_entry(t.id) == nullptr && !coords_.contains(t.id)) {
        return;
    }
    if (!leader_or_defer(m)) {
        return;
    }
    resolve_in_doubt(t);
}

// Only a chosen C/A entry proves a cross-shard outcome. A local refusal cached
// for a client is not a decision: another view may later choose that request.
std::optional<std::string> Node::decision_for(const std::string& id) const
{
    for (const auto& [seq, e] : ca_log_) {
        (void)seq;
        if (e.committed && e.txn.id == id) {
            return e.phase == msg::Phase::Cmt ? "C" : "A";
        }
    }
    return std::nullopt;
}

// prep_entry finds the committed prepare entry of a transaction.
const msg::Entry* Node::prep_entry(const std::string& id) const
{
    for (const auto& [seq, e] : seq_log_) {
        (void)seq;
        if (e.committed && e.phase == msg::Phase::Prep && e.txn.id == id) {
            return &e;
        }
    }
    return nullptr;
}

// resolve_in_doubt is the coordinator leader's reaction to a decision request
// for a transaction it has a prepare entry for but no decision.  If it never
// built coordinator state for the entry -- it inherited it from a dead
// leader -- it adopts it now with an expired deadline, so the rule in
// tick_coordinators decides ABORT immediately.
//
// Deciding ABORT for such an entry is safe.  A 2PC COMMIT is only ever sent
// after the C entry has been committed by a majority of this cluster, and any
// entry a majority committed appears in the promise quorum a new leader merges
// its log from.  So a leader that finds no C entry can be certain none was
// committed, and therefore that no COMMIT was ever sent: nobody can have been
// told that the transaction committed.
void Node::resolve_in_doubt(const msg::Txn& t)
{
    auto it = coords_.find(t.id);
    if (it == coords_.end()) {
        const msg::Entry* e = prep_entry(t.id);
        if (e == nullptr) {
            return;
        }
        vlog(std::format("adopting in-doubt coordinator entry seq={} txn={}", e->seq, t.id));
        CoordState c;
        c.txn = t;
        c.seq = e->seq;
        c.part = cfg_.cluster_of(t.receiver);
        c.deadline = Clock::now();
        it = coords_.emplace(t.id, c).first;
    }
    if (it->second.decided) {
        send_decision(it->second, Clock::now());
        return;
    }
    tick_coordinators(Clock::now());
}

// tick_coordinators applies the coordinator's decision rules and re-sends the
// outcome until the participant acknowledges it.
void Node::tick_coordinators(TimePoint now)
{
    if (!can_propose()) {
        return;
    }
    for (auto& [id, c] : coords_) {
        (void)id;
        if (c.decided) {
            if (!c.acked && elapsed(now, c.last_send) >= tm_.resend) {
                send_decision(c, now);
            }
            continue;
        }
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
    }
}

// tick_participants drives deferred decisions and the termination protocol.
//
// The protocol runs for as long as the participant is in doubt: it never gives
// up and never decides on its own, so a coordinator cluster that stays without
// a majority for the rest of the test set leaves the participant holding its
// locks -- the blocking two-phase commit is famous for.  The traffic is bounded
// at one round per Timers::decision per in-doubt transaction, and the flush
// that starts the next set clears everything.
void Node::tick_participants(TimePoint now)
{
    if (!can_propose()) {
        return;
    }
    for (auto& [id, p] : parts_) {
        (void)id;
        if (p.decided || p.proposed || !p.prepared) {
            continue;
        }
        if (p.pending != msg::Kind::Unknown) {
            const msg::Phase ph = p.pending == msg::Kind::TPCCommit ? msg::Phase::Cmt : msg::Phase::Abrt;
            p.proposed = true;
            p.next_ask = {};
            msg::Entry e;
            e.seq = p.seq;
            e.phase = ph;
            e.second = true;
            e.txn = p.txn;
            propose(e);
            continue;
        }
        if (p.next_ask != TimePoint{} && now > p.next_ask) {
            ask_decision(p, now);
        }
    }
}

// recover_in_doubt rebuilds the 2PC state a freshly elected leader inherits.
// A prepare entry with no matching commit or abort entry means the previous
// leader died mid-transaction.  As coordinator we may safely abort (see
// resolve_in_doubt for why); as participant we take over the termination
// protocol and ask the coordinator cluster at once, without waiting out a
// period.
void Node::recover_in_doubt()
{
    const TimePoint now = Clock::now();
    for (const auto& [seq, e] : seq_log_) {
        if (!e.committed || e.phase != msg::Phase::Prep) {
            continue;
        }
        const auto ca = ca_log_.find(seq);
        const bool has_ca = ca != ca_log_.end();
        const msg::Txn t = e.txn;
        if (has_ca && ca->second.committed) {
            if (cfg_.cluster_of(t.sender) == cl_) {
                auto [it, inserted] = coords_.try_emplace(t.id);
                auto& c = it->second;
                if (inserted) {
                    c.txn = t;
                    c.seq = seq;
                    c.part = cfg_.cluster_of(t.receiver);
                }
                c.proposed = true;
                c.decided = true;
                c.decision = ca->second.phase;
            }
            continue;
        }
        if (done_.contains(t.id)) {
            continue;
        }
        const int sc = cfg_.cluster_of(t.sender);
        const int rc = cfg_.cluster_of(t.receiver);
        if (sc == cl_) {
            auto it = coords_.find(t.id);
            if (it == coords_.end()) {
                vlog(std::format("in-doubt coordinator entry seq={} txn={}", seq, t.id));
                CoordState c;
                c.txn = t;
                c.seq = seq;
                c.part = rc;
                it = coords_.emplace(t.id, c).first;
            }
            if (has_ca) {
                // A previous view already decided this transaction and its
                // decision entry is still undecided.  check_promises has just
                // re-proposed it under our ballot, so it will commit on its
                // own; proposing a different value at the same key would be
                // exactly the Paxos violation the promise quorum rules out.
                it->second.proposed = true;
                it->second.decision = ca->second.phase;
                continue;
            }
            it->second.own_done = seq <= last_exec_;
            it->second.own_ok = prep_.contains(t.id) && prep_.at(t.id);
            // A PREPARED vote is sent once, to the leader that asked for it.
            // This view will never see the one the previous view was waiting
            // for, so the deadline is re-armed to now and the rule in
            // tick_coordinators decides on the next tick: commit if the vote
            // is already in and our own prepare succeeded, abort otherwise.
            it->second.deadline = now;
            continue;
        }
        if (rc == cl_) {
            auto it = parts_.find(t.id);
            if (it == parts_.end()) {
                vlog(std::format("in-doubt participant entry seq={} txn={}", seq, t.id));
                PartState p;
                p.txn = t;
                p.seq = seq;
                p.prepared = seq <= last_exec_;
                it = parts_.emplace(t.id, p).first;
            }
            if (has_ca) {
                it->second.proposed = true; // as above: the decision is already in the log
                it->second.next_ask = {};
                continue;
            }
            // We took over an in-doubt transaction, either as a state we
            // carried as a follower or as one reconstructed from the log.
            // Either way we are in doubt from this instant, so ask straight
            // away rather than waiting out a full retry period first.
            PartState& p = it->second;
            if (p.prepared && !p.decided && !p.proposed && p.pending == msg::Kind::Unknown) {
                ask_decision(p, now);
            }
        }
    }
}

} // namespace node
