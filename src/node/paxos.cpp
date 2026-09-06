#include <algorithm>
#include <format>

#include "node/node.hpp"

namespace node {

// ------------------------------------------------------------- leadership --

// start_election begins phase 1 of Multi-Paxos with a fresh ballot.
void Node::start_election()
{
    int r = promised_.round;
    if (ballot_.round > r) {
        r = ballot_.round;
    }
    const msg::Ballot b{r + 1, idx_};
    promised_ = b;
    candidate_ = true;
    is_leader_ = false;
    leader_.clear();
    promises_.clear();
    promises_[id_] = snapshot_entries();
    vlog(std::format("election: ballot=({},{})", b.round, b.node));
    msg::Message m;
    m.kind = msg::Kind::Prepare;
    m.ballot = b;
    m.commit_upto = last_exec_;
    broadcast(m);
    check_promises(b);
}

std::vector<msg::Entry> Node::snapshot_entries() const
{
    std::vector<msg::Entry> out;
    out.reserve(seq_log_.size() + ca_log_.size());
    for (const auto& [seq, e] : seq_log_) {
        (void)seq;
        out.push_back(e);
    }
    for (const auto& [seq, e] : ca_log_) {
        (void)seq;
        out.push_back(e);
    }
    std::stable_sort(out.begin(), out.end(), [](const msg::Entry& a, const msg::Entry& b) {
        if (a.seq != b.seq) {
            return a.seq < b.seq;
        }
        return !a.second && b.second;
    });
    return out;
}

void Node::on_prepare(const msg::Message& m)
{
    if (!promised_.less(m.ballot) && !promised_.zero()) {
        return; // we already promised an equal or higher ballot
    }
    promised_ = m.ballot;
    candidate_ = false;
    is_leader_ = false;
    leader_ = m.from;
    last_leader_ = Clock::now();
    msg::Message rep;
    rep.kind = msg::Kind::Promise;
    rep.ballot = m.ballot;
    rep.entries = snapshot_entries();
    rep.commit_upto = last_exec_;
    send(m.from, std::move(rep));
}

void Node::on_promise(const msg::Message& m)
{
    if (!candidate_ || !(m.ballot == promised_)) {
        return;
    }
    promises_[m.from] = m.entries;
    note_ack(m.from);
    check_promises(m.ballot);
}

// check_promises turns a quorum of promises into a NEW-VIEW.
void Node::check_promises(const msg::Ballot& b)
{
    if (!candidate_ || static_cast<int>(promises_.size()) < quorum_) {
        return;
    }
    candidate_ = false;
    ballot_ = b;
    is_leader_ = true;
    leader_ = id_;
    last_leader_ = Clock::now();

    // Merge: for every (seq, round) keep the value accepted under the highest
    // ballot seen by the promise quorum.
    std::map<int, msg::Entry> seq_best;
    std::map<int, msg::Entry> ca_best;
    std::set<int> commit_seq;
    std::set<int> commit_ca;
    int max_seq = 0;
    for (const auto& [who, entries] : promises_) {
        (void)who;
        for (const auto& e : entries) {
            auto& dst = e.second ? ca_best : seq_best;
            auto& seen = e.second ? commit_ca : commit_seq;
            auto it = dst.find(e.seq);
            if (it == dst.end() || it->second.ballot.less(e.ballot)) {
                dst[e.seq] = e;
            }
            if (e.committed) {
                seen.insert(e.seq);
            }
            if (!e.second && e.seq > max_seq) {
                max_seq = e.seq;
            }
        }
    }
    // Fill the gaps with no-ops so execution can never stall.
    std::vector<int> noops;
    for (int s = 1; s <= max_seq; ++s) {
        if (!seq_best.contains(s)) {
            msg::Entry e;
            e.seq = s;
            e.phase = msg::Phase::Noop;
            seq_best[s] = e;
            noops.push_back(s);
        }
    }
    seq_log_.clear();
    ca_log_.clear();
    ca_scan_ = 0;
    votes_.clear();
    sent_.clear();
    std::vector<msg::Entry> entries;
    entries.reserve(seq_best.size() + ca_best.size());
    for (auto& [s, e] : seq_best) {
        e.ballot = b;
        e.committed = e.committed || commit_seq.contains(s);
        seq_log_[s] = e;
        entries.push_back(e);
    }
    for (auto& [s, e] : ca_best) {
        // A second-round entry without its prepare entry can never execute;
        // drop it (no locks or WAL records can exist for it either).
        auto p = seq_best.find(s);
        if (p == seq_best.end() || p->second.phase != msg::Phase::Prep) {
            continue;
        }
        e.ballot = b;
        e.committed = e.committed || commit_ca.contains(s);
        ca_log_[s] = e;
        entries.push_back(e);
    }
    std::stable_sort(entries.begin(), entries.end(), [](const msg::Entry& a, const msg::Entry& c) {
        if (a.seq != c.seq) {
            return a.seq < c.seq;
        }
        return !a.second && c.second;
    });
    max_seq_ = max_seq;
    next_seq_ = max_seq + 1;
    promises_.clear();

    record_view(id_, b, entries, noops);
    msg::Message nv;
    nv.kind = msg::Kind::NewView;
    nv.ballot = b;
    nv.entries = entries;
    nv.commit_upto = last_exec_;
    broadcast(nv);
    vlog(std::format("new-view: ballot=({},{}) entries={} noops={}", b.round, b.node, entries.size(), noops.size()));

    // Re-propose everything that is not yet decided under the new ballot.
    for (const auto& e : entries) {
        if (e.committed) {
            continue;
        }
        const msg::Key k{e.seq, e.phase, e.second};
        votes_[k] = {id_};
        sent_[k] = Clock::now();
        msg::Message acc;
        acc.kind = msg::Kind::Accept;
        acc.ballot = b;
        acc.seq = e.seq;
        acc.phase = e.phase;
        acc.second = e.second;
        acc.entries = {e};
        broadcast(acc);
        check_accept_quorum(k);
    }
    advance();
    recover_in_doubt();
    replay_pending();
}

void Node::record_view(const std::string& leader, const msg::Ballot& b,
                       const std::vector<msg::Entry>& entries, const std::vector<int>& noops)
{
    msg::NewViewRecord rec;
    rec.node = id_;
    rec.cluster = cl_;
    rec.ballot = b;
    rec.leader = leader;
    rec.entries = static_cast<int>(entries.size());
    rec.noops = noops;
    rec.at = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
    for (const auto& e : entries) {
        rec.seqs.push_back(e.seq);
        rec.phases.push_back(msg::phase_name(e.phase));
    }
    views_.push_back(std::move(rec));
}

void Node::on_new_view(const msg::Message& m)
{
    if (m.ballot.less(promised_)) {
        return;
    }
    promised_ = m.ballot;
    ballot_ = m.ballot;
    candidate_ = false;
    is_leader_ = false;
    leader_ = m.from;
    last_leader_ = Clock::now();

    seq_log_.clear();
    ca_log_.clear();
    ca_scan_ = 0;
    max_seq_ = 0;
    std::vector<int> noops;
    for (const auto& e : m.entries) {
        if (e.phase == msg::Phase::Noop) {
            noops.push_back(e.seq);
        }
        store_entry(e);
    }
    record_view(m.from, m.ballot, m.entries, noops);
    advance();
}

void Node::on_heartbeat(const msg::Message& m)
{
    if (m.ballot.less(promised_)) {
        return;
    }
    promised_ = m.ballot;
    ballot_ = m.ballot;
    leader_ = m.from;
    candidate_ = false;
    is_leader_ = m.from == id_;
    last_leader_ = Clock::now();
    // Answering says "I have promised nothing above your ballot", which is the
    // half of the leader's lease it cannot see for itself.
    msg::Message ack;
    ack.kind = msg::Kind::HeartbeatAck;
    ack.ballot = m.ballot;
    send(m.from, std::move(ack));
    maybe_sync(m.commit_upto);
}

// on_heartbeat_ack refreshes the lease entry for one peer.
void Node::on_heartbeat_ack(const msg::Message& m)
{
    if (!is_leader_ || !(m.ballot == ballot_)) {
        return;
    }
    note_ack(m.from);
}

// note_ack records that a peer has just recognised our ballot.
void Node::note_ack(const std::string& from)
{
    if (from.empty() || from == id_) {
        return;
    }
    acks_[from] = Clock::now();
}

// lease_ok reports whether a majority of this cluster has recognised our
// ballot within the last heartbeat period, counting ourselves.  Any message a
// follower only sends while it has promised nothing higher counts: a PROMISE,
// an ACCEPTED for the current ballot, or a HEARTBEAT-ACK.  Under load the
// pipeline keeps the entries fresh on its own and the check is free; when a
// cluster is idle it is the heartbeat that refreshes them.
bool Node::lease_ok(TimePoint now) const
{
    if (!is_leader_) {
        return false;
    }
    int live = 1; // ourselves
    for (const auto& p : peers_) {
        if (p == id_) {
            continue;
        }
        if (auto it = acks_.find(p); it != acks_.end() && now - it->second <= tm_.heartbeat) {
            ++live;
        }
    }
    return live >= quorum_;
}

// probe_lease sends an out-of-turn heartbeat round so that a leader which has
// not heard from a majority recently can confirm its leadership now instead of
// waiting for the next scheduled beat.
void Node::probe_lease(TimePoint now)
{
    last_beat_ = now;
    msg::Message hb;
    hb.kind = msg::Kind::Heartbeat;
    hb.ballot = ballot_;
    hb.commit_upto = last_exec_;
    broadcast(hb);
}

// ------------------------------------------------------------ replication --

void Node::store_entry(const msg::Entry& e)
{
    if (e.second) {
        ca_log_[e.seq] = e;
        return;
    }
    seq_log_[e.seq] = e;
    if (e.seq > max_seq_) {
        max_seq_ = e.seq;
    }
}

// propose assigns the entry to the current ballot and drives phase 2.
void Node::propose(msg::Entry e)
{
    e.ballot = ballot_;
    store_entry(e);
    const msg::Key k{e.seq, e.phase, e.second};
    votes_[k] = {id_};
    sent_[k] = Clock::now();
    vlog(std::format("propose seq={} phase={} second={} txn={}", e.seq, msg::phase_name(e.phase), e.second, e.txn.id));
    msg::Message acc;
    acc.kind = msg::Kind::Accept;
    acc.ballot = ballot_;
    acc.seq = e.seq;
    acc.phase = e.phase;
    acc.second = e.second;
    acc.entries = {e};
    broadcast(acc);
    check_accept_quorum(k);
}

void Node::on_accept(const msg::Message& m)
{
    if (m.ballot.less(promised_)) {
        return;
    }
    if (promised_.less(m.ballot)) {
        promised_ = m.ballot;
    }
    ballot_ = m.ballot;
    leader_ = m.from;
    last_leader_ = Clock::now();
    candidate_ = false;
    if (m.from != id_) {
        is_leader_ = false;
    }
    for (const auto& e : m.entries) {
        const msg::Entry* cur = lookup(e.seq, e.second);
        if (cur != nullptr && cur->committed) {
            continue;
        }
        store_entry(e);
    }
    msg::Message rep;
    rep.kind = msg::Kind::Accepted;
    rep.ballot = m.ballot;
    rep.seq = m.seq;
    rep.phase = m.phase;
    rep.second = m.second;
    send(m.from, std::move(rep));
}

msg::Entry* Node::lookup(int seq, bool second)
{
    auto& log = second ? ca_log_ : seq_log_;
    auto it = log.find(seq);
    return it == log.end() ? nullptr : &it->second;
}

void Node::on_accepted(const msg::Message& m)
{
    if (!is_leader_ || !(m.ballot == ballot_)) {
        return;
    }
    note_ack(m.from);
    const msg::Key k{m.seq, m.phase, m.second};
    auto it = votes_.find(k);
    if (it == votes_.end()) {
        return;
    }
    it->second.insert(m.from);
    check_accept_quorum(k);
}

void Node::check_accept_quorum(const msg::Key& k)
{
    auto it = votes_.find(k);
    if (it == votes_.end() || static_cast<int>(it->second.size()) < quorum_) {
        return;
    }
    msg::Entry* e = lookup(k.seq, k.second);
    if (e == nullptr || e->committed) {
        return;
    }
    e->committed = true;
    vlog(std::format("commit seq={} phase={} second={}", k.seq, msg::phase_name(k.phase), k.second));
    votes_.erase(k);
    sent_.erase(k);
    const msg::Entry copy = *e;
    msg::Message cm;
    cm.kind = msg::Kind::Commit;
    cm.ballot = ballot_;
    cm.seq = k.seq;
    cm.phase = k.phase;
    cm.second = k.second;
    cm.entries = {copy};
    cm.commit_upto = last_exec_;
    broadcast(cm);
    commit_entry(copy);
}

void Node::on_commit(const msg::Message& m)
{
    if (m.ballot.less(promised_)) {
        return;
    }
    if (promised_.less(m.ballot)) {
        promised_ = m.ballot;
        ballot_ = m.ballot;
    }
    leader_ = m.from;
    last_leader_ = Clock::now();
    for (auto e : m.entries) {
        e.committed = true;
        store_entry(e);
        commit_entry(e);
    }
    maybe_sync(m.commit_upto);
}

// commit_entry runs the execution rules for a newly decided entry.
void Node::commit_entry(const msg::Entry& e)
{
    if (e.second) {
        if (e.seq <= last_exec_ && !ca_done_.contains(e.seq)) {
            ca_done_.insert(e.seq);
            exec_ca(e);
        }
        return;
    }
    advance();
}

// advance executes every sequenced entry that is decided and whose
// predecessors have all executed, plus any second-round entry that was waiting
// for its prepare entry.
void Node::advance()
{
    for (;;) {
        auto it = seq_log_.find(last_exec_ + 1);
        if (it == seq_log_.end() || !it->second.committed) {
            return;
        }
        ++last_exec_;
        const msg::Entry entry = it->second;
        exec_seq(entry);
        auto ca = ca_log_.find(last_exec_);
        if (ca != ca_log_.end() && ca->second.committed && !ca_done_.contains(last_exec_)) {
            ca_done_.insert(last_exec_);
            exec_ca(ca->second);
        }
    }
}

void Node::retransmit(TimePoint now)
{
    std::vector<msg::Key> gone;
    for (auto& [k, t] : sent_) {
        if (now - t < tm_.retransmit) {
            continue;
        }
        msg::Entry* e = lookup(k.seq, k.second);
        if (e == nullptr || e->committed) {
            gone.push_back(k);
            continue;
        }
        t = now;
        msg::Message acc;
        acc.kind = msg::Kind::Accept;
        acc.ballot = ballot_;
        acc.seq = k.seq;
        acc.phase = k.phase;
        acc.second = k.second;
        acc.entries = {*e};
        broadcast(acc);
    }
    for (const auto& k : gone) {
        sent_.erase(k);
    }
}

// --------------------------------------------------------------- catch-up --

// lagging_ca returns the lowest second-round entry that is still waiting for
// its decision at or below the leader's commit point, or 0 when there is none.
//
// Second-round entries need a test of their own.  They are not part of the
// ordered sequence -- a C/A entry reuses the sequence number of its prepare
// entry -- so a replica can have executed everything up to the commit point
// and still be sitting on an accepted-but-uncommitted decision that ends a
// transaction and releases the sender's lock.
int Node::lagging_ca(int commit_upto)
{
    // Once a second-round entry is decided it stays decided until a view
    // change rebuilds the log, so the cursor lets this run on every COMMIT
    // without walking a log that is thousands of entries long.
    for (auto it = ca_log_.lower_bound(ca_scan_); it != ca_log_.end(); ++it) {
        if (!it->second.committed) {
            ca_scan_ = it->first;
            return it->first <= commit_upto ? it->first : 0;
        }
    }
    ca_scan_ = ca_log_.empty() ? 0 : ca_log_.rbegin()->first + 1;
    return 0;
}

// missing_ca names the second-round decisions this replica is still waiting
// for: the sequence numbers of the prepare entries it has executed that have
// no decided C or A entry beside them.
//
// The obvious half is an entry it accepted and never saw committed.  The other
// half is the one a disconnected replica lands in: it executed the prepare
// entry, the transaction was decided while it was away, and the whole second
// round -- ACCEPT and COMMIT alike -- passed it by.  Nothing in its own log
// hints at the gap, because a C/A entry reuses the sequence number of its
// prepare entry and so leaves none, and its executed sequence number is level
// with the leader's.  It has to name the prepare entries it is in doubt about
// and let the leader answer, or it would hold the locks of that transaction
// until the next flush.
std::vector<int> Node::missing_ca() const
{
    std::vector<int> out;
    for (const auto& [seq, e] : seq_log_) {
        if (seq > last_exec_) {
            break;
        }
        if (!e.committed || e.phase != msg::Phase::Prep) {
            continue;
        }
        const auto ca = ca_log_.find(seq);
        if (ca == ca_log_.end() || !ca->second.committed) {
            out.push_back(seq);
        }
    }
    return out;
}

// stalled decides whether the leader's advertised commit point proves that
// this replica is missing decisions rather than merely working through a
// backlog.
//
// The point of comparison is the replica's own *executed* sequence number, not
// the highest one it has stored.  A follower that accepted an entry and then
// lost the leader's COMMIT for it has stored the entry, so its highest known
// sequence number is level with the leader's while the entry itself is still
// undecided: execution stalls there, the locks stay held, and nothing else in
// the set will ever wake it, because the leader stops retransmitting an ACCEPT
// once the instance commits.
//
// Being behind is not by itself a symptom, though.  Under load a replica is
// behind for as long as its event queue is deep, and asking then would answer
// a question the queued COMMITs are already answering.  So each of the two
// ways of being behind carries a watch on what should be moving -- the
// executed sequence number, and the lowest second-round entry still waiting --
// and only a watch that has not moved for a whole retransmission period, which
// is how long the leader itself waits before re-driving an undecided instance,
// counts as stalled.
bool Node::stalled(int commit_upto)
{
    const TimePoint now = Clock::now();
    bool stuck = false;

    if (last_exec_ != stuck_exec_) {
        stuck_exec_ = last_exec_;
        stuck_exec_at_ = now;
    } else if (commit_upto > last_exec_ && now - stuck_exec_at_ >= tm_.retransmit) {
        stuck = true;
    }

    const int ca = lagging_ca(commit_upto);
    if (ca != stuck_ca_) {
        stuck_ca_ = ca;
        stuck_ca_at_ = now;
    } else if (ca != 0 && now - stuck_ca_at_ >= tm_.retransmit) {
        stuck = true;
    }
    return stuck;
}

// maybe_sync pulls the missing decisions, at most once per heartbeat period so
// that a replica that stays behind cannot turn into a sync storm.  Note that
// nothing here treats an entry as committed: a heartbeat only prompts the
// question, and the answer comes from the leader's SYNC-REPLY, which carries
// the entries it has actually decided.
void Node::maybe_sync(int commit_upto)
{
    if (!stalled(commit_upto)) {
        return;
    }
    if (elapsed(Clock::now(), last_sync_) < tm_.heartbeat) {
        return;
    }
    request_sync();
}

// request_sync asks the leader (or, if none is known, the whole cluster) for
// the entries this node is missing: everything past the point it has executed,
// plus the second-round decisions it names, which sit at or below that point
// and so would not otherwise be sent.  It is the recovery path for R(ni).
void Node::request_sync()
{
    last_sync_ = Clock::now();
    msg::Message m;
    m.kind = msg::Kind::Sync;
    m.seq = last_exec_;
    m.items = missing_ca();
    m.ballot = promised_;
    if (!leader_.empty() && leader_ != id_) {
        send(leader_, std::move(m));
        return;
    }
    broadcast(m);
}

// on_sync answers with the decisions the requester asked for: every committed
// entry past the sequence number it has executed, plus the second-round
// entries it named, which sit at or below that number and so are not in the
// tail.  Sending only what was asked for keeps a pull cheap even when the log
// is thousands of entries long.
void Node::on_sync(const msg::Message& m)
{
    if (!is_leader_) {
        return;
    }
    const std::set<int> want(m.items.begin(), m.items.end());
    std::vector<msg::Entry> out;
    for (const auto& e : snapshot_entries()) {
        if (!e.committed) {
            continue;
        }
        if (e.seq > m.seq || (e.second && want.contains(e.seq))) {
            out.push_back(e);
        }
    }
    msg::Message rep;
    rep.kind = msg::Kind::SyncRep;
    rep.ballot = ballot_;
    rep.entries = std::move(out);
    rep.commit_upto = last_exec_;
    send(m.from, std::move(rep));
}

void Node::on_sync_reply(const msg::Message& m)
{
    if (m.ballot.less(promised_)) {
        return;
    }
    promised_ = m.ballot;
    ballot_ = m.ballot;
    leader_ = m.from;
    last_leader_ = Clock::now();
    is_leader_ = false;
    candidate_ = false;
    for (auto e : m.entries) {
        const msg::Entry* cur = lookup(e.seq, e.second);
        if (cur != nullptr && cur->committed) {
            continue;
        }
        e.committed = true;
        store_entry(e);
    }
    advance();
    for (const auto& [seq, ca] : ca_log_) {
        if (ca.committed && seq <= last_exec_ && !ca_done_.contains(seq)) {
            ca_done_.insert(seq);
            exec_ca(ca);
        }
    }
    vlog(std::format("sync complete: lastExec={} maxSeq={}", last_exec_, max_seq_));
}

} // namespace node
