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
    if (m.commit_upto > max_seq_) {
        request_sync();
    }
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
    if (m.commit_upto > max_seq_) {
        request_sync();
    }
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

// request_sync asks the leader (or, if none is known, the whole cluster) for
// the entries this node is missing.  It is the recovery path for R(ni).
void Node::request_sync()
{
    msg::Message m;
    m.kind = msg::Kind::Sync;
    m.seq = last_exec_;
    m.ballot = promised_;
    if (!leader_.empty() && leader_ != id_) {
        send(leader_, std::move(m));
        return;
    }
    broadcast(m);
}

void Node::on_sync(const msg::Message& m)
{
    if (!is_leader_) {
        return;
    }
    std::vector<msg::Entry> out;
    for (const auto& e : snapshot_entries()) {
        if (e.committed) {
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
