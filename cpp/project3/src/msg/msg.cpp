#include "msg/msg.hpp"

namespace msg {
namespace {

void encode_txn(common::Writer& w, const Txn& t)
{
    w.str(t.id);
    w.integer(t.sender);
    w.integer(t.receiver);
    w.i64(t.amount);
    w.boolean(t.read_only);
    w.str(t.client);
    w.i64(t.ts);
    w.str(t.level);
}

Txn decode_txn(common::Reader& r)
{
    Txn t;
    t.id = r.str();
    t.sender = r.integer();
    t.receiver = r.integer();
    t.amount = r.i64();
    t.read_only = r.boolean();
    t.client = r.str();
    t.ts = r.i64();
    t.level = r.str();
    return t;
}

void encode_ballot(common::Writer& w, const Ballot& b)
{
    w.integer(b.round);
    w.integer(b.node);
}

Ballot decode_ballot(common::Reader& r)
{
    Ballot b;
    b.round = r.integer();
    b.node = r.integer();
    return b;
}

void encode_entry(common::Writer& w, const Entry& e)
{
    w.integer(e.seq);
    w.u8(static_cast<std::uint8_t>(e.phase));
    encode_ballot(w, e.ballot);
    encode_txn(w, e.txn);
    w.boolean(e.committed);
    w.boolean(e.second);
    w.boolean(e.abort_vote);
}

Entry decode_entry(common::Reader& r)
{
    Entry e;
    e.seq = r.integer();
    e.phase = static_cast<Phase>(r.u8());
    e.ballot = decode_ballot(r);
    e.txn = decode_txn(r);
    e.committed = r.boolean();
    e.second = r.boolean();
    e.abort_vote = r.boolean();
    return e;
}

void encode_view(common::Writer& w, const NewViewRecord& v)
{
    w.str(v.node);
    w.integer(v.cluster);
    encode_ballot(w, v.ballot);
    w.str(v.leader);
    w.integer(v.entries);
    w.u32(static_cast<std::uint32_t>(v.seqs.size()));
    for (int s : v.seqs) {
        w.integer(s);
    }
    w.u32(static_cast<std::uint32_t>(v.phases.size()));
    for (const auto& p : v.phases) {
        w.str(p);
    }
    w.u32(static_cast<std::uint32_t>(v.noops.size()));
    for (int s : v.noops) {
        w.integer(s);
    }
    w.i64(v.at);
    w.integer(v.commit_upto);
    w.u32(static_cast<std::uint32_t>(v.payload.size()));
    for (const auto& e : v.payload) {
        encode_entry(w, e);
    }
}

NewViewRecord decode_view(common::Reader& r)
{
    NewViewRecord v;
    v.node = r.str();
    v.cluster = r.integer();
    v.ballot = decode_ballot(r);
    v.leader = r.str();
    v.entries = r.integer();
    std::uint32_t n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        v.seqs.push_back(r.integer());
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        v.phases.push_back(r.str());
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        v.noops.push_back(r.integer());
    }
    v.at = r.i64();
    v.commit_upto = r.integer();
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        v.payload.push_back(decode_entry(r));
    }
    return v;
}

void encode_config(common::Writer& w, const Config& c)
{
    w.integer(c.clusters);
    w.integer(c.per_cluster);
    w.integer(c.items);
    w.i64(c.start);
    w.integer(c.epoch);
    w.u32(static_cast<std::uint32_t>(c.overrides.size()));
    for (const auto& [k, v] : c.overrides) {
        w.integer(k);
        w.integer(v);
    }
    w.u32(static_cast<std::uint32_t>(c.addrs.size()));
    for (const auto& [k, v] : c.addrs) {
        w.str(k);
        w.str(v);
    }
    w.u32(static_cast<std::uint32_t>(c.live.size()));
    for (const auto& [k, v] : c.live) {
        w.str(k);
        w.boolean(v);
    }
}

Config decode_config(common::Reader& r)
{
    Config c;
    c.clusters = r.integer();
    c.per_cluster = r.integer();
    c.items = r.integer();
    c.start = r.i64();
    c.epoch = r.integer();
    std::uint32_t n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        const int k = r.integer();
        c.overrides[k] = r.integer();
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        const std::string k = r.str();
        c.addrs[k] = r.str();
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        const std::string k = r.str();
        c.live[k] = r.boolean();
    }
    return c;
}

} // namespace

std::string kind_name(Kind k)
{
    switch (k) {
    case Kind::Prepare: return "PREPARE";
    case Kind::Promise: return "PROMISE";
    case Kind::NewView: return "NEW-VIEW";
    case Kind::Accept: return "ACCEPT";
    case Kind::Accepted: return "ACCEPTED";
    case Kind::Commit: return "COMMIT";
    case Kind::Sync: return "SYNC";
    case Kind::SyncRep: return "SYNC-REPLY";
    case Kind::Heartbeat: return "HEARTBEAT";
    case Kind::HeartbeatAck: return "HEARTBEAT-ACK";
    case Kind::Request: return "REQUEST";
    case Kind::Reply: return "REPLY";
    case Kind::TPCPrepare: return "2PC-PREPARE";
    case Kind::TPCPrepared: return "2PC-PREPARED";
    case Kind::TPCAbortVote: return "2PC-ABORT-VOTE";
    case Kind::TPCCommit: return "2PC-COMMIT";
    case Kind::TPCAbort: return "2PC-ABORT";
    case Kind::TPCAck: return "2PC-ACK";
    case Kind::TPCDecisionReq: return "2PC-DECISION-REQUEST";
    case Kind::TPCDecision: return "2PC-DECISION";
    case Kind::Unknown: return "UNKNOWN";
    default: break;
    }
    return "ADMIN";
}

bool is_admin(Kind k)
{
    return static_cast<std::uint8_t>(k) >= static_cast<std::uint8_t>(Kind::AdminFlush);
}

std::string phase_name(Phase p)
{
    switch (p) {
    case Phase::Noop: return "NOOP";
    case Phase::Intra: return "I";
    case Phase::Prep: return "P";
    case Phase::Cmt: return "C";
    case Phase::Abrt: return "A";
    }
    return "?";
}

bool phase_sequenced(Phase p)
{
    return p == Phase::Noop || p == Phase::Intra || p == Phase::Prep;
}

int range_cluster_of(int id, int items, int clusters)
{
    if (clusters <= 0 || id < 1) {
        return 1;
    }
    int per = items / clusters;
    if (per <= 0) {
        per = 1;
    }
    int cl = (id - 1) / per + 1;
    if (cl > clusters) {
        cl = clusters;
    }
    return cl;
}

int Config::cluster_of(int id) const
{
    if (auto it = overrides.find(id); it != overrides.end()) {
        return it->second;
    }
    return range_cluster_of(id, items, clusters);
}

std::vector<std::string> nodes_of(int cl, int per_cluster)
{
    std::vector<std::string> out;
    out.reserve(static_cast<std::size_t>(per_cluster > 0 ? per_cluster : 0));
    for (int i = 0; i < per_cluster; ++i) {
        out.push_back(node_id((cl - 1) * per_cluster + i + 1));
    }
    return out;
}

std::string node_id(int idx) { return "n" + std::to_string(idx); }

int node_index(const std::string& s)
{
    if (s.size() < 2 || (s[0] != 'n' && s[0] != 'N')) {
        return 0;
    }
    int v = 0;
    for (std::size_t i = 1; i < s.size(); ++i) {
        const char c = s[i];
        if (c < '0' || c > '9') {
            return 0;
        }
        v = v * 10 + (c - '0');
    }
    return v;
}

int cluster_of_node(int idx, int per_cluster)
{
    if (per_cluster <= 0) {
        return 1;
    }
    return (idx - 1) / per_cluster + 1;
}

void Message::encode(common::Writer& w) const
{
    w.u8(static_cast<std::uint8_t>(kind));
    w.str(from);
    w.str(to);
    w.integer(cluster);
    w.integer(epoch);
    encode_ballot(w, ballot);
    w.integer(seq);
    w.u8(static_cast<std::uint8_t>(phase));
    w.boolean(second);
    encode_txn(w, txn);
    w.u32(static_cast<std::uint32_t>(entries.size()));
    for (const auto& e : entries) {
        encode_entry(w, e);
    }
    w.integer(commit_upto);
    w.str(status);
    w.str(reason);
    w.i64(balance);
    w.str(leader);
    w.i64(req_id);
    encode_config(w, config);
    w.u32(static_cast<std::uint32_t>(items.size()));
    for (int id : items) {
        w.integer(id);
    }
    w.u32(static_cast<std::uint32_t>(values.size()));
    for (std::int64_t v : values) {
        w.i64(v);
    }
    w.str(text);
    w.u32(static_cast<std::uint32_t>(views.size()));
    for (const auto& v : views) {
        encode_view(w, v);
    }
    w.boolean(ok);
    w.str(outcome);
    w.u32(static_cast<std::uint32_t>(txn_ids.size()));
    for (const auto& id : txn_ids) {
        w.str(id);
    }
    w.u32(static_cast<std::uint32_t>(statuses.size()));
    for (const auto& st : statuses) {
        w.str(st);
    }
}

std::string norm_level(const std::string& s)
{
    if (s == kLinearizable) {
        return kLinearizable;
    }
    if (s == kSequential) {
        return kSequential;
    }
    if (s == kEventual) {
        return kEventual;
    }
    return kUnspecified;
}

bool is_level(const std::string& s)
{
    return s == kLinearizable || s == kSequential || s == kEventual;
}

std::expected<Message, std::string> Message::decode(std::span<const std::byte> data)
{
    common::Reader r(data);
    Message m;
    m.kind = static_cast<Kind>(r.u8());
    m.from = r.str();
    m.to = r.str();
    m.cluster = r.integer();
    m.epoch = r.integer();
    m.ballot = decode_ballot(r);
    m.seq = r.integer();
    m.phase = static_cast<Phase>(r.u8());
    m.second = r.boolean();
    m.txn = decode_txn(r);
    std::uint32_t n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.entries.push_back(decode_entry(r));
    }
    m.commit_upto = r.integer();
    m.status = r.str();
    m.reason = r.str();
    m.balance = r.i64();
    m.leader = r.str();
    m.req_id = r.i64();
    m.config = decode_config(r);
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.items.push_back(r.integer());
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.values.push_back(r.i64());
    }
    m.text = r.str();
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.views.push_back(decode_view(r));
    }
    m.ok = r.boolean();
    m.outcome = r.str();
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.txn_ids.push_back(r.str());
    }
    n = r.count();
    for (std::uint32_t i = 0; i < n && r.ok(); ++i) {
        m.statuses.push_back(r.str());
    }
    if (!r.ok()) {
        return std::unexpected("msg: truncated or malformed frame");
    }
    return m;
}

} // namespace msg
