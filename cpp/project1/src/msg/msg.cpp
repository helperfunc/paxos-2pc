#include "msg/msg.hpp"

#include <charconv>
#include <format>

namespace pb::msg {

int Ballot::cmp(const Ballot& o) const {
    if (round < o.round) return -1;
    if (round > o.round) return 1;
    if (node < o.node) return -1;
    if (node > o.node) return 1;
    return 0;
}

std::string Ballot::str() const {
    if (is_zero()) return "(-,-)";
    return std::format("({},n{})", round, node);
}

std::string Ballot::leader_id() const {
    if (is_zero()) return "";
    return node_name(node);
}

void Ballot::encode(Writer& w) const {
    w.i32(round);
    w.i32(node);
}

Ballot Ballot::decode(Reader& r) {
    Ballot b;
    b.round = r.i32();
    b.node = r.i32();
    return b;
}

std::string node_name(int i) { return std::format("n{}", i); }

int node_index(const std::string& id) {
    if (id.size() < 2 || id[0] != 'n') return 0;
    int v = 0;
    const auto* first = id.data() + 1;
    const auto* last = id.data() + id.size();
    const auto res = std::from_chars(first, last, v);
    if (res.ec != std::errc{} || res.ptr != last) return 0;
    return v;
}

std::string checking_key(const std::string& acct) { return acct + ":checking"; }
std::string savings_key(const std::string& acct) { return acct + ":savings"; }

std::string Txn::str() const {
    if (op == kOpTransfer) return std::format("({}, {}, {})", from, to, amt);
    if (op == kOpBalance) return std::format("balance({})", from);
    if (op == kOpAmalgamate) return std::format("amalgamate({} -> {})", from, to);
    if (op == kOpSendPayment) return std::format("payment({} -> {}, {})", from, to, amt);
    return std::format("{}({}, {})", op, from, amt);
}

void Txn::encode(Writer& w) const {
    w.str(from);
    w.str(to);
    w.i32(amt);
    w.str(op);
}

Txn Txn::decode(Reader& r) {
    Txn t;
    t.from = r.str();
    t.to = r.str();
    t.amt = r.i32();
    t.op = r.str();
    return t;
}

std::string Request::key() const {
    if (noop) return "no-op";
    return std::format("{}#{}", client, ts);
}

std::string Request::str() const {
    if (noop) return "no-op";
    return std::format("{} ts={} {}", client, ts, txn.str());
}

void Request::encode(Writer& w) const {
    w.str(client);
    w.i64(ts);
    txn.encode(w);
    w.boolean(noop);
}

Request Request::decode(Reader& r) {
    Request q;
    q.client = r.str();
    q.ts = r.i64();
    q.txn = Txn::decode(r);
    q.noop = r.boolean();
    return q;
}

std::string LogEntry::str() const {
    return std::format("<ACCEPT, {}, {}, {}>", ballot.str(), seq, req.str());
}

void LogEntry::encode(Writer& w) const {
    ballot.encode(w);
    w.i32(seq);
    req.encode(w);
}

LogEntry LogEntry::decode(Reader& r) {
    LogEntry e;
    e.ballot = Ballot::decode(r);
    e.seq = r.i32();
    e.req = Request::decode(r);
    return e;
}

std::string kind_name(Kind k) {
    switch (k) {
        case Kind::Request: return "REQUEST";
        case Kind::Prepare: return "PREPARE";
        case Kind::Ack: return "ACK";
        case Kind::NewView: return "NEW-VIEW";
        case Kind::Accept: return "ACCEPT";
        case Kind::Accepted: return "ACCEPTED";
        case Kind::Nack: return "NACK";
        case Kind::Commit: return "COMMIT";
        case Kind::Reply: return "REPLY";
        case Kind::Sync: return "SYNC";
        case Kind::SyncResp: return "SYNC-RESP";
        case Kind::Checkpoint: return "CHECKPOINT";
        case Kind::StateReq: return "STATE-REQUEST";
        case Kind::StateResp: return "STATE-RESPONSE";
    }
    return "KIND?";
}

std::string short_digest(const std::string& d) {
    if (d.size() <= 12) return d;
    return d.substr(0, 12) + "...";
}

std::string CheckpointRecord::str() const {
    return std::format("n={:<4} d={} ({}, set {})", seq, short_digest(digest), how, set);
}

void CheckpointRecord::encode(Writer& w) const {
    w.i32(seq);
    w.str(digest);
    w.i32(set);
    w.str(how);
}

CheckpointRecord CheckpointRecord::decode(Reader& r) {
    CheckpointRecord c;
    c.seq = r.i32();
    c.digest = r.str();
    c.set = r.i32();
    c.how = r.str();
    return c;
}

void ReplyRecord::encode(Writer& w) const {
    w.str(client);
    w.i64(ts);
    w.str(result);
    ballot.encode(w);
}

ReplyRecord ReplyRecord::decode(Reader& r) {
    ReplyRecord rec;
    rec.client = r.str();
    rec.ts = r.i64();
    rec.result = r.str();
    rec.ballot = Ballot::decode(r);
    return rec;
}

std::string Envelope::str() const {
    switch (kind) {
        case Kind::Request: return std::format("<REQUEST {} from={}>", req.str(), from);
        case Kind::Prepare: return std::format("<PREPARE {} from={}>", ballot.str(), from);
        case Kind::Ack:
            return std::format("<ACK {} |AcceptLog|={} from={}>", ballot.str(), entries.size(), from);
        case Kind::NewView:
            return std::format("<NEW-VIEW {} |AcceptLog|={} from={}>", ballot.str(), entries.size(), from);
        case Kind::Accept: return std::format("<ACCEPT {} {} {}>", ballot.str(), seq, req.str());
        case Kind::Accepted:
            return std::format("<ACCEPTED {} {} {} from={}>", ballot.str(), seq, req.str(), from);
        case Kind::Nack:
            return std::format("<NACK {} high={} from={}>", ballot.str(), high.str(), from);
        case Kind::Commit: return std::format("<COMMIT {} {} {}>", ballot.str(), seq, req.str());
        case Kind::Reply:
            return std::format("<REPLY {} ts={} {} {}>", ballot.str(), ts, client, result);
        case Kind::Sync: return std::format("<SYNC from={} fromSeq={}>", from, from_seq);
        case Kind::SyncResp: return std::format("<SYNC-RESP from={} n={}>", from, entries.size());
        case Kind::Checkpoint:
            return std::format("<CHECKPOINT {} {} from={}>", seq, short_digest(digest), from);
        case Kind::StateReq: return std::format("<STATE-REQUEST {} from={}>", seq, from);
        case Kind::StateResp:
            return std::format("<STATE-RESPONSE {} {} from={}>", seq, short_digest(digest), from);
    }
    return "<?>";
}

void Envelope::encode(Writer& w) const {
    w.u8(static_cast<std::uint8_t>(kind));
    w.str(from);
    ballot.encode(w);
    w.i32(seq);
    req.encode(w);
    w.count(entries.size());
    for (const auto& e : entries) e.encode(w);
    w.str(result);
    w.i64(ts);
    w.str(client);
    high.encode(w);
    w.i32(from_seq);
    w.i32(value);
    w.str(digest);
    w.i32(chk_seq);
    w.count(balances.size());
    for (const auto& [k, v] : balances) {
        w.str(k);
        w.i32(v);
    }
    w.count(replies.size());
    for (const auto& rec : replies) rec.encode(w);
}

Envelope Envelope::decode(Reader& r) {
    Envelope e;
    const std::uint8_t k = r.u8();
    if (k > static_cast<std::uint8_t>(Kind::StateResp)) {
        r.fail();
        return e;
    }
    e.kind = static_cast<Kind>(k);
    e.from = r.str();
    e.ballot = Ballot::decode(r);
    e.seq = r.i32();
    e.req = Request::decode(r);
    const std::size_t n = r.count();
    if (!r.ok()) return e;
    e.entries.reserve(n);
    for (std::size_t i = 0; i < n && r.ok(); ++i) e.entries.push_back(LogEntry::decode(r));
    e.result = r.str();
    e.ts = r.i64();
    e.client = r.str();
    e.high = Ballot::decode(r);
    e.from_seq = r.i32();
    e.value = r.i32();
    e.digest = r.str();
    e.chk_seq = r.i32();
    std::size_t m = r.count();
    for (std::size_t i = 0; i < m && r.ok(); ++i) {
        std::string key = r.str();
        const int v = r.i32();
        if (r.ok()) e.balances[key] = v;
    }
    m = r.count();
    if (!r.ok()) return e;
    e.replies.reserve(m);
    for (std::size_t i = 0; i < m && r.ok(); ++i) e.replies.push_back(ReplyRecord::decode(r));
    return e;
}

void ViewRecord::encode(Writer& w) const {
    w.i32(set);
    ballot.encode(w);
    w.count(entries.size());
    for (const auto& e : entries) e.encode(w);
    w.str(origin);
    w.i32(chk_seq);
}

ViewRecord ViewRecord::decode(Reader& r) {
    ViewRecord v;
    v.set = r.i32();
    v.ballot = Ballot::decode(r);
    const std::size_t n = r.count();
    if (!r.ok()) return v;
    v.entries.reserve(n);
    for (std::size_t i = 0; i < n && r.ok(); ++i) v.entries.push_back(LogEntry::decode(r));
    v.origin = r.str();
    v.chk_seq = r.i32();
    return v;
}

std::string LogLine::str() const {
    const std::string res = result.empty() ? "-" : result;
    return std::format("seq={:<3} ballot={:<8} status={} result={:<8} req={}", seq, ballot.str(),
                       status, res, req.str());
}

void LogLine::encode(Writer& w) const {
    w.i32(seq);
    ballot.encode(w);
    req.encode(w);
    w.str(status);
    w.str(result);
}

LogLine LogLine::decode(Reader& r) {
    LogLine l;
    l.seq = r.i32();
    l.ballot = Ballot::decode(r);
    l.req = Request::decode(r);
    l.status = r.str();
    l.result = r.str();
    return l;
}

void NodeStatus::encode(Writer& w) const {
    w.str(id);
    w.boolean(live);
    w.boolean(is_leader);
    w.str(leader);
    ballot.encode(w);
    promised.encode(w);
    w.i32(last_exec);
    w.i32(max_seq);
    w.i32(pending);
    w.i32(checkpoint);
    w.count(balances.size());
    for (const auto& [k, v] : balances) {
        w.str(k);
        w.i32(v);
    }
}

NodeStatus NodeStatus::decode(Reader& r) {
    NodeStatus s;
    s.id = r.str();
    s.live = r.boolean();
    s.is_leader = r.boolean();
    s.leader = r.str();
    s.ballot = Ballot::decode(r);
    s.promised = Ballot::decode(r);
    s.last_exec = r.i32();
    s.max_seq = r.i32();
    s.pending = r.i32();
    s.checkpoint = r.i32();
    const std::size_t n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) {
        std::string k = r.str();
        const int v = r.i32();
        if (r.ok()) s.balances[k] = v;
    }
    return s;
}

std::string format_db(const std::map<std::string, int>& db) { return format_db_keys(db, {}); }

std::string format_db_keys(const std::map<std::string, int>& db,
                           const std::vector<std::string>& keys) {
    std::string out;
    int total = 0;
    bool first = true;
    const auto add = [&](const std::string& k, int v) {
        if (!first) out += ' ';
        first = false;
        out += std::format("{}={}", k, v);
        total += v;
    };
    if (!keys.empty()) {
        for (const auto& k : keys) {
            const auto it = db.find(k);
            add(k, it == db.end() ? 0 : it->second);
        }
    } else {
        for (const auto& [k, v] : db) add(k, v);  // std::map is already sorted
    }
    out += std::format("  (total={})", total);
    return out;
}

}  // namespace pb::msg
