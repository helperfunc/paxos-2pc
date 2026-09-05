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

std::string Txn::str() const { return std::format("({}, {}, {})", from, to, amt); }

void Txn::encode(Writer& w) const {
    w.str(from);
    w.str(to);
    w.i32(amt);
}

Txn Txn::decode(Reader& r) {
    Txn t;
    t.from = r.str();
    t.to = r.str();
    t.amt = r.i32();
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
    }
    return "KIND?";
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
}

Envelope Envelope::decode(Reader& r) {
    Envelope e;
    const std::uint8_t k = r.u8();
    if (k > static_cast<std::uint8_t>(Kind::SyncResp)) {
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
    return e;
}

void ViewRecord::encode(Writer& w) const {
    w.i32(set);
    ballot.encode(w);
    w.count(entries.size());
    for (const auto& e : entries) e.encode(w);
    w.str(origin);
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
    const std::size_t n = r.count();
    for (std::size_t i = 0; i < n && r.ok(); ++i) {
        std::string k = r.str();
        const int v = r.i32();
        if (r.ok()) s.balances[k] = v;
    }
    return s;
}

std::string format_db(const std::map<std::string, int>& db) {
    std::string out;
    int total = 0;
    bool first = true;
    for (const auto& [k, v] : db) {  // std::map keeps A..J order
        if (!first) out += ' ';
        first = false;
        out += std::format("{}={}", k, v);
        total += v;
    }
    out += std::format("  (total={})", total);
    return out;
}

}  // namespace pb::msg
