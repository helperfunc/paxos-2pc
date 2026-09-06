// The wire format shared by nodes, the client and the driver.  Every message
// on the wire is one Message struct: a union-style record with a kind tag,
// exactly as in the Go implementation, which keeps the transport trivial.
#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/codec.hpp"

namespace msg {

// Kind enumerates the message types exchanged by the system.  The
// administrative kinds sort after every protocol kind: a disconnected replica
// drops everything below AdminFlush and still answers the driver.
enum class Kind : std::uint8_t {
    Unknown = 0,

    // --- Multi-Paxos ---
    Prepare,
    Promise,
    NewView,
    Accept,
    Accepted,
    Commit,
    Sync,
    SyncRep,
    Heartbeat,
    // HeartbeatAck is a follower's answer to a heartbeat.  It is what lets a
    // leader prove, before it answers a linearizable read, that a majority of
    // its cluster still recognises its ballot.
    HeartbeatAck,

    // --- client protocol ---
    Request,
    Reply,

    // --- two-phase commit across clusters ---
    TPCPrepare,
    TPCPrepared,
    TPCAbortVote,
    TPCCommit,
    TPCAbort,
    TPCAck,

    // The termination protocol an in-doubt participant runs.  TPCDecisionReq
    // is addressed to every node of the coordinator cluster; any node that
    // knows the outcome answers with TPCDecision.
    TPCDecisionReq,
    TPCDecision,

    // --- administration (driver <-> node); never dropped by failed nodes ---
    AdminFlush,
    AdminFail,
    AdminRecover,
    AdminPrintBalance,
    AdminPrintDB,
    AdminPrintView,
    AdminStatus,
    AdminExport,
    AdminImport,
    AdminDelete,
    AdminSetMapping,
    AdminOutcome, // final status of writes the client only saw "accepted" for
    AdminShutdown,
    AdminReply,
};

std::string kind_name(Kind k);
bool is_admin(Kind k);

// Ballot is the Multi-Paxos ballot number: a monotonically increasing round
// broken by the proposer's node index.
struct Ballot {
    int round = 0;
    int node = 0;

    bool less(const Ballot& o) const
    {
        if (round != o.round) {
            return round < o.round;
        }
        return node < o.node;
    }
    bool zero() const { return round == 0 && node == 0; }
    friend bool operator==(const Ballot&, const Ballot&) = default;
};

// Phase tags a log entry.  Sequenced phases (Noop, Intra, Prep) execute in
// sequence-number order; Cmt and Abrt are the second consensus round of a
// cross-shard transaction and reuse the sequence number of their Prep entry.
enum class Phase : std::uint8_t {
    Noop = 0,
    Intra,
    Prep,
    Cmt,
    Abrt,
};

std::string phase_name(Phase p);
bool phase_sequenced(Phase p);

// The three consistency levels a client may ask for, one per transaction, and
// the unnamed level a transaction that asks for nothing runs at.  Section 7 of
// the README spells out what each of them promises.

// kUnspecified is what a transaction that named no level gets: the behaviour
// the project specification asks for and the only one the supplied test files
// ever exercise.  A read is answered by the leader of the cluster out of its
// own committed state, with no consensus round and no leadership check; a
// write replies once it has committed and executed.  It is never spelled in a
// test file -- leaving the field out is how a row asks for it -- and it is the
// default of --default-consistency, so the bonus levels below cannot change
// what a plain run prints.
inline constexpr const char* kUnspecified = "unspecified";
// kLinearizable is kUnspecified plus the part the specification leaves out: the
// leader confirms that it still leads before it answers a read, and a leader
// that cannot confirm it answers nothing at all.
inline constexpr const char* kLinearizable = "linearizable";
// kSequential lets any replica serve a read out of its own executed state.
// That state is always a prefix of the one total order the cluster agrees on,
// so the answer may be stale but never inconsistent.  Writes are as under
// kLinearizable.
inline constexpr const char* kSequential = "sequential";
// kEventual is kSequential plus asynchronous writes: the leader answers
// "accepted" as soon as it has appended the entry and broadcast ACCEPT, and
// consensus and execution run behind the reply.
inline constexpr const char* kEventual = "eventual";

// norm_level maps a level name -- possibly empty, possibly unknown -- onto one
// of the four.  Anything that is not one of the three opt-in levels, the empty
// string included, is kUnspecified, which is why every test file that names no
// level at all is processed exactly as it was before the levels existed.
std::string norm_level(const std::string& s);

// is_level reports whether s names one of the three opt-in consistency levels.
// kUnspecified is deliberately not one of them: a command asks for it by naming
// no level, never by spelling it.
bool is_level(const std::string& s);

// Txn is a client transaction.  Read-only transactions carry only sender.
struct Txn {
    std::string id; // "client:<ts>", stable across the attempts of one request
    int sender = 0;
    int receiver = 0;
    std::int64_t amount = 0;
    bool read_only = false;
    std::string client;
    std::int64_t ts = 0;

    // level is the consistency level the client asked for.  Empty means
    // kUnspecified; always read it through norm_level.
    std::string level;

    // stale reports whether this transaction may be served by a replica that
    // is not the leader, out of whatever it has executed so far.
    bool stale() const
    {
        const std::string l = norm_level(level);
        return read_only && (l == kSequential || l == kEventual);
    }

    // leased reports whether this read may only be answered while the leader
    // can still prove it leads.  Only the explicit kLinearizable level asks for
    // that; a read that named no level gets the specification's leader-local
    // answer.
    bool leased() const { return read_only && norm_level(level) == kLinearizable; }
};

// Key identifies a log entry.  second distinguishes the two consensus rounds
// of a cross-shard transaction, which share a sequence number.
struct Key {
    int seq = 0;
    Phase phase = Phase::Noop;
    bool second = false;

    friend bool operator==(const Key&, const Key&) = default;
    friend auto operator<=>(const Key& a, const Key& b)
    {
        if (auto c = a.seq <=> b.seq; c != 0) {
            return c;
        }
        if (auto c = static_cast<std::uint8_t>(a.phase) <=> static_cast<std::uint8_t>(b.phase); c != 0) {
            return c;
        }
        return a.second <=> b.second;
    }
};

// Entry is one replicated log entry.
//
// second marks the entry as the *second* consensus round of a cross-shard
// transaction (the C or A record).  Second entries reuse the sequence number
// of their P entry and execute out of sequence order, so they live in their
// own map and never create a gap in the sequenced log.
//
// abort_vote marks a participant's standalone abort record, replicated when
// the receiver is already locked.  It has no matching P entry, so it *is*
// sequenced.
struct Entry {
    int seq = 0;
    Phase phase = Phase::Noop;
    Ballot ballot;
    Txn txn;
    bool committed = false;
    bool second = false;
    bool abort_vote = false;
};

// NewViewRecord is what PrintView reports.
struct NewViewRecord {
    std::string node;
    int cluster = 0;
    Ballot ballot;
    std::string leader;
    int entries = 0;
    std::vector<int> seqs;
    std::vector<std::string> phases;
    std::vector<int> noops;
    std::int64_t at = 0;
};

// Status codes carried in a Reply.
inline constexpr const char* kStatusSuccess = "success";
inline constexpr const char* kStatusFailed = "failed";       // insufficient balance
inline constexpr const char* kStatusAborted = "aborted";     // 2PC abort / lock conflict skip
inline constexpr const char* kStatusNotLeader = "notleader"; // hint only, the client retargets
inline constexpr const char* kStatusReadOK = "read";
inline constexpr const char* kStatusNoReply = "noreply";
// kStatusAccepted answers an eventual-consistency write: the leader has
// appended the entry and broadcast ACCEPT, and the transfer will go on to
// succeed or fail behind the reply.  A later read observes the outcome, and
// the driver reports it at the end of the set.
inline constexpr const char* kStatusAccepted = "accepted";

// A reason refines an aborted Reply: it tells the client whether the outcome
// is permanent or only reflects a lock another in-flight transaction happened
// to hold, in which case re-submitting the transfer is worth while.
inline constexpr const char* kReasonLocked = "locked";

// Config is the cluster layout, sent to every node on flush.
struct Config {
    int clusters = 3;
    int per_cluster = 3;
    int items = 9000;
    std::int64_t start = 10;
    // epoch is bumped by every FLUSH.  A replica stamps its outgoing
    // protocol messages with it and drops incoming ones that carry a
    // different epoch, so a message still in flight when the system is
    // flushed cannot contaminate the next test set.  See README section 10.
    int epoch = 0;
    std::map<int, int> overrides;          // item -> cluster, resharding exceptions
    std::map<std::string, std::string> addrs;
    std::map<std::string, bool> live;

    int cluster_of(int id) const;
};

// range_cluster_of is the mandatory initial range mapping.
int range_cluster_of(int id, int items, int clusters);

// nodes_of returns the node ids of cluster cl (1-based).
std::vector<std::string> nodes_of(int cl, int per_cluster);

// node_id renders the 1-based node index as "nK"; node_index parses it back
// and returns 0 for a malformed id.
std::string node_id(int idx);
int node_index(const std::string& s);

// cluster_of_node returns the 1-based cluster holding node index idx.
int cluster_of_node(int idx, int per_cluster);

// Message is the single wire type.
struct Message {
    Kind kind = Kind::Unknown;
    std::string from;
    std::string to;
    int cluster = 0;
    int epoch = 0;

    Ballot ballot;
    int seq = 0;
    Phase phase = Phase::Noop;
    bool second = false;
    Txn txn;

    std::vector<Entry> entries; // Promise / NewView / SyncRep payload
    int commit_upto = 0;

    // client protocol
    std::string status;
    std::string reason;
    std::int64_t balance = 0;
    std::string leader;

    // administration
    std::int64_t req_id = 0;
    Config config;
    std::vector<int> items;
    std::vector<std::int64_t> values;
    std::string text;
    std::vector<NewViewRecord> views;
    bool ok = false;
    std::string outcome;

    // AdminOutcome names transactions in txn_ids and is answered with the
    // final status the replica recorded for each of them in statuses.
    std::vector<std::string> txn_ids;
    std::vector<std::string> statuses;

    void encode(common::Writer& w) const;
    static std::expected<Message, std::string> decode(std::span<const std::byte> data);
};

} // namespace msg
