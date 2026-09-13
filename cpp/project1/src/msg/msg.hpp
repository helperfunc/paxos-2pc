// Wire types shared by the replicas, the clients and the driver. Everything
// that crosses a process boundary is one of the types declared here; a single
// flat Envelope carries every protocol message, exactly as in the Go original.
#pragma once

#include <compare>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "common/codec.hpp"

namespace pb::msg {

// Ballot is a Multi-Paxos ballot number <round, node>. Ballots are totally
// ordered: first by round, then by node id, so two ballots proposed in the same
// round by different nodes never tie. The defaulted spaceship gives exactly the
// Go Cmp ordering because the members are declared in that order.
struct Ballot {
    int round = 0;
    int node = 0;  // 1..5, the numeric part of "n1".."n5"

    auto operator<=>(const Ballot&) const = default;
    bool operator==(const Ballot&) const = default;

    [[nodiscard]] int cmp(const Ballot& o) const;
    [[nodiscard]] bool is_zero() const { return round == 0 && node == 0; }
    [[nodiscard]] std::string str() const;
    [[nodiscard]] std::string leader_id() const;

    void encode(Writer& w) const;
    static Ballot decode(Reader& r);
};

// node_name maps 3 -> "n3"; node_index maps "n3" -> 3 (0 if not a node name).
std::string node_name(int i);
int node_index(const std::string& id);

// Txn is one transaction. With no op it is the transfer of amt units from
// client from to client to that the CSV test files describe. With an op it is
// one of SmallBank's six (spec bonus 2), in which from and to name SmallBank
// accounts instead of clients.
struct Txn {
    std::string from;
    std::string to;
    int amt = 0;
    // op is empty for the CSV files' transfer; the SmallBank operations name
    // themselves here. It has an initialiser so that the three-field aggregate
    // initialisation used all over the transfer code stays warning-free.
    std::string op = {};

    bool operator==(const Txn&) const = default;
    [[nodiscard]] std::string str() const;

    void encode(Writer& w) const;
    static Txn decode(Reader& r);
};

// The transaction types. The empty op is the transfer of the CSV test files;
// the rest are SmallBank's six.
inline constexpr const char* kOpTransfer = "";
inline constexpr const char* kOpAmalgamate = "amalgamate";
inline constexpr const char* kOpBalance = "balance";
inline constexpr const char* kOpDepositChecking = "deposit";
inline constexpr const char* kOpSendPayment = "payment";
inline constexpr const char* kOpTransactSavings = "savings";
inline constexpr const char* kOpWriteCheck = "writecheck";

// SmallBank keeps its state in the same datastore as the ten clients, under its
// own keys: one checking and one savings balance per account, plus the reserve,
// which stands for the world outside the bank so that money moving in and out of
// an account still leaves the datastore's total alone.
inline constexpr const char* kReserveKey = "bank:reserve";

// checking_key and savings_key are the datastore keys of a SmallBank account's
// two balances.
std::string checking_key(const std::string& acct);
std::string savings_key(const std::string& acct);

// Request is a client request <REQUEST, t, tau, c>. noop marks the filler value
// a new leader inserts for a gap in the sequence space.
struct Request {
    std::string client;
    std::int64_t ts = 0;
    Txn txn;
    bool noop = false;

    bool operator==(const Request&) const = default;
    [[nodiscard]] std::string key() const;
    [[nodiscard]] std::string str() const;

    void encode(Writer& w) const;
    static Request decode(Reader& r);
};

// LogEntry is one (AcceptNum, AcceptSeq, AcceptVal) triple: the unit of the
// AcceptLog carried by promise and new-view messages.
struct LogEntry {
    Ballot ballot;
    int seq = 0;
    Request req;

    bool operator==(const LogEntry&) const = default;
    [[nodiscard]] std::string str() const;

    void encode(Writer& w) const;
    static LogEntry decode(Reader& r);
};

// Kind enumerates the protocol messages.
enum class Kind : std::uint8_t {
    Request = 0,
    Prepare,
    Ack,  // promise
    NewView,
    Accept,
    Accepted,
    Nack,
    Commit,
    Reply,
    Sync,
    SyncResp,
    Checkpoint,
    StateReq,
    StateResp,
};

std::string kind_name(Kind k);

// client_id is the transport address of the process hosting all ten clients.
inline constexpr const char* kClientID = "client";

// ReplyRecord is one entry of a replica's per-client last-reply table, as
// carried by a state transfer.
struct ReplyRecord {
    std::string client;
    std::int64_t ts = 0;
    std::string result;
    Ballot ballot;

    bool operator==(const ReplyRecord&) const = default;
    void encode(Writer& w) const;
    static ReplyRecord decode(Reader& r);
};

// Envelope carries every protocol message; only the fields relevant to the
// kind are populated.
//
//   REQUEST        from, req
//   PREPARE        from, ballot
//   ACK            from, ballot, entries (AcceptLog), chk_seq
//   NEW-VIEW       from, ballot, entries, chk_seq
//   ACCEPT         from, ballot, seq, req
//   ACCEPTED       from, ballot, seq, req
//   NACK           from, ballot, high
//   COMMIT         from, ballot, seq, req
//   REPLY          from, ballot, ts, client, result
//   SYNC           from, from_seq
//   SYNC-RESP      from, ballot, entries
//   CHECKPOINT     from, seq, digest
//   STATE-REQUEST  from, seq
//   STATE-RESPONSE from, ballot, seq, digest, balances, replies
struct Envelope {
    Kind kind = Kind::Request;
    std::string from;
    Ballot ballot;
    int seq = 0;
    Request req;
    std::vector<LogEntry> entries;
    std::string result;
    std::int64_t ts = 0;
    std::string client;
    Ballot high;
    int from_seq = 0;

    // value carries the balance a SmallBank read returns with its REPLY.
    int value = 0;

    // Checkpointing.
    std::string digest;                  // CHECKPOINT, STATE-RESPONSE
    int chk_seq = 0;                     // ACK, NEW-VIEW: the sender's checkpoint
    std::map<std::string, int> balances;  // STATE-RESPONSE: the datastore
    std::vector<ReplyRecord> replies;    // STATE-RESPONSE: the last-reply table

    bool operator==(const Envelope&) const = default;
    [[nodiscard]] std::string str() const;

    void encode(Writer& w) const;
    static Envelope decode(Reader& r);
};

// Results of executing a transfer.
inline constexpr const char* kResultSuccess = "success";
inline constexpr const char* kResultFailed = "failed";
inline constexpr const char* kResultNoOp = "no-op";
inline constexpr const char* kResultDuplicate = "duplicate";
// kResultSuperseded is the outcome of an instance that is executed as a no-op
// because the client that issued it has already been answered for a newer
// timestamp: the request can never take effect, and the client is told so
// instead of being left without an outcome.
inline constexpr const char* kResultSuperseded = "superseded";

// Status codes reported by PrintStatus.
inline constexpr const char* kStatusAccepted = "A";
inline constexpr const char* kStatusCommitted = "C";
inline constexpr const char* kStatusExecuted = "E";
inline constexpr const char* kStatusNone = "X";

// CheckpointRecord is one checkpoint a replica has taken part in. how says
// where it came from: "made" (the leader took it), "verified" (the digest
// matched the state this replica had executed), "adopted" (this replica was
// already past it, so the digest could not be recomputed) or "state transfer"
// (the replica was behind and fetched the state).
struct CheckpointRecord {
    int seq = 0;
    std::string digest;
    int set = 0;
    std::string how;

    bool operator==(const CheckpointRecord&) const = default;
    [[nodiscard]] std::string str() const;
    void encode(Writer& w) const;
    static CheckpointRecord decode(Reader& r);
};

// short_digest abbreviates a hex digest for printing.
std::string short_digest(const std::string& d);

// ViewRecord is one new-view message observed by a node, tagged with the test
// set during which it was exchanged.
struct ViewRecord {
    int set = 0;
    Ballot ballot;
    std::vector<LogEntry> entries;
    std::string origin;  // "sent" or "received"
    int chk_seq = 0;     // the checkpoint the new view was built above, 0 if none

    bool operator==(const ViewRecord&) const = default;
    void encode(Writer& w) const;
    static ViewRecord decode(Reader& r);
};

// LogLine is one line of a node's PrintLog output.
struct LogLine {
    int seq = 0;
    Ballot ballot;
    Request req;
    std::string status;
    std::string result;

    bool operator==(const LogLine&) const = default;
    [[nodiscard]] std::string str() const;
    void encode(Writer& w) const;
    static LogLine decode(Reader& r);
};

// NodeStatus is the control-plane snapshot of a replica.
struct NodeStatus {
    std::string id;
    bool live = false;
    bool is_leader = false;
    std::string leader;
    Ballot ballot;
    Ballot promised;
    int last_exec = 0;
    int max_seq = 0;
    int pending = 0;
    int checkpoint = 0;  // sequence number of the latest checkpoint held, 0 if none
    std::map<std::string, int> balances;

    bool operator==(const NodeStatus&) const = default;
    void encode(Writer& w) const;
    static NodeStatus decode(Reader& r);
};

// format_db renders a balance map in sorted key order with the total.
std::string format_db(const std::map<std::string, int>& db);

// format_db_keys renders only the given keys, in the order they are given; with
// no keys it renders the whole map. The datastore holds the SmallBank accounts
// as well as the ten clients, so PrintDB uses this to show A..J unless it is
// asked for everything.
std::string format_db_keys(const std::map<std::string, int>& db,
                           const std::vector<std::string>& keys);

}  // namespace pb::msg
