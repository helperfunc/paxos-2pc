// A replica: Multi-Paxos for intra-cluster replication, a lock table, a
// write-ahead log, and the coordinator and participant roles of two-phase
// commit for cross-shard transactions.
//
// Every field below is touched by the node's event-loop thread only.  The
// transport posts incoming messages into that loop and the loop fires the
// periodic tick, so the replica is a genuine single-threaded state machine and
// needs no locks.  The state is public because the unit tests drive it
// directly, exactly as the Go implementation's in-package tests do.
#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "common/eventloop.hpp"
#include "msg/msg.hpp"
#include "store/store.hpp"
#include "transport/transport.hpp"

namespace node {

using common::Clock;
using common::TimePoint;
using Duration = std::chrono::steady_clock::duration;

// Timers collects every protocol timeout; the defaults are the values the Go
// README records.
struct Timers {
    Duration tick = std::chrono::milliseconds(20);         // granularity of the background timer
    Duration election = std::chrono::milliseconds(300);    // silence before the leader is presumed dead
    Duration elect_delay = std::chrono::milliseconds(40);  // per-node stagger before an election
    Duration heartbeat = std::chrono::milliseconds(60);    // leader heartbeat period
    Duration retransmit = std::chrono::milliseconds(200);  // re-send of uncommitted ACCEPTs
    Duration prepared = std::chrono::milliseconds(2000);   // coordinator waiting for PREPARED
    Duration resend = std::chrono::milliseconds(500);      // 2PC COMMIT/ABORT re-send until ACK
    Duration read_wait = std::chrono::milliseconds(800);   // longest a read waits for the log to drain

    // decision is the period of the termination protocol: how often an
    // in-doubt participant leader asks the coordinator cluster what the
    // outcome of a transaction it has voted PREPARED for was.  It is the
    // --decision-retry flag.
    Duration decision = std::chrono::milliseconds(500);
};

struct Options {
    std::string id;
    std::string dir = "data";
    bool verbose = false;
    bool durable = false;
    bool resume = false;
    Timers timers;
    msg::Config config;
};

// Outcome is the reply a transaction produced, cached for exactly-once
// semantics.
struct Outcome {
    std::string status;
    std::string reason;
    std::int64_t balance = 0;
};

struct PendingRead {
    msg::Txn txn;
    int wait_seq = 0;
    TimePoint deadline;
    std::int64_t probe_id = 0;
    msg::Ballot ballot;
    std::set<std::string> votes;
    TimePoint last_probe;
};

// CoordState is the coordinator cluster's view of one cross-shard transaction.
struct CoordState {
    msg::Txn txn;
    int seq = 0;        // sequence number of the P entry; the C/A entry reuses it
    int part = 0;       // participant cluster
    bool prepared = false;
    bool part_aborted = false;
    bool own_done = false; // our own P entry has executed
    bool own_ok = false;   // ... and the debit actually happened
    bool proposed = false; // the second-round entry has been proposed
    bool decided = false;
    msg::Phase decision = msg::Phase::Noop;
    bool acked = false;
    TimePoint deadline; // waiting for PREPARED
    TimePoint last_send;
    int sends = 0;
};

// PartState is the participant cluster's view of one cross-shard transaction.
//
// A participant that has voted PREPARED is *in doubt* until it learns the
// outcome, and it never resolves that doubt by itself: the coordinator may
// already have committed.  next_ask drives the termination protocol instead --
// while in doubt the leader asks the coordinator cluster for the decision every
// Timers::decision, and the locks the prepare round took stay held.  That is
// the blocking behaviour two-phase commit requires.
struct PartState {
    msg::Txn txn;
    int seq = 0;
    bool prepared = false; // our P entry executed (the credit was applied)
    bool voted = false;
    bool vote_abort = false;
    bool proposed = false;
    bool decided = false;
    msg::Kind pending = msg::Kind::Unknown; // decision that arrived before our prepare executed
    // next_ask is when the next DECISION-REQUEST goes out; it is default
    // constructed while we are not in doubt.
    TimePoint next_ask;
};

class Node {
public:
    static std::expected<std::unique_ptr<Node>, std::string> create(Options o);
    ~Node();

    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;

    const std::string& id() const { return id_; }

    // set_transport wires the replica to the network; call it before start.
    void set_transport(transport::Transport* tr) { tr_ = tr; }

    // deliver is the transport callback: it posts the message into the loop.
    void deliver(msg::Message&& m);

    void start();
    void stop();

    // run_on_loop executes fn on the loop thread and waits for it; the tests
    // and the in-process deployment use it to inspect the replica.
    void run_on_loop(const std::function<void()>& fn) { loop_.call(fn); }

    // ---------------------------------------------------------- state ------
    // Only the loop thread touches anything below.

    std::string id_;
    int idx_ = 0;
    int cl_ = 0;
    transport::Transport* tr_ = nullptr;
    Timers tm_;
    std::string dir_;
    bool verbose_ = false;

    msg::Config cfg_;
    std::vector<std::string> peers_; // node ids of my cluster, including me
    int quorum_ = 2;

    std::unique_ptr<store::Store> db_;
    bool failed_ = false;
    std::string storage_fault_; // latched until a successful explicit FLUSH
    bool durable_ = false;
    bool durable_event_ = false;
    bool shutdown_pending_ = false;
    std::vector<msg::Message> durable_sends_;

    // --- Multi-Paxos ---
    msg::Ballot promised_; // highest ballot promised
    msg::Ballot ballot_;   // ballot of the current view
    bool is_leader_ = false;
    std::string leader_;
    TimePoint last_leader_;
    bool candidate_ = false;
    std::map<std::string, std::vector<msg::Entry>> promises_;
    TimePoint elect_at_; // default-constructed when no election is scheduled
    std::optional<msg::Message> pending_prepare_;
    TimePoint last_prepare_;


    std::map<int, msg::Entry> seq_log_; // Noop / Intra / Prep / standalone abort vote
    std::map<int, msg::Entry> ca_log_;  // second-round Cmt / Abrt of a cross-shard txn
    std::map<msg::Key, std::set<std::string>> votes_;
    std::map<msg::Key, TimePoint> sent_;

    int last_exec_ = 0; // highest sequence number executed (contiguous)
    int max_seq_ = 0;   // highest sequence number known
    int next_seq_ = 1;  // next sequence number this leader will hand out
    std::set<int> ca_done_;
    std::set<int> ca_waiting_; // executed P entries whose C/A is not yet known

    // --- application state ---
    std::map<int, std::string> locks_;                       // item -> owning transaction id
    std::map<std::string, std::map<int, std::int64_t>> wal_; // txn id -> applied deltas, negate to undo
    std::map<std::string, bool> prep_;                       // txn id -> the prepare phase moved money
    std::map<std::string, Outcome> done_;                    // txn id -> reply already produced
    std::set<std::string> executed_txns_;                    // chosen first-phase requests already executed
    std::set<std::string> live_txns_;                        // transactions currently being processed

    // --- two-phase commit ---
    std::map<std::string, CoordState> coords_;
    std::map<std::string, PartState> parts_;

    // --- misc ---
    std::vector<msg::NewViewRecord> views_;
    std::vector<msg::Message> pending_; // client / 2PC work buffered while there is no leader
    std::vector<PendingRead> reads_;
    std::int64_t read_probe_ = 0;
    TimePoint last_beat_;
    // The catch-up watch: the point the log had reached when it last moved,
    // and the lowest second-round entry that was waiting for its decision
    // then.  A replica only pulls once neither has changed for a whole
    // retransmission period (see stalled).
    TimePoint last_sync_;
    int stuck_exec_ = 0;
    TimePoint stuck_exec_at_;
    int stuck_ca_ = 0;
    TimePoint stuck_ca_at_;
    int ca_scan_ = 0; // no second-round entry below this is still waiting

    // ---------------------------------------------------------- protocol ---
    void handle(msg::Message& m);
    void tick();
    void handle_impl(msg::Message& m);
    void tick_impl();
    void durable_event(const std::function<void()>& action, const msg::Message* request = nullptr);
    std::vector<std::byte> encode_state() const;
    void restore_state(const std::vector<std::byte>& state, bool restart);
    void reset(const msg::Config& cfg);
    void fail_storage(const std::string& error);
    bool owns(int id) const { return cfg_.cluster_of(id) == cl_; }

    void send(const std::string& to, msg::Message m);
    void send_admin(const std::string& to, msg::Message m);
    void broadcast(const msg::Message& m);
    void broadcast_cluster(int cl, const msg::Message& m);

    void handle_admin(const msg::Message& m);
    std::vector<int> locked_items() const;

    // paxos.cpp
    void start_election();
    std::vector<msg::Entry> snapshot_entries() const;
    void on_prepare(const msg::Message& m);
    void promise_prepare(const msg::Message& m);
    void on_promise(const msg::Message& m);
    void check_promises(const msg::Ballot& b);
    void record_view(const std::string& leader, const msg::Ballot& b,
                     const std::vector<msg::Entry>& entries, const std::vector<int>& noops, int commit_upto);
    void on_new_view(const msg::Message& m);
    void on_heartbeat(const msg::Message& m);
    void on_heartbeat_ack(const msg::Message& m);
    void probe_read(PendingRead& read, TimePoint now);
    void store_entry(const msg::Entry& e);
    bool can_propose() const { return storage_fault_.empty() && !failed_ && is_leader_ && ballot_.node == idx_ && ballot_ == promised_; }
    void propose(msg::Entry e);
    void on_accept(const msg::Message& m);
    msg::Entry* lookup(int seq, bool second);
    void on_accepted(const msg::Message& m);
    void check_accept_quorum(const msg::Key& k);
    void on_commit(const msg::Message& m);
    void commit_entry(const msg::Entry& e);
    void advance();
    void apply_installed_decisions();
    void rebuild_pending_requests();
    void retransmit(TimePoint now);
    int lagging_ca(int commit_upto);
    std::vector<int> missing_ca() const;
    bool stalled(int commit_upto);
    void maybe_sync(int commit_upto);
    void request_sync();
    void on_sync(const msg::Message& m);
    void on_sync_reply(const msg::Message& m);
    void schedule_election();
    void replay_pending();
    void buffer(const msg::Message& m);

    // exec.cpp
    bool locked(int id) const { return locks_.contains(id); }
    void lock(int id, const std::string& txn);
    void release(const std::string& txn);
    void reply(const msg::Txn& t, const std::string& status, const std::string& reason, std::int64_t bal);
    void finish(const msg::Txn& t, const std::string& status, const std::string& reason, std::int64_t bal);
    void on_request(const msg::Message& m);
    void start_intra(const msg::Txn& t);
    void reply_accepted(const msg::Txn& t);
    void replica_read(const msg::Txn& t);
    void start_read(const msg::Txn& t);
    void tick_reads(TimePoint now);
    void exec_seq(const msg::Entry& e);
    void exec_prepare(const msg::Entry& e);
    void exec_ca(const msg::Entry& e);

    // twopc.cpp
    void start_cross(const msg::Txn& t, int rc);
    void on_two_pc(const msg::Message& m);
    bool leader_or_defer(const msg::Message& m);
    void on_prepare_request(const msg::Txn& t);
    void on_decision(const msg::Message& m);
    void on_decision_request(const msg::Message& m);
    void ask_decision(PartState& p, TimePoint now);
    bool in_doubt_participant() const;
    std::optional<std::string> decision_for(const std::string& id) const;
    const msg::Entry* prep_entry(const std::string& id) const;
    void resolve_in_doubt(const msg::Txn& t);
    void send_decision(CoordState& c, TimePoint now);
    void tick_coordinators(TimePoint now);
    void tick_participants(TimePoint now);
    void recover_in_doubt();

    void vlog(const std::string& text) const;

private:
    Node() = default;

    common::EventLoop loop_;
    bool started_ = false;
};

// elapsed reports how long ago t was, treating a default-constructed time
// point as "never", which is what the Go zero time.Time did.
inline Duration elapsed(TimePoint now, TimePoint t)
{
    if (t == TimePoint{}) {
        return std::chrono::hours(24);
    }
    return now - t;
}

} // namespace node
