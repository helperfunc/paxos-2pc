// Replica is the Stable-Leader (Multi-)Paxos state machine running the banking
// application. It contains no threading at all: every entry point takes the
// current time and every outbound message goes through a sender callback, so
// the same class is driven by the node's event loop in production and directly
// by the unit tests.
//
// The protocol decisions ported from the Go original are:
//   * election timer = spec strategy 2 (tracks one pending request at a time);
//   * an idle replica promises immediately, a defending one buffers the
//     PREPARE until its own timer expires;
//   * a stale PREPARE/ACCEPT is answered with a NACK carrying the higher
//     ballot, so an old leader steps down in one round trip;
//   * the leader retransmits uncommitted ACCEPTs and committed COMMITs;
//   * catch-up is an active pull (SYNC / SYNC-RESP);
//   * a per-client last-reply table gives exactly-once semantics on both the
//     receive path and the execute path;
//   * a new leader fills sequence-number gaps with no-ops in its NEW-VIEW.
#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "common/eventloop.hpp"
#include "msg/msg.hpp"

namespace pb::node {

// Instance is one Paxos instance, i.e. one sequence number in the log.
struct Instance {
    int seq = 0;
    msg::Ballot accept_b;  // ballot under which the value was accepted
    msg::Request req;
    bool accepted = false;
    bool committed = false;
    bool executed = false;
    std::string result;
    std::set<std::string> votes;  // leader side: who sent ACCEPTED for this ballot

    [[nodiscard]] std::string status() const;
};

// Config parameterises a replica. The timer values are the tuned ones from the
// Go README section 4.7.
struct Config {
    std::string id;                       // "n1".."n5"
    std::vector<std::string> peers;       // every node id, including id
    std::vector<std::string> clients;     // client names, e.g. A..J
    bool verbose = false;
    int initial_balance = 10;

    Millis tick{20};              // granularity of the internal timer loop
    Millis election_timeout{300};  // t: election timer while a request is pending
    Millis prepare_quiet{150};     // tp: do not propose if a PREPARE was seen this recently
    Millis retransmit{200};        // leader re-sends ACCEPT/COMMIT this often
    Millis sync_every{500};        // catch-up probe interval

    // checkpoint_period is how many executed requests separate two checkpoints
    // (spec bonus 1). Checkpointing is a bonus feature and is off unless it is
    // asked for, so the zero value - like any negative value - disables it: a
    // replica configured that way never sends a CHECKPOINT, and so never sends
    // or receives a state transfer either.
    int checkpoint_period = 0;

    void defaults();
};

// promise_grace is how long a candidate waits for extra promises after the
// (f+1)-th one arrives. It is a recovery optimisation, not a safety
// requirement: more AcceptLogs means fewer sequence numbers filled with no-ops.
inline constexpr Millis kPromiseGrace{60};

// sync_batch caps how many instances one SYNC-RESP carries.
inline constexpr int kSyncBatch = 200;

class Replica {
public:
    using Sender = std::function<void(const std::string& to, const msg::Envelope& e)>;

    explicit Replica(Config cfg);

    void set_sender(Sender s) { sender_ = std::move(s); }
    [[nodiscard]] const std::string& id() const { return id_; }

    // ------------------------------------------------------------ entry points
    void deliver(const msg::Envelope& e, TimePoint now);
    void tick(TimePoint now);

    // ------------------------------------------------------------ control API
    // set_live connects or disconnects the replica. A disconnected replica keeps
    // running but drops every inbound and outbound message and stops its timers;
    // on reconnect it resumes as a backup and asks its peers for what it missed.
    void set_live(bool live, TimePoint now);
    [[nodiscard]] bool live() const { return live_; }
    void begin_set(int set) { cur_set_ = set; }

    [[nodiscard]] msg::NodeStatus status() const;
    [[nodiscard]] std::map<std::string, int> db() const { return balances_; }
    [[nodiscard]] std::vector<msg::LogLine> log_lines() const;
    [[nodiscard]] std::string seq_status(int seq) const;
    [[nodiscard]] std::vector<msg::ViewRecord> views() const { return views_; }
    // checkpoints returns the checkpoints this replica has recorded, oldest
    // first. Only the last one is protocol state - the spec has a node discard
    // every earlier checkpoint - but the whole list is kept, compactly, so that
    // PrintCheckpoints can show how the run progressed.
    [[nodiscard]] std::vector<msg::CheckpointRecord> checkpoints() const { return chk_history_; }

    // ---------------------------------------------- protocol steps (also tests)
    void on_request(const msg::Envelope& e);
    void on_prepare(const msg::Envelope& e);
    void on_ack(const msg::Envelope& e);
    void on_new_view(const msg::Envelope& e);
    void on_accept(const msg::Envelope& e);
    void on_accepted(const msg::Envelope& e);
    void on_nack(const msg::Envelope& e);
    void on_commit(const msg::Envelope& e);
    void on_sync(const msg::Envelope& e);
    void on_sync_resp(const msg::Envelope& e);
    void on_checkpoint(const msg::Envelope& e);
    void on_state_req(const msg::Envelope& e);
    void on_state_resp(const msg::Envelope& e);

    void on_timer_expired();
    void start_election();
    void become_leader();
    void commit_value(const msg::Ballot& b, int seq, const msg::Request& req);
    void try_execute();

    // ---------------------------------------------------- state, for the tests
    [[nodiscard]] const std::map<int, Instance>& log() const { return log_; }
    [[nodiscard]] const std::map<std::string, int>& balances() const { return balances_; }
    [[nodiscard]] int next_seq() const { return next_seq_; }
    [[nodiscard]] int last_exec() const { return last_exec_; }
    [[nodiscard]] bool is_leader() const { return is_leader_; }
    [[nodiscard]] std::size_t buffered_prepares() const { return buf_prepare_.size(); }
    [[nodiscard]] const std::vector<msg::ViewRecord>& recorded_views() const { return views_; }
    [[nodiscard]] msg::Ballot promised() const { return promised_; }
    [[nodiscard]] TimePoint deadline() const { return deadline_; }
    [[nodiscard]] int checkpoint_seq() const { return chk_seq_; }
    [[nodiscard]] const std::string& checkpoint_digest() const { return chk_digest_; }
    // state_digest is the SHA-256 of a canonical encoding of the replicated
    // state; two replicas that executed the same prefix of the log produce the
    // same digest.
    [[nodiscard]] std::string state_digest() const;

    void set_now(TimePoint now) { now_ = now; }
    void set_promised(msg::Ballot b) { promised_ = b; }
    void set_view(msg::Ballot b) { view_ = b; }
    void set_leader(std::string id) { leader_ = std::move(id); }
    void set_is_leader(bool v) { is_leader_ = v; }
    // AckInfo is what one promise contributed to an election: the sender's
    // AcceptLog - which holds nothing at or below its own checkpoint - and the
    // sequence number of that checkpoint.
    struct AckInfo {
        std::vector<msg::LogEntry> entries;
        int chk = 0;
    };

    void set_election(msg::Ballot b, std::map<std::string, AckInfo> acks);

private:
    struct PendingReq {
        msg::Request req;
        std::uint64_t arrival = 0;
    };

    void send(const std::string& to, msg::Envelope e);
    void broadcast(const msg::Envelope& e);
    void vlog(const std::string& text) const;
    [[nodiscard]] std::string describe() const;

    [[nodiscard]] Millis election_timeout();
    void update_timer();
    [[nodiscard]] std::vector<msg::LogEntry> accept_log() const;
    [[nodiscard]] int seq_of(const std::string& key) const;
    [[nodiscard]] bool defending() const { return !pending_.empty() && !stalled_; }

    void note_request(const msg::Request& req);
    [[nodiscard]] std::vector<msg::Request> pending_sorted() const;
    void relay_pending();
    void propose_pending();
    void propose(const msg::Request& req);

    bool flush_prepares();
    void promise_to(const msg::Ballot& b, const std::string& to);
    void check_commit(Instance& inst);
    void adopt_view(const msg::Ballot& b);
    Instance& adopt(const msg::Ballot& b, int seq, const msg::Request& req);
    Instance* adopt_or_null(const msg::Ballot& b, int seq, const msg::Request& req);
    void execute(Instance& inst);
    void retransmit();
    void send_sync();
    void maybe_sync();

    // SmallBank (smallbank.cpp).
    std::string apply_smallbank(const msg::Txn& t);
    [[nodiscard]] int smallbank_balance(const std::string& acct) const;
    void answer_balance(const msg::Request& req);

    // Checkpointing (checkpoint.cpp).
    [[nodiscard]] std::vector<msg::ReplyRecord> reply_records() const;
    void maybe_checkpoint();
    void install_checkpoint(int seq, const std::string& digest, const std::string& how);
    void request_state(int seq, const std::string& from);
    void retry_state();

    Config cfg_;
    std::string id_;
    int idx_ = 0;
    std::vector<std::string> all_;
    std::size_t quorum_ = 0;
    Sender sender_;
    std::mt19937_64 rng_;

    bool live_ = true;

    // Paxos state.
    msg::Ballot promised_;  // highest ballot promised; nothing lower is accepted
    msg::Ballot view_;      // ballot of the view we currently follow
    std::string leader_;    // node id of the leader of view_, "" if unknown
    bool is_leader_ = false;

    std::map<int, Instance> log_;
    int max_seq_ = 0;
    int next_seq_ = 1;  // leader: next sequence number to hand out
    int last_exec_ = 0;

    // Election state.
    bool electing_ = false;
    msg::Ballot elect_b_;
    std::map<std::string, AckInfo> acks_;
    std::optional<TimePoint> elect_deadline_;
    std::optional<TimePoint> last_prepare_;
    std::vector<msg::Envelope> buf_prepare_;
    int attempts_ = 0;

    // Request bookkeeping.
    std::map<std::string, PendingReq> pending_;
    std::uint64_t arrival_cnt_ = 0;
    std::map<std::string, msg::Envelope> last_rep_;  // exactly-once table

    // Application state.
    std::map<std::string, int> balances_;

    // Checkpointing (spec bonus 1). Only the latest checkpoint is protocol
    // state; chk_history_ is a compact record of the earlier ones so that
    // PrintCheckpoints can show how the run progressed.
    int chk_seq_ = 0;
    std::string chk_digest_;
    std::vector<msg::CheckpointRecord> chk_history_;
    int want_state_ = 0;         // a state transfer up to this sequence number is outstanding
    bool state_repair_ = false;  // it is repairing state that failed a digest check

    // Timers.
    bool timer_running_ = false;
    std::optional<std::string> timer_request_;
    TimePoint deadline_{};
    bool stalled_ = false;  // the election timer expired while work was outstanding
    std::optional<TimePoint> last_retx_;
    std::optional<TimePoint> last_sync_;

    std::vector<msg::ViewRecord> views_;
    int cur_set_ = 0;

    TimePoint now_{};
};

}  // namespace pb::node
