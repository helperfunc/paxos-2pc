// The single client process of the system.  It owns the shard mapping, tracks
// the current leader of every cluster, retries requests that time out,
// measures latency, and carries the administrative channel the driver uses to
// flush, fail, recover and inspect nodes.
//
// Incoming messages are dispatched on the client's own event-loop thread;
// transactions may be submitted from many driver threads at once, so the
// tables those threads share are mutex-guarded.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "common/eventloop.hpp"
#include "msg/msg.hpp"
#include "transport/transport.hpp"

namespace client {

inline constexpr const char* kEndpoint = "client";

using Duration = std::chrono::steady_clock::duration;
using common::Clock;
using common::TimePoint;

// Result is the outcome of one submitted transaction.
struct Result {
    msg::Txn txn;
    std::string status = msg::kStatusNoReply;
    std::string reason;
    std::int64_t balance = 0;
    std::string from;
    Duration latency{};
    TimePoint sent;
    TimePoint done;
    bool replied = false;
    int retries = 0; // re-submissions spent on lock conflicts

    bool committed() const { return status == msg::kStatusSuccess; }

    // accepted reports whether this is an eventual-consistency write the
    // leader acknowledged before running consensus.  Its real outcome is
    // observed later, by a read or by the driver's end-of-set report.
    bool accepted() const { return status == msg::kStatusAccepted; }

    // locked_out reports whether the transaction was refused only because one
    // of its records was locked by another in-flight transaction: the leader
    // skipped it, or a two-phase commit aborted on the participant's lock.
    // Such an outcome is transient, so re-submitting is worth while.  An
    // insufficient balance, and a request that got no reply at all, are not.
    bool locked_out() const
    {
        return replied && status == msg::kStatusAborted && reason == msg::kReasonLocked;
    }
};

struct Options {
    msg::Config config;
    int retries = 4;                               // attempts per transaction
    Duration timeout = std::chrono::seconds(1);    // per-attempt timeout
    Duration admin_wait = std::chrono::seconds(3); // administrative request timeout
    // retry_locked bounds how often submit re-sends a transfer that was
    // refused because a record was locked.  Zero disables the behaviour.
    int retry_locked = 0;
    bool fresh_incarnation = false; // durable sessions must not reuse old request IDs
};

struct Stats {
    int total = 0;
    int replied = 0;
    int commits = 0;
    // accepted counts eventual-consistency writes the leader acknowledged
    // before running consensus.  throughput counts them alongside commits,
    // because "accepted" is what the client waited for; under the other levels
    // it is zero and the figure is unchanged.
    int accepted = 0;
    Duration mean{};
    Duration median{};
    Duration p99{};
    Duration max{};
    Duration wall{};
    double throughput = 0;
};

class Client {
public:
    explicit Client(Options o);
    ~Client();

    void set_transport(transport::Transport* tr) { tr_ = tr; }
    void start();
    void stop();

    // deliver is the transport callback.
    void deliver(msg::Message&& m);

    msg::Config config() const;
    void set_config(const msg::Config& cfg);
    void add_overrides(const std::map<int, int>& ov);
    void set_live(const std::map<std::string, bool>& live);
    int cluster_of(int id) const;
    std::vector<std::string> all_nodes() const;

    // next_txn builds a transaction with a fresh client timestamp, at the
    // default (unspecified) level: the behaviour the specification asks for.
    msg::Txn next_txn(int sender, int receiver, std::int64_t amount, bool read_only);
    // next_txn_at is next_txn with an explicit consistency level; an empty
    // level means msg::kUnspecified.
    msg::Txn next_txn_at(int sender, int receiver, std::int64_t amount, bool read_only,
                         const std::string& level);

    // do_txn submits one transaction and blocks until a reply arrives or the
    // retry budget is exhausted.
    Result do_txn(const msg::Txn& t);

    // submit is do_txn plus the lock-conflict retry: a transfer the leader
    // skipped because one of its records was locked (or a cross-shard transfer
    // the participant aborted for the same reason) is re-submitted as a *new*
    // request with a fresh timestamp, so the replicas' exactly-once cache does
    // not answer it from the previous reply.  The reported latency covers the
    // whole sequence, from the first send to the final reply.
    Result submit(int sender, int receiver, std::int64_t amount, bool read_only);

    // submit_at is submit at an explicit consistency level; an empty level
    // means msg::kUnspecified.
    Result submit_at(int sender, int receiver, std::int64_t amount, bool read_only,
                     const std::string& level);

    void reset_stats();
    Stats snapshot(Duration wall) const;

    std::vector<msg::Txn> history() const;
    void clear_history();

    // admin sends one administrative message to a node and waits for its
    // reply.
    std::expected<msg::Message, std::string> admin(const std::string& node, msg::Message m);

    // admin_all fans an administrative message out to every node in parallel
    // and collects the replies.
    std::map<std::string, msg::Message> admin_all(const std::vector<std::string>& nodes,
                                                  const std::function<msg::Message(const std::string&)>& mk);

private:
    struct Pend {
        std::mutex mu;
        std::condition_variable cv;
        std::optional<msg::Message> reply;
        int hints = 0;
    };
    struct AdminSlot {
        std::mutex mu;
        std::condition_variable cv;
        std::optional<msg::Message> reply;
    };

    void handle(const msg::Message& m);
    void reset_leaders();
    std::vector<std::string> candidates(int cl) const; // caller holds mu_
    Result attempt(const msg::Txn& t);
    void record(const Result& r);

    Options opts_;
    transport::Transport* tr_ = nullptr;
    common::EventLoop loop_;
    bool started_ = false;

    mutable std::mutex mu_;
    msg::Config cfg_;
    std::map<int, std::string> leaders_;
    std::map<int, int> rr_;
    std::map<std::string, std::shared_ptr<Pend>> pends_;
    std::map<std::int64_t, std::shared_ptr<AdminSlot>> admins_;

    std::atomic<std::int64_t> seq_{0};
    std::atomic<std::int64_t> req_id_{0};
    std::string incarnation_;

    mutable std::mutex stat_mu_;
    std::vector<Duration> latencies_;
    int commits_ = 0;
    int accepted_ = 0;
    int total_ = 0;
    std::vector<msg::Txn> history_;
};

// backoff is the randomised pause before the nth re-submission: 10 ms doubled
// n-1 times, capped at 200 ms, jittered over [d/2, 3d/2).
Duration backoff(int n);

} // namespace client
