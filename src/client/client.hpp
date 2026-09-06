// The ten banking clients A..J.
//
// The spec allows the clients to live in one process as long as each keeps its
// own timer and its own state. The Go version gave each client a goroutine; the
// C++ port keeps CONVENTIONS.md's single-threaded design instead: the hub owns
// one event loop and each client is a state record inside it with its own
// timer, its own leader hint and its own closed-loop request queue. Behaviour
// is identical - a client still waits for the reply to its previous request
// before issuing the next, and clients of different letters still make progress
// independently.
//
// Each client tracks the leader from the ballot carried by the messages it
// receives: the REPLY to its own request, and the NACK redirect a backup sends
// when it is handed a request it cannot serve. The only state shared between
// clients is the timestamp counter.
#pragma once

#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/eventloop.hpp"
#include "msg/msg.hpp"
#include "transport/transport.hpp"

namespace pb::client {

// NoReply is the recorded result of a transaction the client gave up on.
inline constexpr const char* kNoReply = "no reply";

// FirstLeader is the node every client addresses before it has seen a ballot.
inline constexpr const char* kFirstLeader = "n1";

// Outcome of one submitted transaction.
struct Outcome {
    std::string client;
    msg::Txn txn;
    std::int64_t ts = 0;
    std::string result;  // success, failed or kNoReply
    int value = 0;       // what a SmallBank read returned
    std::chrono::microseconds latency{0};
    int sends = 0;
};

// Abandoned is a request whose client gave up before any reply arrived. The
// hub keeps it in a per-client table keyed by timestamp instead of forgetting
// it, so that a reply arriving later - success, failed or superseded - can
// still be attributed to it.
struct Abandoned {
    std::string client;
    msg::Txn txn;
    std::int64_t ts = 0;
    int set = 0;    // the test set the request was issued in
    int sends = 0;  // how many times it had been transmitted when the client gave up

    [[nodiscard]] std::string str() const;
};

// LateOutcome is the outcome of an abandoned request, learned from a reply
// that arrived after its client had already given up.
struct LateOutcome {
    Abandoned req;
    std::string result;                  // success, failed or superseded
    std::chrono::microseconds after{0};  // how long after giving up the reply arrived
};

struct Config {
    std::vector<std::string> clients;  // "A".."J"
    std::vector<std::string> nodes;    // "n1".."n5"
    Millis timeout{1000};
    int max_sends = 5;  // first send plus four retries
    std::function<void(const std::string& node, const msg::Envelope& e)> send;
};

class Hub {
public:
    explicit Hub(Config cfg);
    Hub(const Hub&) = delete;
    Hub& operator=(const Hub&) = delete;
    ~Hub();

    void start();
    void close();

    // submit hands a transaction to its sender's client record. The future
    // yields the outcome once that client has a reply or has given up.
    std::future<Outcome> submit(const msg::Txn& t) { return submit_as(t.from, t); }

    // submit_as hands a transaction to a named client record. The SmallBank
    // benchmark needs it because its transactions name accounts rather than one
    // of the ten clients, but they still have to be issued by a client, since
    // the timestamps that make execution exactly-once are per client.
    std::future<Outcome> submit_as(const std::string& id, const msg::Txn& t);

    // deliver routes an inbound message to the client it belongs to.
    void deliver(const msg::Envelope& e);
    std::shared_ptr<Inbox> inbox();

    // begin_set tags requests submitted from now on with the given test-set
    // number, so that a late outcome can name the set its request came from.
    void begin_set(int n);
    // take_late returns the late outcomes that have arrived since it was last
    // called, oldest first, and clears them.
    std::vector<LateOutcome> take_late();
    // unresolved returns every abandoned request whose outcome is still
    // unknown, in issue order.
    [[nodiscard]] std::vector<Abandoned> unresolved() const;

    // leader is the node most recently reported as leader to any client. It is
    // the driver's fallback when no connected replica admits to being leader;
    // the clients themselves never route by it.
    [[nodiscard]] std::string leader() const;
    // hints returns each client's own believed leader.
    [[nodiscard]] std::map<std::string, std::string> hints() const;

private:
    struct Job {
        msg::Txn txn;
        std::promise<Outcome> done;
    };

    struct State {
        std::string id;
        std::string hint_leader = kFirstLeader;
        msg::Ballot hint_ballot;
        std::deque<Job> queue;
        bool busy = false;
        msg::Request req;
        int sends = 0;
        int set = 0;  // the test set the current request was issued in
        TimePoint start{};
        EventLoop::TimerId timer = 0;
        std::promise<Outcome> done;
    };

    // AbandonedReq is the table entry behind an Abandoned request; result stays
    // empty until a late reply arrives.
    struct AbandonedReq {
        Abandoned req;
        TimePoint gave_up{};
        std::string result;
    };

    void abandon(const State& c);
    void note_late(const msg::Envelope& e);

    void start_next(State& c);
    void transmit(State& c, bool broadcast);
    void arm_timer(State& c);
    void on_timeout(const std::string& id, EventLoop::TimerId timer);
    void finish(State& c, const std::string& result, int value = 0);
    void note_leader(State& c, const msg::Ballot& b);

    Config cfg_;
    EventLoop loop_;
    std::map<std::string, State> clients_;
    std::int64_t ts_ = 0;
    bool running_ = false;

    mutable std::mutex hint_mu_;
    std::map<std::string, std::string> hint_snapshot_;
    std::string recent_ = kFirstLeader;

    // The abandoned-request bookkeeping. It is written on the hub's loop
    // thread and read by the driver thread, so it has its own lock: cur_set_ is
    // the set requests are currently being issued in, abandoned_ holds, per
    // client and keyed by timestamp, every request that client gave up on, and
    // late_ collects the outcomes that have arrived for them since the driver
    // last asked.
    mutable std::mutex late_mu_;
    int cur_set_ = 0;
    std::map<std::string, std::map<std::int64_t, AbandonedReq>> abandoned_;
    std::vector<LateOutcome> late_;
};

}  // namespace pb::client
