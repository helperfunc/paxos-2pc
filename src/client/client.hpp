// The ten banking clients.
//
// They all live in one process and on one event loop, but each keeps its own
// timer, timestamp counter and view estimate, and each is closed-loop: it does
// not issue a request until the previous one has finished. Different clients
// run in parallel, as the specification asks.
//
// The Go original blocked a goroutine per client inside Submit. Here the hub
// drives the whole submission plan itself — the driver hands it a segment of
// rows and waits for one future — because the port runs the clients on a single
// event loop rather than on ten blocking threads.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <string>
#include <vector>

#include "common/loop.hpp"
#include "msg/msg.hpp"
#include "transport/transport.hpp"

namespace client {

using Millis = std::chrono::milliseconds;

// kDefaultStallWindowPeriods is how many client timer periods of hub-wide
// silence a request needs before it may be abandoned.
inline constexpr int kDefaultStallWindowPeriods = 4;

// kDefaultMaxAttempts is the hard cap on transmissions of a single request.
inline constexpr int kDefaultMaxAttempts = 20;

// Outcome is what a client reports back about one submitted request.
struct Outcome {
  msg::RequestPtr req;
  bool ok = false;
  std::string result;
  int balance = 0;
  int view = 0;
  int replies = 0;
  int attempts = 0;
  std::string read_path;  // "read-only", "consensus" or "read-only -> consensus"
  // From eligible request processing (including construction/signing) to a
  // verified reply quorum; retries and read-only fallback share this interval.
  std::chrono::nanoseconds latency{0};
  // gave_up explains an abandoned request or an unissued row.
  std::string gave_up;
  // A skipped row was never transmitted. req describes it without a signature
  // or a timestamp, so it cannot be mistaken for an issued protocol request.
  bool skipped = false;

  // str renders the outcome for the driver's per-set summary.
  std::string str() const;
};

// Row is one transaction the driver asks a client to issue. index is the row's
// position in the test file, which is what the submission stagger is based on.
struct Row {
  int index = 0;
  msg::ReqType type = msg::ReqType::kTransfer;
  std::string sender;
  std::string receiver;
  int amount = 0;
  // client names the client identity that issues the row. A CSV set leaves it
  // empty, because there the sender *is* the client; a benchmark operation sets
  // it, because there the sender is an account and any of the ten clients may
  // issue it.
  std::string client;
  const std::string& client_id() const { return client.empty() ? sender : client; }
};

class Hub {
 public:
  // timeout is the per-request client timer and min_attempts the number of
  // transmissions below which no request is ever abandoned. The stall window
  // and the attempt cap take their defaults here; set_timings overrides all
  // four.
  Hub(transport::TransportPtr tr, Millis timeout, int min_attempts);
  ~Hub();
  Hub(const Hub&) = delete;
  Hub& operator=(const Hub&) = delete;

  void start();
  void stop();

  // reset clears every client's state and adopts the set's flush epoch; it is
  // called as part of the per-set flush. Every request the clients sign from
  // now on carries that epoch, and a reply that carries another one belongs to
  // a set that is over and is dropped.
  void reset(int set_epoch, bool verbose);
  // set_timings adjusts the client timer and the three parameters of the retry
  // rule. A stall_window of zero means kDefaultStallWindowPeriods client timer
  // periods and a max_attempts of zero means kDefaultMaxAttempts.
  void set_timings(Millis timeout, int min_attempts, Millis stall_window, int max_attempts);

  // run_segment issues every row and returns once each of them has an outcome,
  // or once deadline has passed. Issued requests without a reply halt their
  // client until reset; that client's remaining rows are skipped. Outcomes come
  // back in row order. A driver spanning segments pins its reset generation.
  std::uint64_t generation() const { return epoch_.load(); }
  std::vector<Outcome> run_segment(std::vector<Row> rows, Millis stagger, Millis deadline,
                                 std::optional<std::uint64_t> generation = std::nullopt);

 private:
  struct Inflight {
    msg::RequestPtr req;
    bool read_only = false;
    bool fell_back = false;
    std::map<std::string, msg::ReplyPtr> replies;
    // attempts counts transmissions, not timer expiries: it is 1 as soon as the
    // request has been sent once. The read-only multicast is an attempt like
    // any other, so a request that falls back to consensus carries its attempts
    // with it rather than starting a fresh budget.
    int attempts = 0;
    common::Loop::Clock::time_point start{};
    common::Loop::TimerId timer = 0;
    bool timer_armed = false;
    int gen = 0;
    std::size_t row = 0;  // position in the running segment
  };

  struct ClientState {
    std::string id;
    std::int64_t ts = 0;
    int view = 1;
    std::optional<Inflight> cur;
    std::string halted;
  };

  struct Segment {
    std::vector<Row> rows;
    std::vector<Outcome> outcomes;
    std::map<std::string, std::deque<std::size_t>> queued;
    std::size_t remaining = 0;
    bool active = false;
    std::uint64_t id = 0;
    common::Loop::Clock::time_point deadline{};
    std::map<std::string, common::Loop::TimerId> starts;
    std::promise<std::vector<Outcome>> done;
  };

  void deliver(const msg::EnvelopePtr& env);
  void begin_row(const std::string& client_id);
  void dispatch(ClientState& c, Inflight& fl);
  void arm(ClientState& c, Inflight& fl);
  void on_timeout(const std::string& id, int gen, std::uint64_t epoch);
  void finish(ClientState& c, Outcome o);
  void skip_queued(const std::string& id, const std::string& why);
  void complete_segment();
  Outcome skipped_row(const Row& row, const std::string& why) const;
  // give_up decides whether a request whose timer has just expired should be
  // abandoned, and says why.
  std::pair<std::string, bool> give_up(const Inflight& fl) const;
  void abandon(const std::string& why);
  static std::string read_path(const Inflight& fl);

  transport::TransportPtr tr_;
  common::Loop loop_;
  std::map<std::string, ClientState> clients_;
  Millis timeout_;

  // The retry rule. A request is retransmitted on every timer expiry and is
  // abandoned only when the *system* has stopped answering, not merely when
  // this request has been slow:
  //
  //   * min_attempts_ is the floor. A request is never abandoned before it has
  //     been transmitted this many times.
  //   * stall_window_ is the evidence. The hub remembers when it last saw a
  //     valid reply — for any client, from any replica — and a request may only
  //     be abandoned once the whole hub has been silent for that long. A
  //     cluster that is answering somebody is a cluster that is working, and a
  //     request that is merely queued behind that work must keep waiting.
  //   * max_attempts_ is the backstop, so that a request cannot retransmit
  //     forever if the replicas answer other clients but never this one.
  //
  // The old rule was the floor alone: four expiries of a three second timer,
  // and a heavily loaded cluster that was still executing the backlog was
  // reported as "no reply".
  int min_attempts_;
  Millis stall_window_;
  int max_attempts_;
  // last_reply_ is when the hub last accepted a reply from any replica for any
  // client. reset() sets it, so a set that never gets an answer starts its
  // silence at the flush rather than at the epoch.
  common::Loop::Clock::time_point last_reply_{};
  // epoch_ discards the hub's own timers when a set ends; set_epoch_ is the
  // epoch the driver assigned to the set and travels in every signed body.
  std::atomic<std::uint64_t> epoch_{0};
  std::uint64_t next_segment_ = 0;
  int set_epoch_ = 0;
  bool verbose_ = false;
  Segment seg_;
};

}  // namespace client
