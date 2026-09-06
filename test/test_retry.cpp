// The progress-aware client retry rule.
//
// The old rule was a fixed budget — four expiries of the client timer — so a
// cluster that was executing the backlog perfectly well, only slowly, had its
// requests reported as "no reply". The rule now abandons a request only when it
// has had its floor of attempts *and* the whole hub has stopped hearing from
// the replicas, or when it hits the hard cap on transmissions.
//
// These four cases are the four ways a request can end: retried past the floor
// while other clients are answered and then satisfied; abandoned at the stall
// window when nothing replies; held past the floor while the hub is still
// hearing from somebody; and ended by the cap when the cluster answers everyone
// but this client. The fifth pins down what the attempt counter now means for a
// read-only request that falls back to consensus.
#include "doctest.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/client.hpp"
#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "transport/mem.hpp"

TEST_SUITE("retry") {

namespace {

using Millis = std::chrono::milliseconds;
using Clock = std::chrono::steady_clock;

constexpr int kEpoch = 1;

// ReplicaSide stands in for the seven replicas. Only n1 exists, which is
// enough: the client's first attempt goes to the leader of view 1 and every
// retransmission is a broadcast that this endpoint is part of.
class ReplicaSide {
 public:
  explicit ReplicaSide(transport::MemNetwork* net) : tr_(net->endpoint("n1")) {
    tr_->set_sink([this](msg::EnvelopePtr env) {
      if (!env || !env->request) return;
      {
        std::lock_guard<std::mutex> lk(mu_);
        reqs_.push_back(env->request);
      }
      cv_.notify_all();
    });
  }

  // wait_for_request returns the first request this endpoint receives.
  msg::RequestPtr wait_for_request() {
    std::unique_lock<std::mutex> lk(mu_);
    const bool got = cv_.wait_for(lk, std::chrono::seconds(2), [this] { return !reqs_.empty(); });
    REQUIRE_MESSAGE(got, "the hub never sent the request");
    return reqs_.front();
  }

  // seen counts how often a particular request arrived.
  int seen(const msg::RequestPtr& req) const {
    std::lock_guard<std::mutex> lk(mu_);
    int n = 0;
    for (const auto& r : reqs_)
      if (r->digest == req->digest) ++n;
    return n;
  }

  // reply delivers one REPLY to the client hub.
  void reply(const std::string& from, const std::string& client, std::int64_t ts, const std::string& result,
             int balance, bool read_only) {
    auto r = std::make_shared<msg::Reply>();
    r->epoch = kEpoch;
    r->view = 1;
    r->timestamp = ts;
    r->client = client;
    r->from = from;
    r->result = result;
    r->balance = balance;
    r->read_only = read_only;
    r->sig = keys::sign_as(from, r->sign_bytes());
    auto env = std::make_shared<msg::Envelope>();
    env->kind = msg::Kind::kReply;
    env->from = from;
    env->reply = r;
    tr_->send(msg::kClientEndpoint, std::move(env));
  }

 private:
  std::shared_ptr<transport::MemTransport> tr_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::vector<msg::RequestPtr> reqs_;
};

// Heartbeat answers a client that has nothing in flight, over and over. A reply
// like that is dropped after the epoch check, which is precisely where the
// heartbeat is recorded: liveness evidence does not require a match.
class Heartbeat {
 public:
  Heartbeat(ReplicaSide* rs, Millis every) : stop_(false) {
    thread_ = std::thread([this, rs, every] {
      while (!stop_.load()) {
        std::this_thread::sleep_for(every);
        if (stop_.load()) return;
        rs->reply("n1", "B", 1, "SUCCESS", 10, false);
      }
    });
  }
  ~Heartbeat() {
    stop_.store(true);
    thread_.join();
  }
  Heartbeat(const Heartbeat&) = delete;
  Heartbeat& operator=(const Heartbeat&) = delete;

 private:
  std::atomic<bool> stop_;
  std::thread thread_;
};

// Fixture owns the network, the hub and the fake replica side, and submits one
// row on a thread of its own so the test can watch how long the hub waits.
struct Fixture {
  transport::MemNetwork net;
  client::Hub hub;
  ReplicaSide rs;

  Fixture(Millis timeout, int min_attempts, Millis stall_window, int max_attempts)
      : hub(net.endpoint(msg::kClientEndpoint), timeout, min_attempts), rs(&net) {
    hub.start();
    hub.set_timings(timeout, min_attempts, stall_window, max_attempts);
    hub.reset(kEpoch, false);
  }
  ~Fixture() {
    hub.stop();
    net.close();
  }
  Fixture(const Fixture&) = delete;
  Fixture& operator=(const Fixture&) = delete;

  // submit issues one row and returns a future for its outcome.
  std::future<client::Outcome> submit(msg::ReqType type) {
    return std::async(std::launch::async, [this, type] {
      client::Row row;
      row.index = 0;
      row.type = type;
      row.sender = "A";
      row.receiver = type == msg::ReqType::kRead ? "" : "B";
      row.amount = type == msg::ReqType::kRead ? 0 : 1;
      auto out = hub.run_segment({row}, Millis(0), Millis(30000));
      REQUIRE(out.size() == 1);
      return out[0];
    });
  }
};

bool ready(const std::future<client::Outcome>& f) {
  return f.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
}

}  // namespace

// The point of the whole item. Client A's request goes unanswered for far
// longer than the old four-attempt budget, but the replicas keep answering
// client B throughout, so the hub is never silent and A's request must keep
// being retransmitted — and when the answer finally arrives it must be
// accepted, not reported as a give-up that happened several attempts ago.
TEST_CASE("a slow request is retried while the cluster answers other clients") {
  const Millis timeout(60);
  // The floor is four attempts and the window four periods: the shipped
  // defaults, scaled down so the case runs in under a second.
  Fixture f(timeout, 4, 4 * timeout, 20);

  auto slow = f.submit(msg::ReqType::kTransfer);
  const auto first = f.rs.wait_for_request();
  Heartbeat beat(&f.rs, timeout / 2);

  // Seven timer periods: well past the four-attempt floor, and past the point
  // where the old fixed budget would have given up.
  std::this_thread::sleep_for(7 * timeout);
  REQUIRE_MESSAGE(!ready(slow), "the request was abandoned while the cluster was answering other clients");

  const int seen = f.rs.seen(first);
  CHECK_MESSAGE(seen >= 4, "the slow request reached this endpoint ", seen,
                " time(s) in seven timer periods; it is retransmitted on every expiry");

  // The cluster finally gets to it. The answer must be accepted.
  for (const auto& n : {"n1", "n2", "n3"}) f.rs.reply(n, "A", first->timestamp, "SUCCESS", 9, false);
  REQUIRE(slow.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  const auto o = slow.get();
  CHECK(o.ok);
  CHECK(o.balance == 9);
  CHECK_MESSAGE(o.attempts > 4, "attempts = ", o.attempts,
                "; the request was supposed to be retried past the four-attempt floor");
}

// The other half: when nothing answers at all, the request is abandoned once it
// has had its floor of attempts and the hub has been silent for the stall
// window — and not before either of those, so the set still terminates and
// still gives the cluster its chance.
TEST_CASE("silence abandons a request at the stall window") {
  const Millis timeout(60);
  Fixture f(timeout, 4, 4 * timeout, 20);

  const auto start = Clock::now();
  auto done = f.submit(msg::ReqType::kTransfer);
  f.rs.wait_for_request();

  REQUIRE(done.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  const auto o = done.get();
  const auto elapsed = std::chrono::duration_cast<Millis>(Clock::now() - start);
  CHECK_FALSE(o.ok);
  CHECK(o.attempts >= 4);
  CHECK_MESSAGE(!o.gave_up.empty(), "the outcome does not say which half of the rule ended the request");
  // Both conditions have to hold, and here they come due together at four
  // periods: four attempts is three timeouts of waiting and the window is four
  // timeouts from the flush.
  CHECK_MESSAGE(elapsed >= 4 * timeout, "abandoned after ", elapsed.count(), "ms, before the stall window had passed");
  CHECK_MESSAGE(elapsed <= 10 * timeout, "abandoned after ", elapsed.count(), "ms, far past the stall window");
}

// The two conditions pulled apart: a request that has had its four attempts is
// still not abandoned while the hub has recently heard from somebody.
TEST_CASE("the stall window holds a request past the attempt floor") {
  const Millis timeout(40);
  // A long window against a short timer: the floor is reached in three periods,
  // the window not for twenty.
  Fixture f(timeout, 4, 20 * timeout, 100);

  auto done = f.submit(msg::ReqType::kTransfer);
  f.rs.wait_for_request();

  std::this_thread::sleep_for(8 * timeout);
  CHECK_MESSAGE(!ready(done),
                "abandoned although the hub had only been silent for a fraction of the stall window");
}

// The backstop. The replicas answer other clients forever, so the stall window
// never opens, but this one request is never answered; the cap has to end it.
TEST_CASE("the attempt cap ends a request the cluster ignores") {
  const Millis timeout(30);
  Fixture f(timeout, 4, 4 * timeout, 6);

  auto done = f.submit(msg::ReqType::kTransfer);
  f.rs.wait_for_request();
  Heartbeat beat(&f.rs, timeout / 3);

  REQUIRE(done.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  const auto o = done.get();
  CHECK_FALSE(o.ok);
  CHECK_MESSAGE(o.attempts == 6, "attempts = ", o.attempts, ", want the cap of 6");
}

// The one place the attempt counter changed meaning. The read-only multicast is
// a transmission like any other; falling back to consensus continues the same
// request rather than starting a new one with a fresh budget, which is what
// used to make a set with a trailing read take twice as long to give up as one
// without.
TEST_CASE("the read-only fallback keeps the attempts it has already made") {
  const Millis timeout(50);
  Fixture f(timeout, 4, 2 * timeout, 20);

  auto done = f.submit(msg::ReqType::kRead);
  f.rs.wait_for_request();

  REQUIRE(done.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
  const auto o = done.get();
  CHECK_FALSE(o.ok);
  CHECK(o.read_path == "read-only -> consensus");
  CHECK_MESSAGE(o.attempts == 4, "attempts = ", o.attempts,
                ": the read-only multicast is the first of them, so the fallback does not buy a second budget");
}

}  // TEST_SUITE
