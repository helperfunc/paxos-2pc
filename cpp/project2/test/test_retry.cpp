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
#include <algorithm>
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
  msg::RequestPtr wait_for_request(const std::string& client_id = "", int epoch = kEpoch) {
    std::unique_lock<std::mutex> lk(mu_);
    msg::RequestPtr found;
    const bool got = cv_.wait_for(lk, std::chrono::seconds(2), [&] {
      for (const auto& req : reqs_) {
        if ((client_id.empty() || req->client == client_id) && req->epoch == epoch) {
          found = req;
          return true;
        }
      }
      return false;
    });
    REQUIRE_MESSAGE(got, "the hub never sent the request");
    return found;
  }

  std::vector<msg::RequestPtr> requests() const {
    std::lock_guard<std::mutex> lk(mu_);
    return reqs_;
  }

  // seen counts how often a particular request arrived.
  int seen(const msg::RequestPtr& req) const {
    std::lock_guard<std::mutex> lk(mu_);
    int n = 0;
    for (const auto& r : reqs_)
      if (r->digest == req->digest) ++n;
    return n;
  }

  void wait_for_attempts(const msg::RequestPtr& req, int count) {
    std::unique_lock<std::mutex> lk(mu_);
    const bool got = cv_.wait_for(lk, std::chrono::seconds(2), [&] {
      return std::count_if(reqs_.begin(), reqs_.end(), [&](const auto& r) { return r->digest == req->digest; }) >= count;
    });
    REQUIRE_MESSAGE(got, "the hub never transmitted the required attempt");
  }

  // reply delivers one REPLY to the client hub.
  void reply(const std::string& from, const std::string& client, std::int64_t ts, const std::string& result,
             int balance, bool read_only, int epoch = kEpoch) {
    auto r = std::make_shared<msg::Reply>();
    r->epoch = epoch;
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
  Heartbeat(ReplicaSide* rs, Millis every, std::string from = "n1") : stop_(false) {
    thread_ = std::thread([this, rs, every, from = std::move(from)] {
      while (!stop_.load()) {
        std::this_thread::sleep_for(every);
        if (stop_.load()) return;
        rs->reply(from, "B", 1, "SUCCESS", 10, false);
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

  const auto submitted = Clock::now();
  auto slow = f.submit(msg::ReqType::kTransfer);
  const auto first = f.rs.wait_for_request();
  const auto first_seen = Clock::now();
  Heartbeat beat(&f.rs, timeout / 2);

  // Seven timer periods: well past the four-attempt floor, and past the point
  // where the old fixed budget would have given up.
  std::this_thread::sleep_for(7 * timeout);
  REQUIRE_MESSAGE(!ready(slow), "the request was abandoned while the cluster was answering other clients");

  const int seen = f.rs.seen(first);
  CHECK_MESSAGE(seen >= 4, "the slow request reached this endpoint ", seen,
                " time(s) in seven timer periods; it is retransmitted on every expiry");

  // The cluster finally gets to it. The answer must be accepted.
  const auto before_quorum = Clock::now();
  for (const auto& n : {"n1", "n2", "n3"}) f.rs.reply(n, "A", first->timestamp, "SUCCESS", 9, false);
  REQUIRE(slow.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  const auto o = slow.get();
  CHECK(o.ok);
  CHECK(o.balance == 9);
  // Causal bounds need no timing tolerance: retries must keep the first
  // request's origin and latency cannot include work after completion.
  CHECK(o.latency >= before_quorum - first_seen);
  CHECK(o.latency <= Clock::now() - submitted);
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

TEST_CASE("a successful read-only fallback preserves its original latency interval") {
  Fixture f(Millis(50), 4, Millis(2000), 20);
  const auto submitted = Clock::now();
  auto done = f.submit(msg::ReqType::kRead);
  const auto req = f.rs.wait_for_request();
  const auto first_seen = Clock::now();
  // The second transmission to n1 is the fallback's consensus request.
  f.rs.wait_for_attempts(req, 2);
  const auto before_quorum = Clock::now();
  for (const auto& from : {"n1", "n2", "n3"})
    f.rs.reply(from, "A", req->timestamp, "SUCCESS", 10, false);
  REQUIRE(done.wait_for(Millis(1500)) == std::future_status::ready);
  const auto out = done.get();
  CHECK(out.ok);
  CHECK(out.read_path == "read-only -> consensus");
  CHECK(out.attempts >= 2);
  CHECK(out.latency >= before_quorum - first_seen);
  CHECK(out.latency <= Clock::now() - submitted);
}

TEST_CASE("client signatures cannot contribute to either reply quorum") {
  auto type = msg::ReqType::kTransfer;
  SUBCASE("consensus") { type = msg::ReqType::kTransfer; }
  SUBCASE("read-only") { type = msg::ReqType::kRead; }
  const bool read_only = type == msg::ReqType::kRead;
  Fixture f(Millis(1000), 2, Millis(2000), 3);
  auto done = f.submit(type);
  const auto req = f.rs.wait_for_request();
  for (const auto& from : {"A", "B", "C", "D", "E"})
    f.rs.reply(from, "A", req->timestamp, "SUCCESS", 9, read_only);
  CHECK(done.wait_for(Millis(60)) == std::future_status::timeout);
  const int need = read_only ? msg::kQuorum : msg::kWeakQuorum;
  for (int i = 0; i < need; ++i)
    f.rs.reply(msg::node_ids()[static_cast<std::size_t>(i)], "A", req->timestamp, "SUCCESS", 9, read_only);
  REQUIRE(done.wait_for(Millis(1500)) == std::future_status::ready);
  const auto out = done.get();
  CHECK(out.ok);
  CHECK(out.replies == need);
  CHECK(out.attempts == 1);
}

TEST_CASE("client-signed heartbeats do not postpone the stall window") {
  const Millis timeout(40);
  Fixture f(timeout, 2, 3 * timeout, 15);
  auto done = f.submit(msg::ReqType::kTransfer);
  f.rs.wait_for_request();
  Heartbeat forged(&f.rs, timeout / 4, "B");
  REQUIRE(done.wait_for(Millis(2000)) == std::future_status::ready);
  const auto out = done.get();
  CHECK_FALSE(out.ok);
  CHECK(out.attempts < 15);
  CHECK(out.gave_up.find("no replica has answered") != std::string::npos);
}

TEST_CASE("no reply halts only that client until reset including later segments") {
  Fixture f(Millis(120), 1, Millis(1000), 1);
  std::vector<client::Row> rows{
      {0, msg::ReqType::kTransfer, "A", "B", 1, ""},
      {1, msg::ReqType::kTransfer, "A", "C", 2, ""},
      {2, msg::ReqType::kTransfer, "B", "C", 3, ""}};
  auto done = std::async(std::launch::async, [&] { return f.hub.run_segment(rows, Millis(0), Millis(3000)); });
  f.rs.wait_for_request("A");
  const auto b = f.rs.wait_for_request("B");
  for (const auto& from : {"n1", "n2", "n3"}) f.rs.reply(from, "B", b->timestamp, "SUCCESS", 7, false);
  REQUIRE(done.wait_for(Millis(2000)) == std::future_status::ready);
  const auto out = done.get();
  REQUIRE(out.size() == rows.size());
  CHECK_FALSE(out[0].ok);
  CHECK_FALSE(out[0].skipped);
  CHECK(out[0].attempts == 1);
  CHECK(out[1].skipped);
  CHECK(out[1].attempts == 0);
  CHECK(out[1].req->timestamp == 0);
  CHECK(out[1].req->sig.empty());
  CHECK(out[1].str().find("SKIPPED") != std::string::npos);
  CHECK(out[2].ok);
  CHECK(f.rs.requests().size() == 2);

  const auto later = f.hub.run_segment({{0, msg::ReqType::kRead, "A", "", 0, ""}}, Millis(0), Millis(2000));
  REQUIRE(later.size() == 1);
  CHECK(later[0].skipped);
  CHECK(f.rs.requests().size() == 2);

  f.hub.reset(kEpoch + 1, false);
  auto fresh = f.submit(msg::ReqType::kTransfer);
  const auto req = f.rs.wait_for_request("A", kEpoch + 1);
  CHECK(req->timestamp == 1);
  for (const auto& from : {"n1", "n2", "n3"})
    f.rs.reply(from, "A", req->timestamp, "SUCCESS", 9, false, kEpoch + 1);
  REQUIRE(fresh.wait_for(Millis(1500)) == std::future_status::ready);
  CHECK(fresh.get().ok);
}

TEST_CASE("a segment deadline drains requests and cannot start a later segment early") {
  Fixture f(Millis(1000), 100, Millis(10000), 100);
  const std::vector<client::Row> rows{
      {0, msg::ReqType::kTransfer, "A", "B", 1, ""},
      {1, msg::ReqType::kTransfer, "B", "C", 2, ""},
      {2, msg::ReqType::kTransfer, "A", "D", 3, ""}};
  const auto out = f.hub.run_segment(rows, Millis(180), Millis(40));
  REQUIRE(out.size() == 3);
  CHECK_FALSE(out[0].skipped);
  CHECK(out[0].attempts == 1);
  CHECK(out[1].skipped);
  CHECK(out[2].skipped);
  CHECK(f.rs.requests().size() == 1);

  // B was never issued, so it can participate in a later segment of this set.
  // The old segment's 180ms callback must not consume B's new 500ms row.
  auto later = std::async(std::launch::async, [&] {
    return f.hub.run_segment({{1, msg::ReqType::kTransfer, "B", "D", 4, ""}}, Millis(500), Millis(1500));
  });
  std::this_thread::sleep_for(Millis(250));
  CHECK(f.rs.requests().size() == 1);
  const auto req = f.rs.wait_for_request("B");
  CHECK(req->amount == 4);
  for (const auto& from : {"n1", "n2", "n3"}) f.rs.reply(from, "B", req->timestamp, "SUCCESS", 6, false);
  REQUIRE(later.wait_for(Millis(1000)) == std::future_status::ready);
  CHECK(later.get()[0].ok);
  CHECK(f.rs.requests().size() == 2);

  const auto expired = f.hub.run_segment({{0, msg::ReqType::kTransfer, "C", "D", 1, ""}}, Millis(0), Millis(0));
  CHECK(expired[0].skipped);
  CHECK(f.rs.requests().size() == 2);
}

TEST_CASE("a submission pinned before reset cannot enter the new set") {
  Fixture f(Millis(1000), 10, Millis(10000), 10);
  const auto old_generation = f.hub.generation();
  f.hub.reset(kEpoch + 1, false);
  const auto stale = f.hub.run_segment({{0, msg::ReqType::kTransfer, "A", "B", 1, ""}}, Millis(0), Millis(1000),
                                       old_generation);
  REQUIRE(stale.size() == 1);
  CHECK(stale[0].skipped);
  CHECK(stale[0].req->timestamp == 0);
  CHECK(f.rs.requests().empty());
  auto fresh = f.submit(msg::ReqType::kTransfer);
  const auto req = f.rs.wait_for_request("A", kEpoch + 1);
  for (const auto& from : {"n1", "n2", "n3"})
    f.rs.reply(from, "A", req->timestamp, "SUCCESS", 9, false, kEpoch + 1);
  REQUIRE(fresh.wait_for(Millis(1500)) == std::future_status::ready);
  CHECK(fresh.get().ok);
}

TEST_CASE("stopping the hub completes the active segment and cancels its queue") {
  Fixture f(Millis(1000), 100, Millis(10000), 100);
  auto done = std::async(std::launch::async, [&] {
    return f.hub.run_segment({{0, msg::ReqType::kTransfer, "A", "B", 1, ""},
                              {1, msg::ReqType::kTransfer, "A", "C", 1, ""}}, Millis(0), Millis(5000));
  });
  f.rs.wait_for_request();
  f.hub.stop();
  REQUIRE(done.wait_for(Millis(500)) == std::future_status::ready);
  const auto out = done.get();
  CHECK_FALSE(out[0].ok);
  CHECK_FALSE(out[0].skipped);
  CHECK(out[1].skipped);
  CHECK(f.rs.requests().size() == 1);
}

}  // TEST_SUITE
