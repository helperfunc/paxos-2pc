#include "doctest.h"

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "bench/bench.hpp"
#include "client/client.hpp"
#include "common/loop.hpp"
#include "common/timing.hpp"
#include "driver/driver.hpp"
#include "keys/keys.hpp"

TEST_SUITE("unit") {

namespace {

using Nanos = std::chrono::nanoseconds;
using Millis = std::chrono::milliseconds;
using Clock = common::Loop::Clock;

static_assert(std::is_same_v<decltype(client::Outcome{}.latency), Nanos>);
static_assert(std::is_same_v<decltype(driver::SetResult{}.elapsed), Nanos>);
static_assert(std::is_same_v<decltype(bench::Result{}.elapsed), Nanos>);

// A delayed send simulates the hub losing CPU while processing the first
// request. Every request still receives a real signed quorum through its sink.
class SlowFirstSend final : public transport::Transport {
 public:
  const std::string& id() const override { return id_; }
  void set_sink(transport::Sink sink) override { sink_ = std::move(sink); }
  void close() override {}
  void send(const std::string&, msg::EnvelopePtr env) override {
    if (!env || !env->request) return;
    const auto req = env->request;
    if (first_) {
      first_ = false;
      const auto start = Clock::now();
      std::this_thread::sleep_for(Millis(500));
      blocked_for = Clock::now() - start;
    }
    for (const auto& from : {"n1", "n2", "n3"}) {
      auto reply = std::make_shared<msg::Reply>();
      reply->epoch = req->epoch;
      reply->view = 1;
      reply->timestamp = req->timestamp;
      reply->client = req->client;
      reply->from = from;
      reply->result = "SUCCESS";
      reply->balance = 9;
      reply->sig = keys::sign_as(from, reply->sign_bytes());
      auto answer = std::make_shared<msg::Envelope>();
      answer->kind = msg::Kind::kReply;
      answer->from = from;
      answer->reply = std::move(reply);
      sink_(std::move(answer));
    }
  }

  Clock::duration blocked_for{};

 private:
  std::string id_{msg::kClientEndpoint};
  transport::Sink sink_;
  bool first_ = true;
};

}  // namespace

TEST_CASE("completion rates retain sub-millisecond elapsed precision") {
  CHECK(common::completion_rate(3, Nanos(375000)) == doctest::Approx(8000.0));
  CHECK(common::completion_rate(3, Nanos(1234567)) == doctest::Approx(3.0 / 0.001234567));
  CHECK(common::completion_rate(0, Nanos(375000)) == 0.0);
  CHECK(common::completion_rate(3, Nanos(0)) == 0.0);
}

TEST_CASE("benchmark statistics use raw request durations and the existing percentile convention") {
  class Samples final : public bench::Submitter {
   public:
    std::vector<client::Outcome> submit(const std::vector<bench::Op>&,
                                      const std::vector<std::string>&) override {
      std::vector<client::Outcome> out(4);
      const std::vector<Nanos> samples{Nanos(900999), Nanos(100499), Nanos(400999), Nanos(200999)};
      for (std::size_t i = 0; i < out.size(); ++i) {
        out[i].ok = true;
        out[i].result = i == 0 ? "FAILED (insufficient checking)" : "SUCCESS";
        out[i].latency = samples[i];
      }
      return out;
    }
  } sub;
  bench::Config cfg;
  cfg.ops = 4;
  cfg.mix = {};
  cfg.mix.deposit_checking = 100;
  const auto res = bench::run(cfg, sub);
  CHECK(res.succeeded == 3);
  CHECK(res.failed == 1);
  CHECK(res.mean == Nanos(400874));
  CHECK(res.median == Nanos(400999));  // upper median for an even sample
  CHECK(res.p99 == Nanos(900999));
  REQUIRE(res.by_type.size() == 1);
  CHECK(res.by_type[0].mean == res.mean);
  CHECK(res.by_type[0].p99 == res.p99);
  CHECK(res.elapsed >= Nanos(0));
  const double seconds = std::chrono::duration<double>(res.elapsed).count();
  CHECK(res.throughput == doctest::Approx(seconds > 0 ? 4.0 / seconds : 0.0));
}

TEST_CASE("set reports round only their display and use full elapsed time for throughput") {
  driver::SetResult res;
  res.set.txns.resize(2);
  res.outcomes.resize(2);
  res.executed = 2;
  res.elapsed = Nanos(375000);
  for (auto& outcome : res.outcomes) {
    outcome.req = std::make_shared<msg::Request>();
    outcome.ok = true;
    outcome.latency = Nanos(123456);
  }
  std::string out;
  driver::Driver d(driver::default_config(), nullptr, nullptr, driver::string_sink(&out));
  d.summary(res);
  CHECK(out.find("elapsed: 0.4ms") != std::string::npos);
  CHECK(out.find("throughput: 5333.3 replies/s over 0.4ms, average latency 0.1 ms") != std::string::npos);
  CHECK(res.outcomes[0].str().ends_with("(0.1ms)"));
}

TEST_CASE("absolute loop timers keep their origin and cancellation semantics") {
  common::Loop loop;
  std::vector<int> order;
  std::promise<void> done;
  const auto origin = Clock::now() - std::chrono::seconds(10);
  loop.at(origin + Millis(2), [&] { order.push_back(2); done.set_value(); });
  const auto cancelled = loop.at(origin, [&] { order.push_back(0); });
  loop.cancel(cancelled);
  loop.at(origin + Millis(1), [&] { order.push_back(1); });
  // A huge relative delay must saturate rather than overflow into the past.
  loop.after(Millis::max(), [&] { order.push_back(99); });
  auto finished = done.get_future();
  loop.start();
  const auto status = finished.wait_for(std::chrono::seconds(2));
  loop.stop();
  REQUIRE(status == std::future_status::ready);
  CHECK(order == std::vector<int>{1, 2});
}

TEST_CASE("client stagger shares an origin even when the first send delays the loop") {
  auto tr = std::make_shared<SlowFirstSend>();
  client::Hub hub(tr, Millis(5000), 4);
  hub.start();
  hub.reset(1, false);
  // B is due at origin+700ms, before the 900ms deadline. Scheduling it
  // relative to A's completed 500ms send instead would miss that deadline.
  const auto out = hub.run_segment({{0, msg::ReqType::kTransfer, "A", "C", 1, ""},
                                     {1, msg::ReqType::kTransfer, "B", "C", 1, ""}},
                                    Millis(700), Millis(900));
  hub.stop();
  REQUIRE(out.size() == 2);
  CHECK(out[0].ok);
  CHECK(out[1].ok);
  CHECK_FALSE(out[1].skipped);
  CHECK(out[0].attempts == 1);
  CHECK(out[1].attempts == 1);
  CHECK(out[0].latency >= tr->blocked_for);
}

}  // TEST_SUITE
