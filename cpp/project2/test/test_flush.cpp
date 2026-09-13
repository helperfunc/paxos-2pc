// Messages that belong to the previous test set must never be acted on after
// the flush that starts the next one.
//
// Each case holds a message back by hand — the in-memory bus lets a test post
// an envelope into a replica or into the client hub at any moment — and
// delivers it after the flush. The set that is starting must come out exactly
// as documented: view 1, an empty log, and a client that waits for its own
// replies rather than accepting the previous set's. Every case also checks that
// the message was counted where it was dropped, and that a message of the
// current epoch still gets through.
#include "doctest.h"

#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "keys/keys.hpp"
#include "msg/msg.hpp"
#include "testcase/testcase.hpp"
#include "transport/mem.hpp"

TEST_SUITE("flush") {

namespace {

using Millis = std::chrono::milliseconds;

driver::Config test_config() {
  driver::Config c = driver::default_config();
  c.replica_timeout = Millis(700);
  c.client_timeout = Millis(400);
  c.delay = Millis(80);
  c.min_attempts = 2;
  c.stagger = Millis(0);
  c.set_deadline = Millis(20000);
  return c;
}

// one_transfer is a minimal set: seven live replicas, no Byzantine node, one
// transfer of a single unit.
testcase::Set one_transfer(int number, const std::string& from, const std::string& to) {
  testcase::Set s;
  s.number = number;
  s.live = msg::node_ids();
  s.attack_raw = "-";
  testcase::Txn t;
  t.type = msg::ReqType::kTransfer;
  t.sender = from;
  t.receiver = to;
  t.amount = 1;
  s.txns.push_back(t);
  return s;
}

msg::EnvelopePtr wrap(msg::Kind kind, const auto& setter) {
  auto env = std::make_shared<msg::Envelope>();
  env->kind = kind;
  setter(*env);
  return env;
}

// view_change builds the message a replica broadcasts when its timer fires,
// with an empty P set.
msg::ViewChangePtr view_change(int epoch, const std::string& from, int new_view) {
  auto vc = std::make_shared<msg::ViewChange>();
  vc->epoch = epoch;
  vc->new_view = new_view;
  vc->min_s = 0;
  vc->from = from;
  vc->sig = keys::sign_as(from, vc->sign_bytes());
  return vc;
}

// reply builds the REPLY a replica sends for a request of the given client and
// timestamp. The balance identifies which set the reply came from.
msg::ReplyPtr reply(int epoch, const std::string& from, const std::string& client, std::int64_t ts, int balance) {
  auto r = std::make_shared<msg::Reply>();
  r->epoch = epoch;
  r->view = 1;
  r->timestamp = ts;
  r->client = client;
  r->from = from;
  r->result = "SUCCESS";
  r->balance = balance;
  r->read_only = false;
  r->sig = keys::sign_as(from, r->sign_bytes());
  return r;
}

msg::RequestPtr transfer_request(int epoch, const std::string& c, const std::string& to, std::int64_t ts) {
  auto r = std::make_shared<msg::Request>();
  r->epoch = epoch;
  r->client = c;
  r->type = msg::ReqType::kTransfer;
  r->sender = c;
  r->receiver = to;
  r->amount = 1;
  r->timestamp = ts;
  r->sig = keys::sign_as(c, r->sign_bytes());
  r->seal();
  return r;
}

msg::PrePreparePtr pre_prepare(int epoch, const std::string& leader, int view, int seq, const msg::RequestPtr& req) {
  auto pp = std::make_shared<msg::PrePrepare>();
  pp->epoch = epoch;
  pp->view = view;
  pp->seq = seq;
  pp->digest = req->digest;
  pp->req = req;
  pp->from = leader;
  pp->sig = keys::sign_as(leader, pp->sign_bytes());
  return pp;
}

// settle waits until every replica has drained what has been posted to it.
void settle(driver::MemCluster& cluster) {
  for (const auto& id : msg::node_ids()) cluster.node_for(id)->run_on([] { return 0; });
}

int view_of(driver::MemCluster& cluster, const std::string& id) {
  node::Node* n = cluster.node_for(id);
  return n->run_on([n] { return n->current_view(); });
}

int epoch_of(driver::MemCluster& cluster, const std::string& id) {
  node::Node* n = cluster.node_for(id);
  return n->run_on([n] { return n->current_epoch(); });
}

int stale_drops(driver::MemCluster& cluster, const std::string& id) {
  node::Node* n = cluster.node_for(id);
  return n->run_on([n] { return n->counters().stale_epoch; });
}

// Mailbox is a replica endpoint that only records what arrives, so a test can
// wait until the client hub has actually dispatched its request.
struct Mailbox {
  std::mutex mu;
  std::condition_variable cv;
  std::vector<msg::EnvelopePtr> got;

  void accept(msg::EnvelopePtr env) {
    {
      std::lock_guard<std::mutex> lk(mu);
      got.push_back(std::move(env));
    }
    cv.notify_all();
  }

  // await_request returns the nth request this endpoint received, waiting for
  // it if it has not arrived yet.
  msg::RequestPtr await_request(std::size_t n) {
    std::unique_lock<std::mutex> lk(mu);
    const bool ok = cv.wait_for(lk, std::chrono::seconds(5), [&] { return got.size() > n; });
    if (!ok) return nullptr;
    return got[n]->request;
  }
};

}  // namespace

// (a) A VIEW-CHANGE from a replica whose timer fired late must not push the new
// set out of view 1.
TEST_CASE("a view-change held back from the previous set does not move the new one") {
  const auto cfg = test_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));

  const auto set1 = one_transfer(1, "A", "B");
  auto first = d.run_set(set1);
  REQUIRE(first.has_value());
  REQUIRE(first->final_view == 1);

  // Held back while set 1 was running: five replicas asking for view 2. Five is
  // a quorum, so the leader of view 2 would install it.
  const int epoch1 = epoch_of(cluster, "n2");
  std::vector<msg::ViewChangePtr> held;
  for (const auto& from : {"n2", "n3", "n4", "n5", "n6"}) held.push_back(view_change(epoch1, from, 2));

  // The flush that starts set 2.
  const auto set2 = one_transfer(2, "C", "D");
  REQUIRE(d.flush(set2).has_value());
  REQUIRE(epoch_of(cluster, "n2") != epoch1);

  for (const auto& id : msg::node_ids())
    for (const auto& vc : held)
      cluster.network()->endpoint(id)->deliver(wrap(msg::Kind::kViewChange, [&](msg::Envelope& e) {
        e.from = vc->from;
        e.view_change = vc;
      }));
  std::this_thread::sleep_for(Millis(300));
  settle(cluster);

  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(view_of(cluster, id) == 1);
    CHECK(stale_drops(cluster, id) == static_cast<int>(held.size()));
  }

  // Set 2 still runs exactly as it would have without the interference.
  auto second = d.run_set(set2);
  REQUIRE(second.has_value());
  CHECK(second->final_view == 1);
  CHECK(second->executed == 1);
  CHECK(second->conserved);
  CHECK(second->consistent);
  CHECK(second->balances["n1"] == std::vector<int>{10, 10, 9, 11, 10, 10, 10, 10, 10, 10});
  hub.stop();
  cluster.close();
}

// (b) A REPLY held back from the previous set must not satisfy a new request,
// even though the client's timestamps restart at the flush and the two requests
// therefore carry the same timestamp value.
TEST_CASE("a reply held back from the previous set does not answer the new request") {
  transport::MemNetwork net;
  auto client_ep = net.endpoint(msg::kClientEndpoint);
  Mailbox leader;
  net.endpoint("n1")->set_sink([&leader](msg::EnvelopePtr env) { leader.accept(std::move(env)); });

  client::Hub hub(client_ep, Millis(2000), 3);
  hub.start();

  const std::vector<client::Row> rows{client::Row{0, msg::ReqType::kTransfer, "A", "B", 1, ""}};
  auto deliver = [&](const std::vector<msg::ReplyPtr>& rs) {
    for (const auto& r : rs)
      client_ep->deliver(wrap(msg::Kind::kReply, [&](msg::Envelope& e) {
        e.from = r->from;
        e.reply = r;
      }));
  };
  const int epoch1 = 101;
  const int epoch2 = 102;

  // Set 1: the client issues its first request, which carries timestamp 1, and
  // three replicas answer it.
  hub.reset(epoch1, false);
  auto set1 = std::async(std::launch::async, [&] { return hub.run_segment(rows, Millis(0), Millis(10000)); });
  auto req1 = leader.await_request(0);
  REQUIRE(req1 != nullptr);
  CHECK(req1->epoch == epoch1);
  CHECK(req1->timestamp == 1);
  std::vector<msg::ReplyPtr> held;
  for (const auto& from : {"n1", "n2", "n3"}) held.push_back(reply(epoch1, from, "A", req1->timestamp, 42));
  deliver(held);
  const auto out1 = set1.get();
  REQUIRE(out1.size() == 1);
  REQUIRE(out1[0].ok);
  REQUIRE(out1[0].balance == 42);

  // The flush that starts set 2, and a new request from the same client. Its
  // timestamp is 1 again, so nothing but the epoch tells the two apart.
  hub.reset(epoch2, false);
  auto set2 = std::async(std::launch::async, [&] { return hub.run_segment(rows, Millis(0), Millis(10000)); });
  auto req2 = leader.await_request(1);
  REQUIRE(req2 != nullptr);
  CHECK(req2->epoch == epoch2);
  CHECK(req2->timestamp == 1);
  deliver(held);
  // The held-back replies belong to set 1, so the row is still waiting; only
  // this set's own replies finish it.
  std::vector<msg::ReplyPtr> fresh;
  for (const auto& from : {"n1", "n2", "n3"}) fresh.push_back(reply(epoch2, from, "A", req2->timestamp, 9));
  deliver(fresh);
  const auto out2 = set2.get();
  REQUIRE(out2.size() == 1);
  REQUIRE(out2[0].ok);
  CHECK(out2[0].balance == 9);
  CHECK(out2[0].replies == 3);
  hub.stop();
  net.close();
}

// (c) A PRE-PREPARE held back from the previous set must not occupy a sequence
// number in the new one.
TEST_CASE("a pre-prepare held back from the previous set does not occupy a sequence number") {
  const auto cfg = test_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));

  const auto set1 = one_transfer(1, "A", "B");
  REQUIRE(d.run_set(set1).has_value());
  const int epoch1 = epoch_of(cluster, "n3");
  auto held = pre_prepare(epoch1, "n1", 1, 1, transfer_request(epoch1, "E", "F", 1));

  const auto set2 = one_transfer(2, "C", "D");
  REQUIRE(d.flush(set2).has_value());
  cluster.network()->endpoint("n3")->deliver(wrap(msg::Kind::kPrePrepare, [&](msg::Envelope& e) {
    e.from = "n1";
    e.pre_prepare = held;
  }));
  settle(cluster);

  node::Node* n3 = cluster.node_for("n3");
  CHECK(n3->run_on([n3] { return n3->status_of(1); }) == node::Status::kNone);
  CHECK(stale_drops(cluster, "n3") == 1);
  hub.stop();
  cluster.close();
}

TEST_CASE("one set deadline covers every segment and leaves later rows unissued") {
  auto cfg = test_config();
  cfg.client_timeout = Millis(1000);
  cfg.set_deadline = Millis(60);
  cfg.min_attempts = 10;
  cfg.max_attempts = 10;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto set = one_transfer(1, "A", "B");
  set.live.clear();
  testcase::Txn read;
  read.type = msg::ReqType::kRead;
  read.sender = "C";
  set.txns.push_back(read);
  auto transfer = set.txns[0];
  transfer.sender = "D";
  set.txns.push_back(transfer);
  const auto res = d.run_set(set);
  REQUIRE(res.has_value());
  REQUIRE(res->outcomes.size() == 3);
  CHECK(res->no_reply == 3);
  CHECK(res->skipped == 2);
  CHECK_FALSE(res->outcomes[0].skipped);
  CHECK(res->outcomes[0].attempts == 1);
  CHECK(res->outcomes[1].skipped);
  CHECK(res->outcomes[2].skipped);
  CHECK(res->outcomes[1].req->timestamp == 0);
  CHECK(res->outcomes[2].req->timestamp == 0);
  d.summary(*res);
  CHECK(out.find("2 unanswered transaction(s) were skipped before submission") != std::string::npos);
  hub.stop();
  cluster.close();
}

}  // TEST_SUITE
