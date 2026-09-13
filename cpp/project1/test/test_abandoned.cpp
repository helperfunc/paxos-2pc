// Abandoned requests always end in a reported state.
//
// A client gives up on a request after its transmissions run out, but the
// request itself does not go away: a replica may still be holding it, and it
// may still commit later. These tests cover both ends of that story - the
// request that completes for real once a quorum returns, and the request a
// newer one from the same client overtook, which can never take effect and is
// answered "superseded" instead of executing silently as a no-op.
//
// Neither case can be built out of the supplied CSV files on demand, so the
// superseded one is constructed with the in-memory transport's hold-back hook.
#include <chrono>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "doctest/doctest.h"
#include "driver/mem_cluster.hpp"
#include "driver/runner.hpp"
#include "testcase/testcase.hpp"

using namespace pb;

namespace {

const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};

std::map<std::string, int> balances(std::initializer_list<std::pair<const char*, int>> over) {
    std::map<std::string, int> m;
    for (const auto& c : kClients) m[c] = 10;
    for (const auto& [k, v] : over) m[k] = v;
    return m;
}

// build_set makes a test set out of transactions.
testcase::Set build_set(int number, const std::vector<std::string>& live,
                        const std::vector<msg::Txn>& txns) {
    testcase::Set s;
    s.number = number;
    s.live_nodes = live;
    for (const auto& t : txns) {
        testcase::Step step;
        step.txn = t;
        s.steps.push_back(step);
    }
    return s;
}

msg::Txn txn(const std::string& from, const std::string& to, int amt) {
    return msg::Txn{from, to, amt};
}

// LateHarness is a mem cluster plus a runner with timers the test chooses. The
// abandoned-request tests need a longer election timeout than the CSV harness,
// because they hold messages back and must not have a backup start a fresh
// election in the middle of the scenario they are building.
class LateHarness {
public:
    LateHarness(const node::Config& base, Millis timeout, int max_sends) {
        node::Config cfg = base;
        cfg.clients = kClients;
        cfg.initial_balance = 10;
        cluster_ = std::make_unique<driver::MemCluster>(cfg, kNodeIDs);

        driver::Options opts;
        opts.cluster = cluster_.get();
        opts.clients = kClients;
        opts.out = &buf_;
        opts.client_timeout = timeout;
        opts.max_sends = max_sends;
        opts.settle_after_live = Millis(100);
        opts.converge_timeout = Millis(20000);
        runner_ = std::make_unique<driver::Runner>(std::move(opts));
    }

    ~LateHarness() {
        cluster_->net().set_hook(nullptr);
        runner_.reset();
        cluster_->close();
    }

    driver::MemCluster& cluster() { return *cluster_; }
    driver::Runner& runner() { return *runner_; }

    // mark records where the driver output stood, so that a later chunk can be
    // searched on its own.
    [[nodiscard]] std::size_t mark() const { return buf_.str().size(); }
    [[nodiscard]] std::string since(std::size_t m) const { return buf_.str().substr(m); }
    [[nodiscard]] std::string output() const { return buf_.str(); }

    // find_line returns the log line of the instance holding the given client
    // request at one node.
    [[nodiscard]] std::optional<msg::LogLine> find_line(const std::string& id,
                                                        const std::string& client,
                                                        std::int64_t ts) {
        auto lines = cluster_->log_lines(id);
        if (!lines) return std::nullopt;
        for (const auto& l : *lines) {
            if (!l.req.noop && l.req.client == client && l.req.ts == ts) return l;
        }
        return std::nullopt;
    }

    // leader_with_seq returns the id of the connected leader whose log reaches
    // seq, or "".
    [[nodiscard]] std::string leader_with_seq(int seq, const std::string& skip) {
        for (const auto& id : kNodeIDs) {
            if (id == skip) continue;
            auto st = cluster_->status(id);
            if (!st || !st->live || !st->is_leader || st->max_seq < seq) continue;
            return id;
        }
        return {};
    }

private:
    std::ostringstream buf_;
    std::unique_ptr<driver::MemCluster> cluster_;
    std::unique_ptr<driver::Runner> runner_;
};

// wait_for polls until cond holds, and returns false if it never does.
bool wait_for(Millis limit, const std::function<bool()>& cond) {
    const auto deadline = Clock::now() + limit;
    while (Clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(Millis(5));
    }
    return false;
}

bool contains(const std::string& hay, const std::string& needle) {
    return hay.find(needle) != std::string::npos;
}

}  // namespace

TEST_SUITE("abandoned") {

// The exactly-once corner case that used to leave a request without any
// outcome at all:
//
//   client A's request ts=k reaches the leader n1 and nobody else, n1 is
//   disconnected before its ACCEPT gets out, A gives up, a new leader is
//   elected and A's next request ts=k+1 commits and executes first, and only
//   then does the reconnected n1 relay ts=k to the new leader.
//
// The instance that finally holds ts=k must execute as a no-op, A must be told
// so with a superseded reply, and the driver must report that late outcome
// naming the set the request came from.
TEST_CASE("a superseded request is reported as a late outcome") {
    node::Config cfg;
    cfg.tick = Millis(5);
    cfg.election_timeout = Millis(1000);
    cfg.prepare_quiet = Millis(200);
    cfg.retransmit = Millis(40);
    cfg.sync_every = Millis(60);
    LateHarness h(cfg, Millis(300), 12);
    auto& net = h.cluster().net();

    // Set 1 elects n1 and gives client A a reply, so A's hint is n1 and every
    // replica has A's last timestamp in its reply table.
    h.runner().run_set(build_set(1, kNodeIDs, {txn("A", "B", 1)}));
    REQUIRE(h.runner().outcomes().size() == 1);
    REQUIRE(h.runner().outcomes()[0].result == msg::kResultSuccess);
    REQUIRE(wait_for(Millis(5000), [&] {
        auto st = h.cluster().status("n1");
        return st && st->is_leader;
    }));

    // Set 2: cut n1 off from its peers and keep every other replica from
    // hearing the request, so that ts=k exists at the leader n1 alone.
    net.set_hook([](const std::string& to, const msg::Envelope& e) {
        if (e.from == "n1" && to != msg::kClientID) return false;
        if (e.from == msg::kClientID && to != "n1") return false;
        return true;
    });
    h.runner().run_set(build_set(2, kNodeIDs, {txn("A", "B", 2)}));
    REQUIRE(h.runner().outcomes().size() == 1);
    REQUIRE(h.runner().outcomes()[0].result == client::kNoReply);
    const std::int64_t abandoned_ts = h.runner().outcomes()[0].ts;

    auto held_at_n1 = h.find_line("n1", "A", abandoned_ts);
    REQUIRE_MESSAGE(held_at_n1.has_value(), "n1 should hold ts=", abandoned_ts);
    CHECK(held_at_n1->status == msg::kStatusAccepted);
    for (const auto& id : {"n2", "n3", "n4", "n5"}) {
        CHECK_MESSAGE(!h.find_line(id, "A", abandoned_ts).has_value(), id,
                      " should never have seen ts=", abandoned_ts);
    }

    // Disconnect n1 while the hook still has it muted, so that it cannot leak
    // its ACCEPT for ts=k in the gap between swapping the hook and the next set
    // starting.
    REQUIRE(h.cluster().set_live("n1", false));

    // Hold back every ACCEPTED for sequence number 2, which is where the new
    // leader will propose A's next request. That keeps the new leader from
    // executing it until n1 has relayed the abandoned one, which is what puts
    // the two requests in the log in the opposite order to their timestamps.
    std::mutex mu;
    std::vector<std::pair<std::string, msg::Envelope>> held;
    net.set_hook([&mu, &held](const std::string& to, const msg::Envelope& e) {
        if (e.kind != msg::Kind::Accepted || e.seq != 2) return true;
        std::lock_guard lk(mu);
        held.emplace_back(to, e);
        return false;
    });

    // Set 3 runs without n1; the test reconnects it at the right moment.
    const auto mark = h.mark();
    std::thread set3([&] {
        h.runner().run_set(build_set(3, {"n2", "n3", "n4", "n5"}, {txn("A", "B", 3)}));
    });

    std::string leader;
    const bool elected = wait_for(Millis(15000), [&] {
        leader = h.leader_with_seq(2, "n1");
        return !leader.empty();
    });
    CHECK_MESSAGE(elected, "no new leader proposed A's next request");
    REQUIRE(h.cluster().set_live("n1", true));
    CHECK_MESSAGE(wait_for(Millis(15000),
                           [&] {
                               auto st = h.cluster().status(leader);
                               return st && st->max_seq >= 3;
                           }),
                  "the relayed request was never proposed above the newer one");

    // Release the held messages: the new leader now commits and executes
    // sequence number 2 (the newer request) and then sequence number 3, which
    // holds the abandoned one and can only be a no-op.
    net.set_hook(nullptr);
    {
        std::lock_guard lk(mu);
        for (const auto& [to, e] : held) net.inject(to, e);
        held.clear();
    }
    set3.join();

    REQUIRE(h.runner().outcomes().size() == 1);
    CHECK(h.runner().outcomes()[0].result == msg::kResultSuccess);
    // The reconnected n1 is not in the set's live list, so the driver did not
    // wait for it; give it its moment to catch up before comparing balances.
    CHECK(wait_for(Millis(10000), [&] {
        for (const auto& id : kNodeIDs) {
            auto st = h.cluster().status(id);
            if (!st || st->last_exec < 3) return false;
        }
        return true;
    }));

    // The instance holding the abandoned request executed as a no-op.
    for (const auto& id : {"n2", "n3", "n4", "n5"}) {
        auto l = h.find_line(id, "A", abandoned_ts);
        REQUIRE_MESSAGE(l.has_value(), id, " has no instance for the abandoned ts=",
                        abandoned_ts);
        CHECK_MESSAGE(l->status == msg::kStatusExecuted, id, " seq ", l->seq, " status is ",
                      l->status);
        CHECK_MESSAGE(l->result == msg::kResultSuperseded, id, " seq ", l->seq, " result is ",
                      l->result);
        CHECK_MESSAGE(l->seq > 2, id, " holds the abandoned request at seq ", l->seq,
                      ", expected it above the newer request");
    }

    // The client was told, and the driver reported it as a late outcome of the
    // set the request was issued in.
    const std::string report = h.since(mark);
    CHECK_MESSAGE(contains(report, "late outcomes"), "no late-outcome section:\n", report);
    CHECK_MESSAGE(contains(report, msg::kResultSuperseded), "no superseded outcome:\n", report);
    CHECK_MESSAGE(contains(report, "issued in set 2"), "the outcome does not name set 2:\n",
                  report);
    CHECK(h.runner().clients().unresolved().empty());

    // Exactly one execution of each request: the first transfer moved 1 and the
    // third moved 3; the abandoned one moved nothing.
    const auto want = balances({{"A", 6}, {"B", 14}});
    for (const auto& id : kNodeIDs) {
        auto db = h.cluster().db(id);
        REQUIRE(db.has_value());
        CHECK_MESSAGE(*db == want, id, " balances = ", msg::format_db(*db), ", want ",
                      msg::format_db(want));
    }
}

// The other half of the same story: a request abandoned during a set with no
// quorum (as in sets 5 -> 6 of testcases.csv) does execute for real once the
// cluster comes back, and its success is reported as a late outcome of the set
// the reply arrived in.
TEST_CASE("an abandoned request completes late once a quorum returns") {
    node::Config cfg;
    cfg.tick = Millis(10);
    cfg.election_timeout = Millis(150);
    cfg.prepare_quiet = Millis(80);
    cfg.retransmit = Millis(100);
    cfg.sync_every = Millis(200);
    LateHarness h(cfg, Millis(300), 3);

    // Two live replicas cannot form a quorum, so nothing commits and the client
    // gives up.
    h.runner().run_set(build_set(1, {"n1", "n2"}, {txn("A", "B", 2)}));
    REQUIRE(h.runner().outcomes().size() == 1);
    REQUIRE(h.runner().outcomes()[0].result == client::kNoReply);
    const std::int64_t abandoned_ts = h.runner().outcomes()[0].ts;

    const auto left = h.runner().clients().unresolved();
    REQUIRE(left.size() == 1);
    CHECK(left[0].ts == abandoned_ts);
    CHECK(left[0].set == 1);

    const auto mark = h.mark();
    h.runner().run_set(build_set(2, kNodeIDs, {txn("C", "D", 1)}));

    const std::string report = h.since(mark);
    CHECK_MESSAGE(contains(report, "late outcomes"), "no late-outcome section:\n", report);
    CHECK_MESSAGE(contains(report, msg::kResultSuccess), "no success outcome:\n", report);
    CHECK_MESSAGE(contains(report, "issued in set 1"), "the outcome does not name set 1:\n",
                  report);
    CHECK(h.runner().clients().unresolved().empty());

    const auto want = balances({{"A", 8}, {"B", 12}, {"C", 9}, {"D", 11}});
    for (const auto& id : kNodeIDs) {
        auto db = h.cluster().db(id);
        REQUIRE(db.has_value());
        CHECK_MESSAGE(*db == want, id, " balances = ", msg::format_db(*db), ", want ",
                      msg::format_db(want));
    }

    h.runner().final_report();
    CHECK_MESSAGE(contains(h.output(), "ended in a reported state"),
                  "the final report should say every request ended in a reported state");
}

// The hold-back hook the test above relies on: a dropped message really does
// not arrive, and inject replays it.
TEST_CASE("the in-memory transport holds messages back and delivers them again") {
    MemNet net;
    std::mutex mu;
    std::vector<msg::Envelope> got;
    net.register_inbox("n1", std::make_shared<InboxFn>([&](const msg::Envelope& e) {
                           std::lock_guard lk(mu);
                           got.push_back(e);
                       }));

    std::vector<msg::Envelope> held;
    net.set_hook([&held](const std::string&, const msg::Envelope& e) {
        held.push_back(e);
        return false;
    });
    msg::Envelope commit;
    commit.kind = msg::Kind::Commit;
    commit.from = "n2";
    commit.seq = 7;
    net.send("n1", commit);
    {
        std::lock_guard lk(mu);
        CHECK_MESSAGE(got.empty(), "the hook dropped the message, but it still arrived");
    }
    REQUIRE(held.size() == 1);

    net.set_hook(nullptr);
    net.inject("n1", held[0]);
    {
        std::lock_guard lk(mu);
        REQUIRE(got.size() == 1);
        CHECK(got[0].seq == 7);
    }
    net.close();
}

}  // TEST_SUITE
