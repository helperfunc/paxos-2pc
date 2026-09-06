// The SmallBank workload (spec bonus 2): the state effect of every transaction
// type, the leader read that skips consensus, the workload generator's mix and
// skew, and a short benchmark run through the real consensus path.
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "doctest/doctest.h"
#include "driver/bench.hpp"
#include "driver/mem_cluster.hpp"
#include "driver/runner.hpp"
#include "node/replica.hpp"

using namespace pb;
using node::Replica;

namespace {

const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};
const std::vector<std::string> kUnitClients = {"A", "B", "C", "D", "E"};

struct Sent {
    std::string to;
    msg::Envelope e;
};

struct Rig {
    explicit Rig(const std::string& id) {
        node::Config c;
        c.id = id;
        c.peers = kNodeIDs;
        c.clients = kUnitClients;
        replica = std::make_unique<Replica>(std::move(c));
        replica->set_sender([this](const std::string& to, const msg::Envelope& e) {
            sent.push_back(Sent{to, e});
        });
        replica->set_now(Clock::now());
    }

    void deliver(const msg::Envelope& e) { replica->deliver(e, Clock::now()); }

    // apply runs one SmallBank transaction through the replicated log, the way a
    // real one arrives, and returns the reply result.
    std::string apply(int seq, std::int64_t ts, const msg::Txn& t) {
        replica->commit_value(msg::Ballot{1, 1}, seq, msg::Request{"A", ts, t, false});
        replica->try_execute();
        const auto it = replica->log().find(seq);
        REQUIRE(it != replica->log().end());
        return it->second.result;
    }

    [[nodiscard]] int bal(const std::string& key) const {
        const auto it = replica->balances().find(key);
        return it == replica->balances().end() ? 0 : it->second;
    }

    // sb_total is the sum of every SmallBank key, which every transaction must
    // leave alone: the reserve stands for the world outside the bank.
    [[nodiscard]] int sb_total() const {
        int total = 0;
        for (const auto& [k, v] : replica->balances()) {
            if (k == msg::kReserveKey || k.rfind("sb", 0) == 0) total += v;
        }
        return total;
    }

    std::unique_ptr<Replica> replica;
    std::vector<Sent> sent;
};

// BenchHarness runs a benchmark through the real driver on an in-process
// cluster.
class BenchHarness {
public:
    BenchHarness() {
        node::Config cfg;
        cfg.clients = kClients;
        cfg.initial_balance = 10;
        cfg.tick = Millis(10);
        cfg.election_timeout = Millis(150);
        cfg.prepare_quiet = Millis(80);
        cfg.retransmit = Millis(100);
        cfg.sync_every = Millis(200);
        cluster_ = std::make_unique<driver::MemCluster>(cfg, kNodeIDs);

        driver::Options opts;
        opts.cluster = cluster_.get();
        opts.clients = kClients;
        opts.out = &buf_;
        opts.client_timeout = Millis(500);
        opts.max_sends = 4;
        opts.settle_after_live = Millis(150);
        opts.converge_timeout = Millis(15000);
        runner_ = std::make_unique<driver::Runner>(std::move(opts));
    }

    ~BenchHarness() {
        runner_.reset();
        cluster_->close();
    }

    driver::MemCluster& cluster() { return *cluster_; }
    driver::Runner& runner() { return *runner_; }
    [[nodiscard]] std::string output() const { return buf_.str(); }

private:
    std::ostringstream buf_;
    std::unique_ptr<driver::MemCluster> cluster_;
    std::unique_ptr<driver::Runner> runner_;
};

// sb_sum adds up every SmallBank key of a datastore: the accounts and the
// reserve. Every SmallBank transaction is a transfer between those keys, so the
// sum is zero before and after any run.
std::pair<int, int> sb_sum(const std::map<std::string, int>& db) {
    int sum = 0;
    int keys = 0;
    for (const auto& [k, v] : db) {
        if (k == msg::kReserveKey || k.rfind("sb", 0) == 0) {
            sum += v;
            ++keys;
        }
    }
    return {sum, keys};
}

}  // namespace

TEST_SUITE("smallbank") {

// The state effect of every SmallBank transaction type, and that the money in
// the system never changes.
TEST_CASE("every SmallBank transaction moves money without creating any") {
    Rig r("n1");
    int seq = 0;
    std::int64_t ts = 0;
    const auto next = [&](const msg::Txn& t) {
        ++seq;
        ++ts;
        return r.apply(seq, ts, t);
    };

    // Fund sb1 and sb2 out of the reserve.
    CHECK(next(msg::Txn{"sb1", {}, 100, msg::kOpDepositChecking}) == msg::kResultSuccess);
    CHECK(r.bal(msg::checking_key("sb1")) == 100);
    CHECK_MESSAGE(r.bal(msg::kReserveKey) == -100,
                  "a deposit comes from outside the bank");
    next(msg::Txn{"sb1", {}, 50, msg::kOpTransactSavings});
    CHECK(r.bal(msg::savings_key("sb1")) == 50);
    next(msg::Txn{"sb2", {}, 10, msg::kOpDepositChecking});

    // TransactSavings refuses to overdraw savings.
    CHECK(next(msg::Txn{"sb1", {}, -80, msg::kOpTransactSavings}) == msg::kResultFailed);
    CHECK_MESSAGE(r.bal(msg::savings_key("sb1")) == 50, "a refused TransactSavings changed savings");
    CHECK(next(msg::Txn{"sb1", {}, -20, msg::kOpTransactSavings}) == msg::kResultSuccess);
    CHECK(r.bal(msg::savings_key("sb1")) == 30);

    // SendPayment moves checking to checking, and needs the money.
    CHECK(next(msg::Txn{"sb1", "sb2", 40, msg::kOpSendPayment}) == msg::kResultSuccess);
    CHECK(r.bal(msg::checking_key("sb1")) == 60);
    CHECK(r.bal(msg::checking_key("sb2")) == 50);
    CHECK(next(msg::Txn{"sb1", "sb2", 500, msg::kOpSendPayment}) == msg::kResultFailed);

    // WriteCheck pays out of checking against the whole account.
    CHECK(next(msg::Txn{"sb1", {}, 80, msg::kOpWriteCheck}) == msg::kResultSuccess);
    CHECK_MESSAGE(r.bal(msg::checking_key("sb1")) == -20,
                  "the cheque was covered by savings");
    CHECK(next(msg::Txn{"sb1", {}, 500, msg::kOpWriteCheck}) == msg::kResultFailed);

    // Amalgamate empties one account into another's checking.
    const int before = r.bal(msg::checking_key("sb2"));
    const int moved = r.bal(msg::checking_key("sb1")) + r.bal(msg::savings_key("sb1"));
    CHECK(next(msg::Txn{"sb1", "sb2", 0, msg::kOpAmalgamate}) == msg::kResultSuccess);
    CHECK(r.bal(msg::checking_key("sb1")) == 0);
    CHECK(r.bal(msg::savings_key("sb1")) == 0);
    CHECK(r.bal(msg::checking_key("sb2")) == before + moved);

    // Balance is a read: it changes nothing.
    const auto state = r.replica->balances();
    CHECK(next(msg::Txn{"sb2", {}, 0, msg::kOpBalance}) == msg::kResultSuccess);
    CHECK_MESSAGE(r.replica->balances() == state, "Balance changed the datastore");

    CHECK_MESSAGE(r.sb_total() == 0,
                  "the SmallBank keys sum to ", r.sb_total(), ", want 0: no transaction may "
                  "create money");
    CHECK_MESSAGE(r.bal("A") == 10, "the ten banking clients must be untouched");
}

// The leader answers a Balance read straight from its state: no sequence number
// is used and no ACCEPT is sent.
TEST_CASE("a Balance read is answered without consensus") {
    Rig r("n1");
    r.replica->set_is_leader(true);
    r.replica->set_view(msg::Ballot{1, 1});
    // 40 in checking and 2 in savings, so the read has to add both up.
    r.apply(1, 1, msg::Txn{"sb3", {}, 40, msg::kOpDepositChecking});
    r.apply(2, 2, msg::Txn{"sb3", {}, 2, msg::kOpTransactSavings});
    r.sent.clear();

    const int before = r.replica->next_seq();
    msg::Envelope read;
    read.kind = msg::Kind::Request;
    read.from = msg::kClientID;
    read.req = msg::Request{"B", 1, msg::Txn{"sb3", {}, 0, msg::kOpBalance}, false};
    r.deliver(read);

    CHECK_MESSAGE(r.replica->next_seq() == before,
                  "a Balance read must not take a sequence number");
    const msg::Envelope* reply = nullptr;
    for (const auto& s : r.sent) {
        CHECK_MESSAGE(s.e.kind != msg::Kind::Accept, "a Balance read must not be proposed");
        if (s.to == msg::kClientID && s.e.kind == msg::Kind::Reply) reply = &s.e;
    }
    REQUIRE_MESSAGE(reply != nullptr, "the leader must answer the read itself");
    CHECK(reply->value == 42);
    CHECK(reply->result == msg::kResultSuccess);
    // A read must not enter the exactly-once reply table: a later write from the
    // same client with the same timestamp would otherwise be refused.
    CHECK(r.replica->status().pending == 0);

    // A backup passes the read to the leader instead of answering it.
    Rig b("n2");
    b.replica->set_view(msg::Ballot{1, 1});
    b.replica->set_leader("n1");
    b.deliver(read);
    bool relayed = false;
    for (const auto& s : b.sent) {
        if (s.to == "n1" && s.e.kind == msg::Kind::Request) relayed = true;
    }
    CHECK_MESSAGE(relayed, "a backup should relay the read to the leader");
    CHECK_MESSAGE(b.replica->status().pending == 0,
                  "a read must not make a backup start an election timer");
}

// The workload generator: the requested share of the operations addresses the
// hot set, and every transaction type is produced in roughly its share of
// SmallBank's mix.
TEST_CASE("the benchmark generator honours the mix and the skew") {
    constexpr int kOps = 20000;
    for (const double skew : {0.5, 0.9}) {
        driver::BenchOptions o;
        o.accounts = 100;
        o.hot = 10;
        o.skew = skew;
        o.ops = kOps;
        o.seed = 3;
        o.defaults();
        driver::BenchGen g(o);
        std::map<std::string, int> by_type;
        for (int i = 0; i < kOps; ++i) ++by_type[g.next().op];

        const double got = g.hot_fraction();
        CHECK_MESSAGE((got > skew - 0.02 && got < skew + 0.02), "skew ", skew, ": ", got,
                      " of the operations hit the hot set");
        REQUIRE_MESSAGE(by_type.size() == 6, "generated ", by_type.size(),
                        " transaction types, want 6");
        const int p = by_type[msg::kOpSendPayment];
        CHECK_MESSAGE((p > kOps / 4 - 500 && p < kOps / 4 + 500), "SendPayment share = ", p,
                      " of ", kOps, ", want about a quarter");
        for (const auto* op : {msg::kOpAmalgamate, msg::kOpBalance, msg::kOpDepositChecking,
                               msg::kOpTransactSavings, msg::kOpWriteCheck}) {
            const int c = by_type[op];
            CHECK_MESSAGE((c > 2500 && c < 3500), op, " share = ", c, " of ", kOps,
                          ", want about 15 %");
        }
    }

    // With no cold accounts every operation is hot, whatever the skew.
    driver::BenchOptions o;
    o.accounts = 4;
    o.hot = 4;
    o.skew = 0.1;
    o.ops = 100;
    o.seed = 1;
    o.defaults();
    driver::BenchGen g(o);
    for (int i = 0; i < 100; ++i) g.next();
    CHECK(g.hot_fraction() == doctest::Approx(1.0));
}

// A short benchmark through the real consensus path: it moves money about
// without creating or destroying any, and without touching the ten banking
// clients.
TEST_CASE("a benchmark run conserves money") {
    BenchHarness h;
    driver::BenchOptions o;
    o.accounts = 8;
    o.hot = 2;
    o.skew = 0.8;
    o.ops = 60;
    o.concurrency = 4;
    o.initial = 100;
    o.seed = 7;
    const auto res = h.runner().bench(o);
    h.runner().print_bench(res);

    REQUIRE(res.ops == 60);
    REQUIRE_MESSAGE(res.committed > 0, "nothing committed");
    CHECK_MESSAGE(res.no_reply == 0, res.no_reply, " operations got no reply at all");
    CHECK(res.elapsed.count() > 0);
    CHECK(res.throughput > 0);
    // Every one of these is a fraction of a millisecond in process, which is
    // exactly what a coarse system clock would report as zero.
    CHECK(res.mean.count() > 0);
    CHECK(res.median.count() > 0);
    CHECK(res.p99.count() > 0);
    CHECK_MESSAGE(res.median <= res.elapsed, "the median latency exceeds the whole run");
    CHECK_MESSAGE(res.by_type.size() == 6, "the workload used ", res.by_type.size(),
                  " transaction types, want all 6");

    for (const auto& id : kNodeIDs) {
        auto db = h.cluster().db(id);
        REQUIRE(db.has_value());
        const auto [sum, keys] = sb_sum(*db);
        CHECK_MESSAGE(sum == 0, id, ": the SmallBank keys sum to ", sum, ", want 0");
        CHECK_MESSAGE(keys > 0, id, ": the benchmark wrote no SmallBank keys");
        int total = 0;
        for (const auto& c : kClients) {
            const int v = db->at(c);
            total += v;
            CHECK_MESSAGE(v == 10, id, ": the benchmark moved client ", c, " to ", v);
        }
        CHECK_MESSAGE(total == 100, id, ": the ten clients hold ", total, ", want 100");
    }

    // PrintDB shows the ten clients only, unless it is asked for everything.
    h.runner().print_db(false);
    const std::string plain = h.output();
    CHECK(plain.find("sb0:checking") == std::string::npos);
    h.runner().print_db(true);
    CHECK(h.output().find("sb0:checking") != std::string::npos);
    CHECK(h.output().find("-- SmallBank benchmark --") != std::string::npos);
}

// The prompt's "bench ops=500 skew=0.8" argument parser.
TEST_CASE("the bench arguments parse") {
    auto o = driver::parse_bench_args({"ops=500", "accounts=20", "hot=4", "skew=0.75",
                                       "conc=3", "initial=50", "seed=9"});
    REQUIRE(o.has_value());
    CHECK(o->ops == 500);
    CHECK(o->accounts == 20);
    CHECK(o->hot == 4);
    CHECK(o->skew == doctest::Approx(0.75));
    CHECK(o->concurrency == 3);
    CHECK(o->initial == 50);
    CHECK(o->seed == 9);

    CHECK(driver::parse_bench_args({"ops"}).has_value() == false);
    CHECK(driver::parse_bench_args({"nonsense=1"}).has_value() == false);
    CHECK(driver::parse_bench_args({"ops=many"}).has_value() == false);
    CHECK(driver::parse_bench_args({}).has_value());
}

}  // TEST_SUITE
