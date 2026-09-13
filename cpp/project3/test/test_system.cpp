#include "doctest.h"

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// Integration tests: a whole deployment runs inside this process on the
// in-memory transport, driven through the same driver, client and node code
// the binary uses.  The expected balances are the ones the Go implementation's
// tests and README record.
namespace {

struct System {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    System(int clusters, int per_cluster, bool serial, bool quiet = false)
    {
        driver::InProcOptions o;
        o.clusters = clusters;
        o.per_cluster = per_cluster;
        o.items = 9000;
        o.dir = dir.str();
        o.out = quiet ? nullptr : &out;
        o.window = 16;
        o.serial = serial;
        o.timers = test::fast_timers();
        o.retries = 4;
        o.timeout = std::chrono::milliseconds(400);
        o.retry_locked = 8;
        auto made = driver::InProc::create(o);
        REQUIRE(made.has_value());
        p = std::move(*made);
    }

    ~System()
    {
        if (p) {
            p->close();
        }
    }

    driver::Driver& driver_ref() { return *p->driver; }

    testcase::Set set(const std::string& file, int number)
    {
        auto sets = testcase::load(test::data_file(file));
        REQUIRE(sets.has_value());
        for (const auto& s : *sets) {
            if (s.number == number) {
                return s;
            }
        }
        FAIL("set " << number << " not found in " << file);
        return {};
    }

    driver::SetResult run(const testcase::Set& s)
    {
        auto r = p->driver->run_set(s);
        REQUIRE_MESSAGE(r.has_value(), out.str());
        return *r;
    }

    void want_balance(int item, std::int64_t want, const std::vector<std::string>& nodes)
    {
        for (const auto& n : nodes) {
            const auto got = p->balance(n, item);
            REQUIRE_MESSAGE(got.has_value(), n << " does not hold item " << item);
            CHECK_MESSAGE(*got == want, n << ": item " << item << " = " << *got << ", want " << want
                                          << "\n"
                                          << out.str());
        }
    }

    void check_invariants() { CHECK_MESSAGE(p->driver->verify(), out.str()); }
};

} // namespace

TEST_SUITE("system")
{
    TEST_CASE("testcases.csv set 1: three transfers and two reads with every node live")
    {
        System s(3, 3, false);
        const auto r = s.run(s.set("testcases.csv", 1));
        s.want_balance(1001, 9, {"n1", "n2", "n3"});
        s.want_balance(1002, 11, {"n1", "n2", "n3"});
        s.want_balance(3001, 9, {"n4", "n5", "n6"});
        s.want_balance(3002, 11, {"n4", "n5", "n6"});
        s.want_balance(6001, 9, {"n7", "n8", "n9"});
        s.want_balance(6002, 11, {"n7", "n8", "n9"});
        int reads = 0;
        for (const auto& res : r.results) {
            if (res.txn.read_only) {
                ++reads;
                CHECK(res.balance == 11);
            }
        }
        CHECK(reads == 2);
        s.check_invariants();
    }

    TEST_CASE("testcases.csv set 4 in serial mode: the last transfer fails on the balance")
    {
        System s(3, 3, true);
        const auto r = s.run(s.set("testcases.csv", 4));
        const std::vector<std::string> want{msg::kStatusSuccess, msg::kStatusSuccess, msg::kStatusSuccess,
                                            msg::kStatusFailed,  msg::kStatusReadOK,  msg::kStatusReadOK,
                                            msg::kStatusReadOK};
        REQUIRE(r.results.size() == want.size());
        for (std::size_t i = 0; i < want.size(); ++i) {
            CHECK_MESSAGE(r.results[i].status == want[i], "result " << i << "\n" << s.out.str());
        }
        s.want_balance(3001, 9, {"n4", "n5", "n6"});
        s.want_balance(3002, 11, {"n4", "n5", "n6"});
        s.want_balance(3003, 10, {"n4", "n5", "n6"});
        s.want_balance(3004, 0, {"n4", "n5", "n6"});
        s.want_balance(3005, 11, {"n4", "n5", "n6"});
        s.want_balance(3006, 19, {"n4", "n5", "n6"});
        CHECK(r.results[4].balance == 9);
        CHECK(r.results[5].balance == 11);
        CHECK(r.results[6].balance == 10);
        s.check_invariants();
    }

    TEST_CASE("testcases.csv set 5: cross-shard transfers with two of three replicas live")
    {
        System s(3, 3, true);
        s.run(s.set("testcases.csv", 5));
        s.want_balance(1001, 9, {"n1", "n2"});
        s.want_balance(3001, 11, {"n4", "n5"});
        s.want_balance(3002, 9, {"n4", "n5"});
        s.want_balance(6001, 11, {"n7", "n8"});
        s.want_balance(6002, 9, {"n7", "n8"});
        s.want_balance(1002, 11, {"n1", "n2"});
        // The disconnected replicas never saw anything.
        s.want_balance(1001, 10, {"n3"});
        s.want_balance(3001, 10, {"n6"});
        s.want_balance(6001, 10, {"n9"});
        s.check_invariants();
    }

    TEST_CASE("testcases.csv set 9: lock conflicts are retried until every transfer commits")
    {
        System s(3, 3, false);
        const auto r = s.run(s.set("testcases.csv", 9));
        for (std::size_t i = 0; i < r.results.size(); ++i) {
            CHECK_MESSAGE(r.results[i].status == msg::kStatusSuccess,
                          "transfer " << i << " = " << r.results[i].status << " after "
                                      << r.results[i].retries << " retries\n"
                                      << s.out.str());
        }
        s.want_balance(1, 11, {"n1", "n2", "n3"});
        s.want_balance(2, 12, {"n1", "n2", "n3"});
        s.want_balance(3, 9, {"n1", "n2", "n3"});
        s.want_balance(4, 9, {"n1", "n2", "n3"});
        s.want_balance(5, 9, {"n1", "n2", "n3"});
        s.want_balance(6, 9, {"n1", "n2", "n3"});
        s.want_balance(3001, 11, {"n4", "n5", "n6"});
        s.check_invariants();
    }

    TEST_CASE("testcases.csv set 10: three hundred intra-shard transfers all commit")
    {
        System s(3, 3, false);
        const auto r = s.run(s.set("testcases.csv", 10));
        CHECK(r.stats.commits == 300);
        s.want_balance(1, 9, {"n1", "n2", "n3"});
        s.want_balance(2, 11, {"n1", "n2", "n3"});
        s.want_balance(6199, 9, {"n7", "n8", "n9"});
        s.want_balance(6200, 11, {"n7", "n8", "n9"});
        s.check_invariants();
    }

    TEST_CASE("the set report follows the order of the CSV")
    {
        System s(3, 3, true);
        s.run(s.set("demo.csv", 2));
        const std::string out = s.out.str();
        const std::vector<std::string> want{"(1001, 4001, 1)", "(1002, 4001, 1)", "-- fail n1 --",
                                            "-- fail n4 --",   "(1003, 4001, 1)", "-- fail n2 --",
                                            "(4001, 1004, 1)"};
        std::size_t prev = 0;
        for (const auto& w : want) {
            const auto i = out.find(w);
            REQUIRE_MESSAGE(i != std::string::npos, "the report does not mention " << w << "\n" << out);
            CHECK_MESSAGE(i >= prev, w << " is reported out of CSV order\n" << out);
            prev = i;
        }
    }

    TEST_CASE("demo.csv set 2: leader failures, a WAL undo and a coordinator timeout")
    {
        System s(3, 3, true);
        const auto r = s.run(s.set("demo.csv", 2));
        REQUIRE(r.results.size() == 4);
        // The last transfer's coordinator cluster (c2) is healthy but the
        // participant cluster (c1) has lost its majority, so it must abort.
        CHECK_MESSAGE(r.results.back().status != msg::kStatusSuccess,
                      "(4001,1004,1) must not commit: c1 has no majority left\n" << s.out.str());
        // Each of the first three transfers either committed or was fully
        // undone, so 4001 shows exactly the credits the client was told about.
        std::int64_t credits = 0;
        for (std::size_t i = 0; i < 3; ++i) {
            if (r.results[i].status == msg::kStatusSuccess) {
                ++credits;
            }
        }
        const auto got = s.p->balance("n5", 4001);
        REQUIRE(got.has_value());
        CHECK_MESSAGE(*got == 10 + credits, "4001 = " << *got << " on n5, want " << 10 + credits << "\n"
                                                      << s.out.str());
        s.check_invariants();
        for (const auto& n : {"n3", "n5", "n6"}) {
            CHECK_MESSAGE(s.p->locks(n).empty(), n << " still holds locks after the set\n" << s.out.str());
        }
    }

    TEST_CASE("demo.csv set 3: a recovered replica catches up")
    {
        System s(3, 3, true);
        s.run(s.set("demo.csv", 3));
        // n2 was failed and then recovered; it must agree with n3 on every
        // item the set touched.  n1 fails at the end and is allowed to lag.
        for (int item : {1, 2, 3, 4, 5}) {
            const auto a = s.p->balance("n2", item);
            const auto b = s.p->balance("n3", item);
            REQUIRE(a.has_value());
            REQUIRE(b.has_value());
            CHECK_MESSAGE(*a == *b, "after recovery n2 and n3 disagree on item " << item << ": " << *a
                                                                                << " vs " << *b << "\n"
                                                                                << s.out.str());
        }
        s.check_invariants();
    }

    TEST_CASE("testcases_new.csv set 15: five clusters of five nodes")
    {
        System s(5, 5, false);
        const auto r = s.run(s.set("testcases_new.csv", 15));
        for (std::size_t i = 0; i < r.results.size(); ++i) {
            CHECK_MESSAGE(r.results[i].status == msg::kStatusSuccess,
                          "transaction " << i << " = " << r.results[i].status << "\n" << s.out.str());
        }
        // 1801 lives in c2 when there are five clusters of 1800 items.
        s.want_balance(1, 9, {"n1", "n2", "n3"});
        s.want_balance(1801, 11, {"n6", "n7", "n8"});
        s.want_balance(3601, 11, {"n11", "n12", "n13"});
        s.want_balance(5401, 11, {"n16", "n17", "n18"});
        s.want_balance(7201, 11, {"n21", "n22", "n23"});
        s.check_invariants();
    }

    TEST_CASE("resharding turns a cross-shard transfer into an intra-shard one")
    {
        System s(3, 3, true);
        s.run(s.set("testcases.csv", 9));
        REQUIRE(s.p->client->cluster_of(3001) == 2);
        const auto before = s.p->balance("n4", 3001);
        REQUIRE(before.has_value());

        s.out.str("");
        s.driver_ref().print_reshard(0);
        CHECK_MESSAGE(s.p->client->cluster_of(3001) == 1, "3001 should have moved to c1\n" << s.out.str());
        CHECK_MESSAGE(s.out.str().find("(3001, c2, c1)") != std::string::npos,
                      "PrintReshard should report the triplet (3001, c2, c1)\n" << s.out.str());

        // The record and its balance now live on c1's replicas ...
        s.want_balance(3001, *before, {"n1", "n2", "n3"});
        CHECK_FALSE(s.p->balance("n4", 3001).has_value());

        // ... and a transfer that used to be cross-shard is now intra-shard.
        auto& cl = *s.p->client;
        const auto res = cl.do_txn(cl.next_txn(3001, 2, 1, false));
        REQUIRE_MESSAGE(res.status == msg::kStatusSuccess, res.status << "\n" << s.out.str());
        const int served_by = msg::node_index(res.from);
        CHECK_MESSAGE(served_by >= 1, "served by " << res.from);
        CHECK_MESSAGE(served_by <= 3, "served by " << res.from);
        s.want_balance(3001, *before - 1, {"n1", "n2", "n3"});
    }

    TEST_CASE("the benchmark runs and reports its numbers")
    {
        System s(3, 3, false);
        driver::BenchParams p;
        p.n = 300;
        p.read_pct = 20;
        p.cross_pct = 30;
        p.skew = 0.6;
        p.window = 16;
        p.seed = 42;
        s.driver_ref().benchmark(p);
        const std::string out = s.out.str();
        for (const char* want : {"generated mix", "throughput", "latency mean"}) {
            CHECK_MESSAGE(out.find(want) != std::string::npos, "missing " << want << "\n" << out);
        }
        s.check_invariants();
    }

    TEST_CASE("the print functions produce the required format")
    {
        System s(3, 3, true);
        s.run(s.set("testcases.csv", 3));

        s.out.str("");
        s.driver_ref().print_balance(6001);
        const std::string line = s.out.str();
        CHECK_MESSAGE(line.starts_with("n7: "), line);
        CHECK_MESSAGE(line.find(", n8: ") != std::string::npos, line);
        CHECK_MESSAGE(line.find(", n9: ") != std::string::npos, line);

        s.out.str("");
        s.driver_ref().print_db();
        CHECK(s.out.str().find("modified item") != std::string::npos);
        CHECK(s.out.str().find("system total") != std::string::npos);

        s.out.str("");
        s.driver_ref().print_view();
        // Set 3 fails the leader, so a second view must have been installed.
        CHECK(s.out.str().find("NEW-VIEW") != std::string::npos);

        s.out.str("");
        s.driver_ref().performance();
        CHECK(s.out.str().find("throughput") != std::string::npos);

        s.out.str("");
        s.driver_ref().status();
        CHECK(s.out.str().find("n1: ") != std::string::npos);
    }

    // The broad regression: run every set of every test file and require the
    // global invariants after each one.
    TEST_CASE("every set of every test file preserves the invariants")
    {
        for (const char* file : {"testcases.csv", "demo.csv", "testcases_new.csv"}) {
            auto sets = testcase::load(test::data_file(file));
            REQUIRE(sets.has_value());
            for (const auto& set : *sets) {
                const int size = set.number == 15 ? 5 : 3;
                System s(size, size, false, /*quiet=*/true);
                auto r = s.p->driver->run_set(set);
                REQUIRE_MESSAGE(r.has_value(), file << " set " << set.number);
                CHECK_MESSAGE(s.p->driver->verify(), file << " set " << set.number
                                                          << " violated the invariants");
            }
        }
    }
}
