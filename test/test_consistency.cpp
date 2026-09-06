#include "doctest.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"
#include "testcase/testcase.hpp"

// The three consistency levels a transaction may ask for, and the fourth,
// unnamed one a transaction that asks for nothing runs at.  These tests pin
// down what each of them buys and what it costs.
namespace {

using namespace std::chrono_literals;

using Want = std::function<bool(const std::string&, const msg::Message&)>;

struct Levels {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    std::mutex mu;
    int held = 0;

    explicit Levels(const std::string& consistency = "")
    {
        driver::InProcOptions o;
        o.clusters = 3;
        o.per_cluster = 3;
        o.items = 9000;
        o.dir = dir.str();
        o.out = &out;
        o.window = 16;
        o.timers = test::fast_timers();
        o.retries = 4;
        o.timeout = 400ms;
        o.retry_locked = 8;
        o.admin_wait = 20s;
        o.consistency = consistency;
        auto made = driver::InProc::create(o);
        REQUIRE(made.has_value());
        p = std::move(*made);
    }

    ~Levels()
    {
        if (p) {
            p->net.set_filter(nullptr);
            p->close();
        }
    }

    client::Client& cl() { return *p->client; }

    void warm_up(const std::vector<std::pair<int, int>>& pairs)
    {
        std::map<std::string, bool> live;
        for (const auto& n : p->client->all_nodes()) {
            live[n] = true;
        }
        REQUIRE(p->driver->flush(live).has_value());
        for (const auto& [s, r] : pairs) {
            const auto res = cl().submit(s, r, 1, false);
            REQUIRE_MESSAGE(res.status == msg::kStatusSuccess,
                            "warm-up transfer (" << s << "," << r << ",1) = " << res.status << "\n"
                                                 << out.str());
        }
    }

    // hold keeps every message want selects out of the network for good.
    void hold(Want want)
    {
        held = 0;
        p->net.set_filter([this, want = std::move(want)](const std::string& to, const msg::Message& m) {
            if (!want(to, m)) {
                return true;
            }
            const std::lock_guard<std::mutex> g(mu);
            ++held;
            return false;
        });
    }

    void restore() { p->net.set_filter(nullptr); }

    void wait_held(int want, std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            int got = 0;
            {
                const std::lock_guard<std::mutex> g(mu);
                got = held;
            }
            if (got >= want) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL(got << " message(s) held back, want " << want << "\n" << out.str());
                return;
            }
            std::this_thread::sleep_for(5ms);
        }
    }

    std::string wait_leader(std::chrono::milliseconds timeout, const std::vector<std::string>& nodes)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            for (const auto& n : nodes) {
                msg::Message m;
                m.kind = msg::Kind::AdminStatus;
                auto r = p->client->admin(n, std::move(m));
                if (r && r->ok) {
                    return n;
                }
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL("none of the replicas leads after the timeout\n" << out.str());
                return {};
            }
            std::this_thread::sleep_for(20ms);
        }
    }

    void want_balance(int item, std::int64_t want, const std::vector<std::string>& nodes)
    {
        for (const auto& n : nodes) {
            const auto got = p->balance(n, item);
            REQUIRE_MESSAGE(got.has_value(), n << " does not hold item " << item);
            CHECK_MESSAGE(*got == want,
                          n << ": item " << item << " = " << *got << ", want " << want << "\n" << out.str());
        }
    }

    void wait_balance(int item, std::int64_t want, std::chrono::milliseconds timeout,
                      const std::vector<std::string>& nodes)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            bool all = true;
            for (const auto& n : nodes) {
                const auto got = p->balance(n, item);
                all = all && got.has_value() && *got == want;
            }
            if (all) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                want_balance(item, want, nodes);
                return;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    void check_invariants() { CHECK_MESSAGE(p->driver->verify(), out.str()); }
};

bool contains(const std::string& hay, const std::string& needle)
{
    return hay.find(needle) != std::string::npos;
}

} // namespace

TEST_SUITE("system")
{
    // The difference between the two read levels, made visible.
    //
    // Two replicas are cut off from every decision -- they never receive the
    // COMMIT and their catch-up SYNC is answered by nothing -- so they sit on
    // the balance the set started with while the leader has moved on.  A
    // sequential read is allowed to land on one of them and return the old
    // value; that is the whole point of the level, and the value is still a
    // prefix of the same total order.  A linearizable read of the same record,
    // at the same moment, must return the new one.
    TEST_CASE("a sequential read sees a stale value a linearizable read cannot")
    {
        Levels s;
        s.warm_up({{1001, 1002}});
        s.wait_balance(1002, 11, 4s, {"n1", "n2", "n3"});

        const std::string lead = s.wait_leader(4s, {"n1", "n2", "n3"});
        std::vector<std::string> lag;
        for (const auto& n : {"n1", "n2", "n3"}) {
            if (n != lead) {
                lag.emplace_back(n);
            }
        }
        REQUIRE(lag.size() == 2);
        const auto lagging = [&lag](const std::string& id) { return id == lag[0] || id == lag[1]; };

        s.hold([&lagging](const std::string& to, const msg::Message& m) {
            return lagging(to) && (m.kind == msg::Kind::Commit || m.kind == msg::Kind::SyncRep);
        });
        REQUIRE_MESSAGE(s.cl().submit(1003, 1004, 1, false).status == msg::kStatusSuccess, s.out.str());
        s.wait_held(1, 2s);

        // The leader has executed the transfer and can prove it still leads.
        const auto lin = s.cl().submit_at(1004, 0, 0, true, msg::kLinearizable);
        REQUIRE_MESSAGE(lin.status == msg::kStatusReadOK,
                        "linearizable read of 1004 = " << lin.status << "\n" << s.out.str());
        CHECK_MESSAGE(lin.balance == 11, "linearizable read of 1004 = " << lin.balance << ", want 11\n"
                                                                       << s.out.str());
        CHECK_MESSAGE(lin.from == lead,
                      "a linearizable read must come from the leader " << lead << ", came from " << lin.from);

        // The lagging replicas answer sequential reads out of their own state,
        // and their own state is one entry behind.  The client picks a replica
        // round robin, so a handful of reads is enough to reach one of them.
        int seen_stale = 0;
        int seen_fresh = 0;
        for (int i = 0; i < 6; ++i) {
            const auto r = s.cl().submit_at(1004, 0, 0, true, msg::kSequential);
            REQUIRE_MESSAGE(r.status == msg::kStatusReadOK,
                            "sequential read " << i << " = " << r.status << "\n" << s.out.str());
            if (lagging(r.from)) {
                CHECK_MESSAGE(r.balance == 10, "sequential read from the lagging "
                                                   << r.from << " = " << r.balance
                                                   << ", want the stale 10\n"
                                                   << s.out.str());
                ++seen_stale;
            } else {
                CHECK_MESSAGE(r.balance == 11,
                              "sequential read from the leader " << r.from << " = " << r.balance);
                ++seen_fresh;
            }
        }
        REQUIRE_MESSAGE(seen_stale > 0, "no sequential read was served by a lagging replica\n" << s.out.str());
        CHECK_MESSAGE(seen_fresh > 0, "no sequential read was served by the leader; "
                                      "the round robin is not rotating");

        // Once the replicas are allowed to catch up the difference disappears,
        // and nothing was lost on the way.
        s.restore();
        s.wait_balance(1004, 11, 4s, {"n1", "n2", "n3"});
        s.check_invariants();
    }

    // What "eventual" buys and what it costs.  Every ACCEPTED is held back, so
    // the entry cannot reach a quorum at all; the client is nonetheless
    // answered "accepted", and at that moment not one balance in the cluster
    // has changed.  When the messages are let through the leader's
    // retransmission carries the entry to a quorum, it executes, and a later
    // read observes the outcome the client was never told.
    TEST_CASE("an eventual write is acknowledged before it commits")
    {
        Levels s;
        s.warm_up({{1001, 1002}});
        const std::string lead = s.wait_leader(4s, {"n1", "n2", "n3"});

        s.hold([&lead](const std::string& to, const msg::Message& m) {
            return to == lead && m.kind == msg::Kind::Accepted;
        });
        const auto r = s.cl().submit_at(1003, 1004, 1, false, msg::kEventual);
        REQUIRE_MESSAGE(r.status == msg::kStatusAccepted,
                        "an eventual transfer = " << r.status << ", want accepted\n" << s.out.str());
        // The leader holds one vote of the two it needs, so nothing can have
        // executed anywhere: the reply really did overtake consensus.
        s.want_balance(1003, 10, {"n1", "n2", "n3"});
        s.want_balance(1004, 10, {"n1", "n2", "n3"});

        s.wait_held(1, 2s);
        s.restore();

        s.wait_balance(1003, 9, 4s, {"n1", "n2", "n3"});
        const auto read = s.cl().submit_at(1003, 0, 0, true, msg::kLinearizable);
        CHECK_MESSAGE(read.status == msg::kStatusReadOK, s.out.str());
        CHECK_MESSAGE(read.balance == 9, "the read after the eventual write = " << read.balance
                                                                               << ", want 9\n"
                                                                               << s.out.str());
        s.check_invariants();
    }

    // The reporting half: the client only ever saw "accepted", so the driver
    // has to go and ask the replicas what actually became of the transfer once
    // the set has settled.
    TEST_CASE("the set report names the outcome of an eventual write")
    {
        Levels s;
        testcase::Set set;
        set.number = 99;
        set.cmds.push_back(testcase::Cmd{testcase::Op::Transfer, 1001, 1002, 1, "", "", msg::kEventual});
        set.cmds.push_back(testcase::Cmd{testcase::Op::Transfer, 1003, 1004, 99, "", "", msg::kEventual});
        s.out.str("");
        auto r = s.p->driver->run_set(set);
        REQUIRE_MESSAGE(r.has_value(), s.out.str());

        for (std::size_t i = 0; i < r->results.size(); ++i) {
            REQUIRE_MESSAGE(r->results[i].status == msg::kStatusAccepted,
                            "eventual transfer " << i << " = " << r->results[i].status << "\n"
                                                 << s.out.str());
        }
        // The first transfer had the money, the second did not.
        CHECK(r->final[r->results[0].txn.id] == msg::kStatusSuccess);
        CHECK(r->final[r->results[1].txn.id] == msg::kStatusFailed);

        const std::string out = s.out.str();
        for (const char* want : {"(1001, 1002, 1, eventual)", "-> accepted", "-> success",
                                 "2 accepted (1 failed, 1 success)"}) {
            CHECK_MESSAGE(contains(out, want), "the set report does not mention " << want << "\n" << out);
        }
        s.want_balance(1001, 9, {"n1", "n2", "n3"});
        s.want_balance(1003, 10, {"n1", "n2", "n3"});
        s.check_invariants();
    }

    // The same mixed workload three times, once per level; each run has to
    // report itself correctly and leave the money where it was.
    TEST_CASE("the benchmark runs at every consistency level")
    {
        for (const char* lvl : {msg::kLinearizable, msg::kSequential, msg::kEventual}) {
            CAPTURE(lvl);
            Levels s;
            driver::BenchParams p;
            p.n = 300;
            p.read_pct = 30;
            p.cross_pct = 20;
            p.skew = 0.5;
            p.window = 16;
            p.seed = 7;
            p.level = lvl;
            s.p->driver->benchmark(p);
            const std::string out = s.out.str();
            for (const std::string& want : {std::string("consistency=") + lvl, std::string("throughput"),
                                            std::string("latency mean")}) {
                CHECK_MESSAGE(contains(out, want),
                              "the " << lvl << " benchmark report is missing " << want << "\n" << out);
            }
            const bool early = contains(out, "accepted before consensus");
            if (std::string(lvl) == msg::kEventual) {
                CHECK_MESSAGE(early, "the eventual benchmark should report its accepted writes\n" << out);
            } else {
                CHECK_MESSAGE(!early, "only eventual writes are accepted early, " << lvl
                                                                                 << " reported some\n"
                                                                                 << out);
            }
            s.check_invariants();
        }
    }

    // The line between the specification's read and the one the bonus adds.
    //
    // The leader is cut off from everything its followers would send it -- no
    // PROMISE, no ACCEPTED, no HEARTBEAT-ACK -- so its lease lapses while it
    // still believes it leads and while its own database is perfectly intact.
    // A read that names no level is answered from that database, which is what
    // the specification asks for and what set 2 of testcases.csv depends on.  A
    // read that asks for linearizable is not answered at all, because with no
    // quorum the leader cannot know whether a newer leader has moved the record
    // on.
    TEST_CASE("only an explicitly linearizable read needs the leadership lease")
    {
        Levels s;
        s.warm_up({{1001, 1002}});
        const std::string lead = s.wait_leader(4s, {"n1", "n2", "n3"});

        s.hold([&lead](const std::string& to, const msg::Message& m) {
            return to == lead && m.from != client::kEndpoint;
        });
        // One heartbeat period of silence is all the lease has.
        std::this_thread::sleep_for(4 * test::fast_timers().heartbeat);

        const auto plain = s.cl().submit(1002, 0, 0, true);
        REQUIRE_MESSAGE(plain.status == msg::kStatusReadOK,
                        "a read that names no level = " << plain.status << "\n" << s.out.str());
        CHECK(plain.balance == 11);
        CHECK_MESSAGE(plain.from == lead, "the specification's read is served by the leader "
                                              << lead << ", came from " << plain.from);

        const auto lin = s.cl().submit_at(1002, 0, 0, true, msg::kLinearizable);
        CHECK_MESSAGE(!lin.replied, "a linearizable read from a leader with no quorum was answered "
                                        << lin.status << "/" << lin.balance << "\n"
                                        << s.out.str());
        s.restore();
    }

    // The fallback the supplied test files rely on: they carry no level at all,
    // so whatever the driver was configured with is what they run at.
    TEST_CASE("the default consistency level applies to rows that name none")
    {
        testcase::Cmd plain;
        plain.op = testcase::Op::Transfer;
        testcase::Cmd named = plain;
        named.level = msg::kSequential;
        {
            Levels s(msg::kEventual);
            CHECK(s.p->driver->level_of(plain) == msg::kEventual);
            CHECK(s.p->driver->level_of(named) == msg::kSequential);
        }
        {
            Levels s; // no --default-consistency
            CHECK(s.p->driver->level_of(plain) == msg::kUnspecified);
            CHECK(s.p->driver->level_of(named) == msg::kSequential);
        }
    }
}
