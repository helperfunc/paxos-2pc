#include "doctest.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"

// A replica can accept an entry and then lose the leader's COMMIT for it: the
// network dropped the message, or the replica was disconnected between the two.
// Nothing else in the set has to go wrong for that replica to be stranded --
// the instance stays accepted-but-uncommitted, so execution stalls at it, the
// locks it holds are never released, and the balances drift away from the
// leader's.  These tests hold one COMMIT back and then let nothing but the
// leader's heartbeat flow, which is the thinnest traffic a live cluster ever
// produces, and require the replica to catch up anyway.
namespace {

using namespace std::chrono_literals;

struct Catchup {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    Catchup()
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
        o.timeout = std::chrono::milliseconds(400);
        o.retry_locked = 8;
        auto made = driver::InProc::create(o);
        REQUIRE(made.has_value());
        p = std::move(*made);
        std::map<std::string, bool> live;
        for (const auto& n : p->client->all_nodes()) {
            live[n] = true;
        }
        REQUIRE(p->driver->flush(live).has_value());
    }

    ~Catchup()
    {
        if (p) {
            p->net.set_filter(nullptr);
            p->close();
        }
    }

    // swallow installs a filter that silently discards every message matching
    // want.  The messages are gone for good: only the protocol's own catch-up
    // may repair the damage.
    void swallow(std::function<bool(const std::string&, const msg::Message&)> want)
    {
        p->net.set_filter([want = std::move(want)](const std::string& to, const msg::Message& m) {
            return !want(to, m);
        });
    }

    void restore() { p->net.set_filter(nullptr); }

    void admin(const std::string& id, msg::Kind kind)
    {
        msg::Message m;
        m.kind = kind;
        REQUIRE(p->client->admin(id, m).has_value());
    }

    // settle polls cond until it holds or the deadline passes; every assertion
    // below is bounded this way because catching up is asynchronous.
    bool settle(const std::function<bool()>& cond, std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            if (cond()) {
                return true;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(10ms);
        }
    }

    bool holds(const std::string& node_id, int item, std::int64_t want)
    {
        const auto got = p->balance(node_id, item);
        return got.has_value() && *got == want;
    }

    // executed reports how far the replica's log has run; a replica that is
    // caught up is exactly as far along as its leader.
    int executed(const std::string& node_id)
    {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        auto r = p->client->admin(node_id, std::move(m));
        return r ? r->seq : -1;
    }

    bool level(const std::string& follower, const std::string& leader)
    {
        return executed(follower) == executed(leader);
    }

    std::string status(const std::string& node_id)
    {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        auto r = p->client->admin(node_id, std::move(m));
        return r ? r->text : "<no reply>";
    }
};

// once returns a predicate that is true for the first matching message only.
std::function<bool(const std::string&, const msg::Message&)> once(
    std::function<bool(const std::string&, const msg::Message&)> want)
{
    auto taken = std::make_shared<std::atomic<bool>>(false);
    return [want = std::move(want), taken](const std::string& to, const msg::Message& m) {
        return want(to, m) && !taken->exchange(true);
    };
}

} // namespace

TEST_SUITE("system")
{
    // The intra-shard case: n3 accepts the transfer's entry and never sees the
    // COMMIT.  The leader answered the client, so nothing else will ever be
    // proposed; only the heartbeat can tell n3 that it is behind.
    TEST_CASE("a follower that misses a COMMIT catches up from the heartbeat")
    {
        Catchup c;
        auto& cl = *c.p->client;
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess); // elects n1

        c.swallow(once([](const std::string& to, const msg::Message& m) {
            return to == "n3" && m.kind == msg::Kind::Commit;
        }));
        REQUIRE(cl.submit(1005, 1006, 1, false).status == msg::kStatusSuccess);
        c.restore();

        CHECK_MESSAGE(c.settle([&] { return c.holds("n3", 1005, 9) && c.holds("n3", 1006, 11); }, 3s),
                      "n3 did not execute the entry: " << c.status("n3") << "\n"
                                                       << c.out.str());
        CHECK_MESSAGE(c.level("n3", "n1"), "n3 is still behind n1: " << c.status("n3"));
        CHECK(c.p->locks("n3").empty());
        CHECK(c.p->driver->verify());
    }

    // The cross-shard prepare round on a participant follower: n6 accepts the P
    // entry, misses its COMMIT, and then receives the second-round entry it can
    // never execute because the prepare in front of it never ran.
    TEST_CASE("a participant follower that misses the prepare COMMIT catches up")
    {
        Catchup c;
        auto& cl = *c.p->client;
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess); // elects n1
        REQUIRE(cl.submit(3001, 3002, 1, false).status == msg::kStatusSuccess); // elects n4

        c.swallow(once([](const std::string& to, const msg::Message& m) {
            return to == "n6" && m.kind == msg::Kind::Commit && !m.second;
        }));
        REQUIRE(cl.submit(1005, 3005, 1, false).status == msg::kStatusSuccess);
        c.restore();

        CHECK_MESSAGE(c.settle([&] { return c.holds("n6", 3005, 11) && c.p->locks("n6").empty(); }, 3s),
                      "n6 did not execute the cross-shard transfer: " << c.status("n6") << "\n"
                                                                      << c.out.str());
        CHECK_MESSAGE(c.level("n6", "n4"), "n6 is still behind n4: " << c.status("n6"));
        CHECK(c.p->driver->verify());
    }

    // The second consensus round on a coordinator follower: n3 executed the
    // prepare entry, so it is exactly as far along the sequence as its leader
    // and the commit point alone proves nothing.  What it is missing is the
    // decision that ends the transaction and drops the sender's lock.
    TEST_CASE("a follower that misses the commit-round COMMIT catches up")
    {
        Catchup c;
        auto& cl = *c.p->client;
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess);
        REQUIRE(cl.submit(3001, 3002, 1, false).status == msg::kStatusSuccess);

        c.swallow(once([](const std::string& to, const msg::Message& m) {
            return to == "n3" && m.kind == msg::Kind::Commit && m.second;
        }));
        REQUIRE(cl.submit(1005, 3005, 1, false).status == msg::kStatusSuccess);
        c.restore();

        CHECK_MESSAGE(c.settle([&] { return c.p->locks("n3").empty(); }, 3s),
                      "n3 still holds the sender's lock after the decision: " << c.status("n3") << "\n"
                                                                             << c.out.str());
        CHECK_MESSAGE(c.settle([&] { return c.holds("n3", 1005, 9); }, 3s),
                      "n3 has the wrong balance for 1005: " << c.status("n3") << "\n"
                                                            << c.out.str());
        CHECK(c.p->driver->verify());
    }

    // F(ni) then R(ni) in the middle of a set, with the recovery SYNC lost as
    // well: the replica has the entry, so nothing about its highest sequence
    // number looks wrong, and the one pull recovery issues never arrived.  The
    // heartbeat has to be enough to make it ask again.
    TEST_CASE("a recovered follower whose SYNC was lost catches up from the heartbeat")
    {
        Catchup c;
        auto& cl = *c.p->client;
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess);

        c.swallow([](const std::string& to, const msg::Message& m) {
            return (to == "n3" && m.kind == msg::Kind::Commit)
                   || (m.from == "n3" && m.kind == msg::Kind::Sync);
        });
        REQUIRE(cl.submit(1005, 1006, 1, false).status == msg::kStatusSuccess);
        c.admin("n3", msg::Kind::AdminFail);
        std::this_thread::sleep_for(100ms);
        c.admin("n3", msg::Kind::AdminRecover); // this SYNC is swallowed
        std::this_thread::sleep_for(100ms);
        c.restore();

        CHECK_MESSAGE(c.settle([&] { return c.holds("n3", 1005, 9) && c.holds("n3", 1006, 11); }, 3s),
                      "n3 did not catch up after recovery: " << c.status("n3") << "\n"
                                                             << c.out.str());
        CHECK_MESSAGE(c.level("n3", "n1"), "n3 is still behind n1: " << c.status("n3"));
        CHECK(c.p->locks("n3").empty());
        CHECK(c.p->driver->verify());
    }
}
