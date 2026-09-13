#include "doctest.h"

#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "driver/inproc.hpp"
#include "helpers.hpp"

// R(ni) does more than let a replica catch up: it gives a cluster that lost
// its majority the quorum it needs to decide the instance that was left
// pending, which is what releases the locks that instance holds.  These two
// tests are the intra-shard and the cross-shard version of that story.
namespace {

struct Recovery {
    test::TempDir dir;
    std::ostringstream out;
    std::unique_ptr<driver::InProc> p;

    Recovery()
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

    ~Recovery()
    {
        if (p) {
            p->close();
        }
    }

    void fail_nodes(const std::vector<std::string>& ids)
    {
        for (const auto& id : ids) {
            msg::Message m;
            m.kind = msg::Kind::AdminFail;
            REQUIRE(p->client->admin(id, m).has_value());
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }

    void recover_node(const std::string& id)
    {
        msg::Message m;
        m.kind = msg::Kind::AdminRecover;
        REQUIRE(p->client->admin(id, m).has_value());
    }

    std::map<std::string, std::vector<int>> held_locks()
    {
        std::map<std::string, std::vector<int>> out_locks;
        for (const auto& n : p->client->all_nodes()) {
            if (auto l = p->locks(n); !l.empty()) {
                out_locks[n] = l;
            }
        }
        return out_locks;
    }

    void wait_locks_released(std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        for (;;) {
            if (held_locks().empty()) {
                return;
            }
            if (std::chrono::steady_clock::now() > deadline) {
                FAIL("locks are still held after the recovery\n" << out.str());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }

    void want_balance(int item, std::int64_t want, const std::vector<std::string>& nodes)
    {
        for (const auto& n : nodes) {
            const auto got = p->balance(n, item);
            REQUIRE(got.has_value());
            CHECK_MESSAGE(*got == want, n << ": item " << item << " = " << *got << ", want " << want);
        }
    }
};

} // namespace

TEST_SUITE("system")
{
    // The intra-shard case of testcases.csv set 2: c1 is reduced to a single
    // replica, so the leader locks both records, proposes, and never reaches a
    // quorum.  Reconnecting one replica must let the retransmitted ACCEPT
    // commit the pending instance, so the transfer executes and both locks are
    // released without a flush.
    TEST_CASE("locks are released when a cluster regains its majority")
    {
        Recovery r;
        auto& cl = *r.p->client;
        // The first request of the set elects n1, exactly as a test set does.
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess);
        r.fail_nodes({"n2", "n3"}); // c1 is down to n1: no majority

        const auto stalled = cl.submit(1005, 1006, 1, false);
        CHECK_MESSAGE(!stalled.replied, "a cluster without a majority must not answer\n" << r.out.str());
        CHECK_MESSAGE(r.held_locks()["n1"].size() == 2,
                      "n1 should hold the locks of the stalled transfer\n" << r.out.str());

        r.recover_node("n3");
        r.wait_locks_released(std::chrono::seconds(4));

        // The pending instance committed and executed on both replicas.
        r.want_balance(1005, 9, {"n1", "n3"});
        r.want_balance(1006, 11, {"n1", "n3"});

        // And the records are usable again in the same set.
        CHECK_MESSAGE(cl.submit(1005, 1007, 1, false).status == msg::kStatusSuccess, r.out.str());
        r.want_balance(1005, 8, {"n1", "n3"});
        CHECK(r.p->driver->verify());
    }

    // The same story on the two-phase commit path: the participant cluster
    // loses its majority, so its leader holds the receiver's lock on a prepare
    // entry that cannot commit, long after the coordinator has timed out and
    // decided to abort.  Reconnecting one replica must commit the prepare
    // entry, let the deferred abort decision run, and release the lock.
    TEST_CASE("cross-shard locks are released when a cluster regains its majority")
    {
        Recovery r;
        auto& cl = *r.p->client;
        REQUIRE(cl.submit(1001, 1002, 1, false).status == msg::kStatusSuccess);
        REQUIRE(cl.submit(3001, 3002, 1, false).status == msg::kStatusSuccess);
        r.fail_nodes({"n5", "n6"}); // c2, the participant cluster, has no majority

        const auto blocked = cl.submit(1005, 3005, 1, false);
        CHECK_MESSAGE(blocked.status != msg::kStatusSuccess,
                      "(1005,3005,1) must not commit: c2 cannot prepare\n" << r.out.str());
        CHECK_MESSAGE(!r.held_locks()["n4"].empty(),
                      "n4 should hold the receiver's lock\n" << r.out.str());

        r.recover_node("n6");
        r.wait_locks_released(std::chrono::seconds(4));

        // The abort was applied through the WAL, so the credit is undone.
        r.want_balance(1005, 10, {"n1", "n2"});
        r.want_balance(3005, 10, {"n4", "n6"});

        CHECK_MESSAGE(cl.submit(1005, 3005, 1, false).status == msg::kStatusSuccess, r.out.str());
        r.want_balance(1005, 9, {"n1", "n2"});
        r.want_balance(3005, 11, {"n4", "n6"});
        CHECK(r.p->driver->verify());
    }
}
