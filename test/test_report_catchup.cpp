#include "doctest.h"

#include <atomic>
#include <sstream>

#include "driver/inproc.hpp"
#include "helpers.hpp"

TEST_SUITE("system")
{
    TEST_CASE("the set report waits for an active replica that missed the prepare round")
    {
        for (const bool failed : {false, true}) {
            CAPTURE(failed);
            test::TempDir dir;
            std::ostringstream out;
            driver::InProcOptions o;
            o.clusters = 3;
            o.per_cluster = 3;
            o.items = 30;
            o.dir = dir.str();
            o.out = &out;
            o.serial = true;
            o.timers = test::fast_timers();
            // Keep leadership stable while the two 100 ms status polls hold
            // back heartbeats; this schedule exercises SYNC, not an election.
            o.timers.election = std::chrono::seconds(2);
            o.timeout = std::chrono::milliseconds(400);
            auto made = driver::InProc::create(o);
            REQUIRE(made.has_value());
            auto p = std::move(*made);
            std::atomic<int> dropped{0};
            std::atomic<int> stale_statuses{0};
            std::atomic<int> syncs{0};
            p->net.set_filter([&](const std::string& to, const msg::Message& m) {
                if (to == "n5" && (m.kind == msg::Kind::Accept || m.kind == msg::Kind::Commit)) {
                    // Lose P and its decision: a delivered C/A COMMIT would
                    // itself advertise the prefix and trigger catchup.
                    ++dropped;
                    return false;
                }
                if (m.from == "n5" && m.kind == msg::Kind::AdminReply
                    && (m.status == "ready" || m.status == "busy")
                    && m.seq == 0 && dropped.load() > 0) {
                    ++stale_statuses;
                }
                // Release heartbeats only after two status polls recorded the
                // missing prefix. An old lock-only settle returns after one
                // poll and captures the stale PrintDB before its later totals
                // poll can release this traffic.
                if (to == "n5" && m.kind == msg::Kind::Heartbeat && stale_statuses.load() < 2) {
                    return false;
                }
                if (m.from == "n5" && m.kind == msg::Kind::Sync) {
                    ++syncs;
                }
                return true;
            });
            testcase::Set set;
            set.number = 90;
            if (failed) {
                set.live = {"n1", "n2", "n3", "n4", "n6", "n7", "n8", "n9"};
            }
            testcase::Cmd transfer;
            transfer.op = testcase::Op::Transfer;
            transfer.sender = 1;
            transfer.receiver = 11;
            transfer.amount = 1;
            set.cmds = {transfer};
            const auto result = p->driver->run_set(set);
            REQUIRE_MESSAGE(result.has_value(), out.str());
            p->driver->print_all();
            INFO(out.str());
            REQUIRE(result->results.size() == 1);
            CHECK(result->results.front().status == msg::kStatusSuccess);
            if (failed) {
                CHECK(out.str().find("  n5: 11: unchanged") != std::string::npos);
                CHECK(p->balance("n5", 11) == 10);
                CHECK(syncs.load() == 0);
            } else {
                CHECK(dropped.load() >= 2);
                CHECK(stale_statuses.load() >= 2);
                CHECK(syncs.load() > 0);
                CHECK(out.str().find("  n5: 11: 11") != std::string::npos);
                CHECK(p->balance("n5", 11) == 11);
            }
            CHECK(out.str().find("active replicas still behind") == std::string::npos);
            p->net.set_filter(nullptr);
            p->close();
        }
    }
}
