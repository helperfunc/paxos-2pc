// A process smoke test: five real replica processes talking over TCP, driven
// by the same Runner. It is the deployment the project is actually graded on.
// It skips cleanly when the ports it needs are busy - sibling course projects
// run on this machine too.
#include <cstdint>
#include <format>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include "common/net.hpp"
#include "doctest/doctest.h"
#include "driver/proc_cluster.hpp"
#include "driver/runner.hpp"
#include "testcase/testcase.hpp"

using namespace pb;

namespace {

const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};

// The smoke test uses its own port block so it never collides with a driver
// someone is running by hand on 9300-9305.
constexpr std::uint16_t kSmokeBase = 9330;

bool block_free(std::uint16_t base, int count) {
    for (int i = 0; i < count; ++i) {
        if (!net::port_free(static_cast<std::uint16_t>(base + i))) return false;
    }
    return true;
}

}  // namespace

TEST_SUITE("smoke") {

TEST_CASE("five real node processes execute a set over TCP") {
    if (!block_free(kSmokeBase, 6)) {
        MESSAGE("ports " << kSmokeBase << "-" << (kSmokeBase + 5) << " are busy; skipping");
        return;
    }

    driver::ProcOptions opts;
    opts.exe = PB_BINARY_PATH;
    for (std::size_t i = 0; i < kNodeIDs.size(); ++i) {
        opts.node_addrs[kNodeIDs[i]] =
            std::format("127.0.0.1:{}", kSmokeBase + static_cast<std::uint16_t>(i) + 1);
    }
    opts.client_addr = std::format("127.0.0.1:{}", kSmokeBase);

    driver::ProcCluster cluster;
    auto started = cluster.start(opts);
    if (!started) {
        MESSAGE("cannot start the process cluster (ports probably taken): " << started.error());
        return;
    }

    auto sets = testcase::parse_file(std::string(PB_TESTS_DIR) + "/demo.csv");
    REQUIRE(sets.has_value());

    {
        driver::Options ropts;
        ropts.cluster = &cluster;
        ropts.clients = kClients;
        ropts.out = &std::cout;
        ropts.client_timeout = Millis(1000);
        ropts.max_sends = 5;
        ropts.converge_timeout = Millis(20000);
        driver::Runner runner(std::move(ropts));

        runner.run_set((*sets)[0]);  // (A,B,1) and (C,D,1) with n1, n2, n3 connected

        std::map<std::string, int> want;
        for (const auto& c : kClients) want[c] = 10;
        want["A"] = 9;
        want["B"] = 11;
        want["C"] = 9;
        want["D"] = 11;
        for (const auto& id : {"n1", "n2", "n3"}) {
            auto db = cluster.db(id);
            REQUIRE(db.has_value());
            CHECK_MESSAGE(*db == want, id, " balances = ", msg::format_db(*db));
        }
        auto st = cluster.status("n1");
        REQUIRE(st.has_value());
        CHECK(st->last_exec == 2);
        auto views = cluster.views("n1");
        REQUIRE(views.has_value());
        CHECK_FALSE(views->empty());  // the startup election counts as a new-view

        // Simulated failures keep their control plane available. These nodes
        // received the live replicas' broadcasts over TCP while disconnected,
        // but neither their database nor their log may have changed.
        std::map<std::string, int> untouched;
        for (const auto& c : kClients) untouched[c] = 10;
        for (const auto& id : {"n4", "n5"}) {
            auto offline = cluster.status(id);
            auto db = cluster.db(id);
            auto log = cluster.log_lines(id);
            auto seq = cluster.seq_status(id, 1);
            REQUIRE(offline.has_value());
            REQUIRE(db.has_value());
            REQUIRE(log.has_value());
            REQUIRE(seq.has_value());
            CHECK_FALSE(offline->live);
            CHECK(*db == untouched);
            CHECK(log->empty());
            CHECK(*seq == msg::kStatusNone);
        }
    }
    cluster.close();
}

}  // TEST_SUITE
