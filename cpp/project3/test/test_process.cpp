#include "doctest.h"

#include <chrono>
#include <filesystem>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "common/net.hpp"
#include "common/proc.hpp"
#include "driver/driver.hpp"
#include "helpers.hpp"
#include "msg/msg.hpp"
#include "testcase/testcase.hpp"
#include "transport/transport.hpp"

// The end-to-end smoke test: nine replica processes of the real binary,
// talking over loopback TCP, driven by the real client and driver.  It skips
// cleanly when the ports are busy or the binary has not been built, so it can
// run beside a live deployment.
namespace {

// A port range of its own, distinct from the 9500-9525 a real run uses.
constexpr int kBase = 9541;
constexpr int kClientPort = 9540;

std::string addr_of(int port) { return "127.0.0.1:" + std::to_string(port); }

} // namespace

TEST_SUITE("process")
{
    TEST_CASE("nine replica processes over loopback TCP run a test set")
    {
        const std::filesystem::path exe =
            std::filesystem::path(SHARDBANK_BINARY_DIR) / "shardbank_cpp.exe";
        if (!std::filesystem::exists(exe)) {
            MESSAGE("skipping: " << exe.string() << " has not been built");
            return;
        }
        constexpr int clusters = 3;
        constexpr int per_cluster = 3;
        constexpr int total = clusters * per_cluster;

        std::map<std::string, std::string> addrs;
        addrs[client::kEndpoint] = addr_of(kClientPort);
        for (int i = 1; i <= total; ++i) {
            addrs[msg::node_id(i)] = addr_of(kBase + i - 1);
        }
        for (const auto& [id, a] : addrs) {
            if (!common::net::port_free(a)) {
                MESSAGE("skipping: " << a << " (" << id << ") is in use");
                return;
            }
        }

        std::string peers;
        for (int i = 1; i <= total; ++i) {
            const std::string id = msg::node_id(i);
            if (!peers.empty()) {
                peers += ",";
            }
            peers += id + "=" + addrs.at(id);
        }

        test::TempDir dir;
        common::ProcessGroup fleet;
        for (int i = 1; i <= total; ++i) {
            const std::string id = msg::node_id(i);
            const std::vector<std::string> args{"node",
                                                "--id", id,
                                                "--clusters", std::to_string(clusters),
                                                "--per-cluster", std::to_string(per_cluster),
                                                "--items", "9000",
                                                "--listen", addrs.at(id),
                                                "--peers", peers,
                                                "--client", addrs.at(client::kEndpoint),
                                                "--data", dir.str()};
            auto ok = fleet.spawn(exe.string(), args);
            REQUIRE_MESSAGE(ok.has_value(), ok.error_or(std::string{}));
        }

        msg::Config cfg;
        cfg.clusters = clusters;
        cfg.per_cluster = per_cluster;
        cfg.items = 9000;
        cfg.start = 10;
        client::Options co;
        co.config = cfg;
        co.retries = 4;
        co.timeout = std::chrono::milliseconds(700);
        co.retry_locked = 8;
        client::Client cl(co);
        auto tr = transport::Tcp::create(client::kEndpoint, addrs.at(client::kEndpoint), addrs,
                                         [&cl](msg::Message&& m) { cl.deliver(std::move(m)); });
        REQUIRE(tr.has_value());
        cl.set_transport(tr->get());
        cl.start();

        std::ostringstream out;
        driver::Options dopts;
        dopts.cl = &cl;
        dopts.out = &out;
        dopts.window = 8;
        driver::Driver d(dopts);

        auto ready = d.wait_ready(std::chrono::seconds(20));
        REQUIRE_MESSAGE(ready.has_value(), out.str());

        auto sets = testcase::load(test::data_file("testcases.csv"));
        REQUIRE(sets.has_value());
        testcase::Set set1;
        testcase::Set set5;
        for (const auto& s : *sets) {
            if (s.number == 1) {
                set1 = s;
            } else if (s.number == 5) {
                set5 = s;
            }
        }

        auto r1 = d.run_set(set1);
        REQUIRE_MESSAGE(r1.has_value(), out.str());
        struct Want {
            const char* node;
            int item;
            std::int64_t balance;
        };
        for (const Want& w : {Want{"n1", 1001, 9}, Want{"n3", 1002, 11}, Want{"n6", 3002, 11},
                              Want{"n9", 6001, 9}}) {
            msg::Message q;
            q.kind = msg::Kind::AdminPrintBalance;
            q.items = {w.item};
            auto rep = cl.admin(w.node, std::move(q));
            REQUIRE_MESSAGE(rep.has_value(), w.node);
            CHECK_MESSAGE(rep->balance == w.balance, w.node << ": item " << w.item << " = "
                                                            << rep->balance << "\n"
                                                            << out.str());
        }
        CHECK_MESSAGE(d.verify(), out.str());

        // A cross-shard set with only two of three replicas connected.
        auto r5 = d.run_set(set5);
        REQUIRE_MESSAGE(r5.has_value(), out.str());
        CHECK_MESSAGE(d.verify(), out.str());

        // Shut the processes down before the transport, otherwise the reader
        // threads would still be blocked on live peers.
        fleet.kill_all();
        cl.stop();
        (*tr)->close();
    }
}
