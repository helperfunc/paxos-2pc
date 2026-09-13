#include "doctest.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/net.hpp"
#include "driver/driver.hpp"
#include "transport/transport.hpp"

namespace {

// Inbox collects the messages delivered to one endpoint.
class Inbox {
public:
    void push(msg::Message&& m)
    {
        {
            std::lock_guard<std::mutex> lock(mu_);
            got_.push_back(std::move(m));
        }
        cv_.notify_all();
    }

    bool wait_for(std::size_t n, std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, timeout, [&] { return got_.size() >= n; });
    }

    std::vector<msg::Message> take()
    {
        std::lock_guard<std::mutex> lock(mu_);
        return got_;
    }

    std::size_t size()
    {
        std::lock_guard<std::mutex> lock(mu_);
        return got_.size();
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::vector<msg::Message> got_;
};

msg::Message request(const std::string& id)
{
    msg::Message m;
    m.kind = msg::Kind::Request;
    m.txn.id = id;
    return m;
}

} // namespace

TEST_SUITE("unit")
{
    TEST_CASE("transport: the in-memory network delivers and can drop a node")
    {
        transport::MemNet net;
        Inbox a;
        Inbox b;
        auto ta = transport::Mem::create(net, "n1", [&a](msg::Message&& m) { a.push(std::move(m)); });
        auto tb = transport::Mem::create(net, "n2", [&b](msg::Message&& m) { b.push(std::move(m)); });
        REQUIRE(ta.has_value());
        REQUIRE(tb.has_value());

        (*ta)->send("n2", request("one"));
        CHECK(b.wait_for(1, std::chrono::seconds(1)));
        CHECK(b.take().front().txn.id == "one");

        // A duplicate endpoint is refused.
        auto dup = transport::Mem::create(net, "n1", [](msg::Message&&) {});
        CHECK_FALSE(dup.has_value());

        // A dropped endpoint receives nothing and sends nothing.
        net.set_drop("n2", true);
        (*ta)->send("n2", request("two"));
        (*tb)->send("n1", request("three"));
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        CHECK(b.size() == 1);
        CHECK(a.size() == 0);

        net.set_drop("n2", false);
        (*ta)->send("n2", request("four"));
        CHECK(b.wait_for(2, std::chrono::seconds(1)));

        // Sending to an unknown endpoint is a no-op.
        (*ta)->send("n9", request("five"));

        (*ta)->close();
        (*tb)->close();
    }

    TEST_CASE("transport: loopback TCP carries framed messages both ways")
    {
        // Ports outside the range a real run uses, so a running deployment
        // does not make this test fail.
        const std::string addr_a = "127.0.0.1:9581";
        const std::string addr_b = "127.0.0.1:9582";
        if (!common::net::port_free(addr_a) || !common::net::port_free(addr_b)) {
            MESSAGE("skipping: the loopback ports are in use");
            return;
        }
        const std::map<std::string, std::string> addrs{{"a", addr_a}, {"b", addr_b}};
        Inbox a;
        Inbox b;
        auto ta = transport::Tcp::create("a", addr_a, addrs, [&a](msg::Message&& m) { a.push(std::move(m)); });
        auto tb = transport::Tcp::create("b", addr_b, addrs, [&b](msg::Message&& m) { b.push(std::move(m)); });
        REQUIRE(ta.has_value());
        REQUIRE(tb.has_value());
        CHECK((*ta)->addr() == addr_a);

        for (int i = 0; i < 50; ++i) {
            // The transport is a dumb pipe: the sender fills in `from`, as the
            // replica does before every send.
            auto m = request("m" + std::to_string(i));
            m.from = "a";
            (*ta)->send("b", std::move(m));
        }
        CHECK(b.wait_for(50, std::chrono::seconds(5)));
        const auto got = b.take();
        REQUIRE(got.size() >= 50);
        // FIFO order per directed pair is preserved.
        for (int i = 0; i < 50; ++i) {
            CHECK(got[static_cast<std::size_t>(i)].txn.id == "m" + std::to_string(i));
            CHECK(got[static_cast<std::size_t>(i)].from == "a");
        }

        (*tb)->send("a", request("back"));
        CHECK(a.wait_for(1, std::chrono::seconds(5)));

        (*ta)->close();
        (*tb)->close();
    }

    TEST_CASE("transport: sending to an unreachable peer never blocks")
    {
        const std::string addr = "127.0.0.1:9583";
        if (!common::net::port_free(addr)) {
            MESSAGE("skipping: the loopback port is in use");
            return;
        }
        // 9584 has nobody listening; the writer thread keeps retrying while
        // send() returns immediately.
        const std::map<std::string, std::string> addrs{{"a", addr}, {"ghost", "127.0.0.1:9584"}};
        auto t = transport::Tcp::create("a", addr, addrs, [](msg::Message&&) {});
        REQUIRE(t.has_value());
        const auto start = std::chrono::steady_clock::now();
        for (int i = 0; i < 100; ++i) {
            (*t)->send("ghost", request("x"));
        }
        CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(1));
        (*t)->close();
    }

    TEST_CASE("driver: the endpoint directory uses the project's port range")
    {
        const auto a = driver::addrs(25);
        CHECK(a.at("n1") == "127.0.0.1:9501");
        CHECK(a.at("n25") == "127.0.0.1:9525");
        CHECK(a.at("client") == "127.0.0.1:9500");
    }
}
