// Client-hub tests: the per-client leader hint, the backup redirect, and the
// bounded retry that makes a no-quorum set terminate instead of hanging.
#include <condition_variable>
#include <mutex>
#include <vector>

#include "client/client.hpp"
#include "doctest/doctest.h"

using namespace pb;

namespace {

// Recorder captures every transmission the hub makes.
struct Recorder {
    struct Item {
        std::string node;
        msg::Envelope e;
    };

    void record(const std::string& node, const msg::Envelope& e) {
        {
            std::lock_guard lk(mu);
            items.push_back(Item{node, e});
        }
        cv.notify_all();
    }

    // wait_for returns the n-th transmission, waiting for it to arrive.
    Item at(std::size_t n) {
        std::unique_lock lk(mu);
        const bool got = cv.wait_for(lk, std::chrono::seconds(5),
                                     [&] { return items.size() > n; });
        REQUIRE(got);
        return items[n];
    }

    std::size_t size() {
        std::lock_guard lk(mu);
        return items.size();
    }

    std::mutex mu;
    std::condition_variable cv;
    std::vector<Item> items;
};

client::Config make_config(Recorder& rec, const std::vector<std::string>& clients, Millis timeout,
                           int max_sends) {
    client::Config c;
    c.clients = clients;
    c.nodes = {"n1", "n2", "n3", "n4", "n5"};
    c.timeout = timeout;
    c.max_sends = max_sends;
    c.send = [&rec](const std::string& node, const msg::Envelope& e) { rec.record(node, e); };
    return c;
}

msg::Envelope reply_for(const msg::Envelope& request, const msg::Ballot& b) {
    msg::Envelope rep;
    rep.kind = msg::Kind::Reply;
    rep.ballot = b;
    rep.ts = request.req.ts;
    rep.client = request.req.client;
    rep.result = msg::kResultSuccess;
    return rep;
}

}  // namespace

TEST_SUITE("client") {

// Each client tracks the leader on its own: a reply to A moves A's hint and
// leaves B's alone.
TEST_CASE("the leader hint is per client") {
    Recorder rec;
    client::Hub hub(make_config(rec, {"A", "B"}, std::chrono::seconds(30), 5));
    hub.start();

    CHECK(hub.hints().at("A") == client::kFirstLeader);
    CHECK(hub.hints().at("B") == client::kFirstLeader);

    auto done_a = hub.submit(msg::Txn{"A", "B", 1});
    const auto first = rec.at(0);
    CHECK(first.node == "n1");
    hub.deliver(reply_for(first.e, msg::Ballot{3, 2}));
    CHECK(done_a.get().result == msg::kResultSuccess);

    CHECK(hub.hints().at("A") == "n2");
    CHECK(hub.hints().at("B") == client::kFirstLeader);

    // B has heard nothing, so it still addresses n1.
    auto done_b = hub.submit(msg::Txn{"B", "A", 1});
    const auto b_first = rec.at(1);
    CHECK(b_first.node == "n1");
    hub.deliver(reply_for(b_first.e, msg::Ballot{3, 2}));
    done_b.get();

    // A's next request goes straight to the leader it learned about.
    auto done_a2 = hub.submit(msg::Txn{"A", "B", 1});
    const auto second = rec.at(2);
    CHECK(second.node == "n2");
    hub.deliver(reply_for(second.e, msg::Ballot{3, 2}));
    done_a2.get();
    hub.close();
}

TEST_CASE("a redirect repairs the hint without being taken for a reply") {
    Recorder rec;
    client::Hub hub(make_config(rec, {"A"}, std::chrono::seconds(30), 5));
    hub.start();

    auto done = hub.submit(msg::Txn{"A", "B", 1});
    const auto first = rec.at(0);

    msg::Envelope nack;
    nack.kind = msg::Kind::Nack;
    nack.from = "n1";
    nack.high = msg::Ballot{7, 4};
    nack.client = "A";
    hub.deliver(nack);
    // The hub's inbox is one ordered queue, so by the time the reply below has
    // been consumed the redirect above has been processed too. A zero ballot on
    // the reply leaves the hint exactly where the redirect put it.
    hub.deliver(reply_for(first.e, msg::Ballot{}));
    const auto outcome = done.get();
    CHECK(outcome.result == msg::kResultSuccess);
    CHECK(outcome.sends == 1);
    CHECK(hub.hints().at("A") == "n4");

    // A redirect carrying an older ballot must not undo that.
    auto done2 = hub.submit(msg::Txn{"A", "B", 1});
    const auto second = rec.at(1);
    CHECK(second.node == "n4");
    msg::Envelope stale;
    stale.kind = msg::Kind::Nack;
    stale.from = "n3";
    stale.high = msg::Ballot{2, 3};
    stale.client = "A";
    hub.deliver(stale);
    hub.deliver(reply_for(second.e, msg::Ballot{}));
    done2.get();
    CHECK(hub.hints().at("A") == "n4");
    hub.close();
}

TEST_CASE("a client gives up after the configured number of transmissions") {
    Recorder rec;
    client::Hub hub(make_config(rec, {"A"}, Millis(60), 3));
    hub.start();
    auto done = hub.submit(msg::Txn{"A", "B", 1});
    const auto outcome = done.get();
    CHECK(outcome.result == client::kNoReply);
    CHECK(outcome.sends == 3);
    // One directed send plus two broadcasts to five nodes.
    CHECK(rec.size() == 1 + 2 * 5);
    hub.close();
}

TEST_CASE("a stale reply for an abandoned request is ignored") {
    Recorder rec;
    client::Hub hub(make_config(rec, {"A"}, Millis(60), 2));
    hub.start();
    auto done = hub.submit(msg::Txn{"A", "B", 1});
    const auto first = rec.at(0);
    CHECK(done.get().result == client::kNoReply);

    // The reply to the abandoned request arrives late; the next request must
    // still be issued and completed on its own timestamp.
    hub.deliver(reply_for(first.e, msg::Ballot{1, 1}));
    const std::size_t before = rec.size();
    auto done2 = hub.submit(msg::Txn{"A", "B", 2});
    const auto second = rec.at(before);
    CHECK(second.e.req.ts != first.e.req.ts);
    hub.deliver(reply_for(second.e, msg::Ballot{1, 1}));
    CHECK(done2.get().result == msg::kResultSuccess);
    hub.close();
}

TEST_CASE("each client is closed loop: its second request waits for the first") {
    Recorder rec;
    client::Hub hub(make_config(rec, {"A"}, std::chrono::seconds(30), 5));
    hub.start();
    auto first_done = hub.submit(msg::Txn{"A", "B", 1});
    auto second_done = hub.submit(msg::Txn{"A", "C", 1});
    const auto first = rec.at(0);
    CHECK(rec.size() == 1);  // the second request has not been sent yet
    hub.deliver(reply_for(first.e, msg::Ballot{1, 1}));
    first_done.get();
    const auto second = rec.at(1);
    CHECK(second.e.req.txn.to == "C");
    hub.deliver(reply_for(second.e, msg::Ballot{1, 1}));
    second_done.get();
    hub.close();
}

}  // TEST_SUITE
