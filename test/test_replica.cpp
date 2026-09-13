// Protocol unit tests, ported one for one from the Go node tests: the new-view
// construction from the spec's worked example, the exactly-once rules, the
// banking semantics, execution ordering, NACKing a stale leader, the
// promise/defend rule and the backup's client redirect.
#include <vector>

#include "doctest/doctest.h"
#include "node/replica.hpp"

using namespace pb;
using node::Replica;

namespace {

const std::vector<std::string> kTestClients = {"A", "B", "C", "D", "E"};

// Sent is one outbound message with the destination the replica addressed.
struct Sent {
    std::string to;
    msg::Envelope e;
};

node::Config test_config(const std::string& id) {
    node::Config c;
    c.id = id;
    c.peers = {"n1", "n2", "n3", "n4", "n5"};
    c.clients = kTestClients;
    return c;
}

// Rig is a replica plus the log of everything it has sent.
struct Rig {
    explicit Rig(const std::string& id) : replica(test_config(id)) {
        replica.set_sender([this](const std::string& to, const msg::Envelope& e) {
            sent.push_back(Sent{to, e});
        });
        replica.set_now(Clock::now());
    }

    void deliver(const msg::Envelope& e) { replica.deliver(e, Clock::now()); }

    [[nodiscard]] std::vector<Sent> of_kind(msg::Kind k) const {
        std::vector<Sent> out;
        for (const auto& s : sent) {
            if (s.e.kind == k) out.push_back(s);
        }
        return out;
    }

    Replica replica;
    std::vector<Sent> sent;
};

msg::Request req(const std::string& client, std::int64_t ts, const std::string& from,
                 const std::string& to, int amt) {
    return msg::Request{client, ts, msg::Txn{from, to, amt}, false};
}

msg::Envelope request_from(const std::string& from, const msg::Request& r) {
    msg::Envelope e;
    e.kind = msg::Kind::Request;
    e.from = from;
    e.req = r;
    return e;
}

}  // namespace

TEST_SUITE("replica") {

// Reproduces the worked example in the spec: promises carrying
// {((1,2),1,(A,B,10)), ((1,2),3,(D,B,4))} must produce a new-view with (A,B,10)
// at 1, a no-op at 2 and (D,B,4) at 3, all re-stamped with the new ballot.
TEST_CASE("a new leader fills sequence gaps with no-ops") {
    Rig rig("n3");
    const msg::Ballot old{1, 2};
    const std::vector<msg::LogEntry> promise = {
        {old, 1, req("A", 1, "A", "B", 10)},
        {old, 3, req("D", 2, "D", "B", 4)},
    };
    rig.replica.set_election(msg::Ballot{2, 3},
                             {{"n1", {promise}}, {"n2", {promise}}, {"n3", {promise}}});
    rig.replica.become_leader();

    const auto& views = rig.replica.recorded_views();
    REQUIRE(views.size() == 1);
    CHECK(views[0].ballot == msg::Ballot{2, 3});
    REQUIRE(views[0].entries.size() == 3);
    CHECK(views[0].entries[0].req.txn == msg::Txn{"A", "B", 10});
    CHECK(views[0].entries[1].req.noop);
    CHECK(views[0].entries[2].req.txn == msg::Txn{"D", "B", 4});
    for (int i = 0; i < 3; ++i) {
        CHECK(views[0].entries[static_cast<std::size_t>(i)].seq == i + 1);
        CHECK(views[0].entries[static_cast<std::size_t>(i)].ballot == msg::Ballot{2, 3});
    }
    CHECK(rig.replica.next_seq() == 4);
    CHECK(rig.replica.is_leader());
    // The new-view is broadcast to the other four replicas.
    CHECK(rig.of_kind(msg::Kind::NewView).size() == 4);
}

TEST_CASE("a new-view takes the value accepted under the highest ballot") {
    Rig rig("n5");
    const msg::Ballot lo{1, 2};
    const msg::Ballot hi{3, 4};
    rig.replica.set_election(msg::Ballot{4, 5},
                             {{"n1", {{{lo, 1, req("A", 1, "A", "B", 1)}}}},
                              {"n2", {{{hi, 1, req("C", 2, "C", "D", 7)}}}},
                              {"n5", {}}});
    rig.replica.become_leader();
    const auto got = rig.replica.recorded_views()[0].entries[0].req;
    CHECK(got.client == "C");
    CHECK(got.txn.amt == 7);
}

// A request committed at two different sequence numbers - which happens when a
// new leader both recovers a request into its new-view and re-proposes it -
// must be applied to the datastore only once.
TEST_CASE("a request committed twice is executed once") {
    Rig rig("n1");
    const msg::Ballot b{1, 1};
    const auto r = req("A", 1, "A", "B", 4);
    rig.replica.commit_value(b, 1, r);
    rig.replica.commit_value(b, 2, r);
    rig.replica.try_execute();

    CHECK(rig.replica.balances().at("A") == 6);
    CHECK(rig.replica.balances().at("B") == 14);
    CHECK(rig.replica.last_exec() == 2);
    CHECK(rig.replica.log().at(2).result == msg::kResultSuccess);
}

TEST_CASE("an old timestamp is answered from the reply table, never re-proposed") {
    Rig rig("n1");
    rig.replica.set_is_leader(true);
    rig.replica.set_view(msg::Ballot{1, 1});
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, req("A", 5, "A", "B", 3));
    rig.replica.try_execute();

    const int before = rig.replica.next_seq();
    rig.deliver(request_from(msg::kClientID, req("A", 5, "A", "B", 3)));
    CHECK(rig.replica.next_seq() == before);
    CHECK(rig.replica.balances().at("A") == 7);
    // The stored reply is re-sent to the client instead: one reply from the
    // execution itself, and one from the duplicate-request path.
    const auto replies = rig.of_kind(msg::Kind::Reply);
    REQUIRE(replies.size() == 2);
    CHECK(replies.back().to == msg::kClientID);
    CHECK(replies.back().e.ts == 5);
    CHECK(replies.back().e.result == msg::kResultSuccess);

    // A newer timestamp from the same client is proposed normally.
    rig.deliver(request_from(msg::kClientID, req("A", 6, "A", "B", 1)));
    CHECK(rig.replica.next_seq() == before + 1);
}

TEST_CASE("a transfer larger than the balance fails and moves no money") {
    Rig rig("n1");
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, req("A", 1, "A", "B", 11));
    rig.replica.try_execute();
    CHECK(rig.replica.log().at(1).result == msg::kResultFailed);
    CHECK(rig.replica.balances().at("A") == 10);
    CHECK(rig.replica.balances().at("B") == 10);
}

TEST_CASE("a no-op executes like any instance but changes nothing") {
    Rig rig("n1");
    const msg::Ballot b{1, 1};
    rig.replica.commit_value(b, 1, msg::Request{"", 0, msg::Txn{}, true});
    rig.replica.commit_value(b, 2, req("A", 1, "A", "B", 2));
    rig.replica.try_execute();
    REQUIRE(rig.replica.last_exec() == 2);
    CHECK(rig.replica.seq_status(1) == msg::kStatusExecuted);
    CHECK(rig.replica.log().at(1).result == msg::kResultNoOp);
    CHECK(rig.replica.balances().at("A") == 8);
    CHECK(rig.replica.balances().at("B") == 12);
}

TEST_CASE("execution waits for every lower sequence number") {
    Rig rig("n1");
    const msg::Ballot b{1, 1};
    rig.replica.commit_value(b, 2, req("A", 1, "A", "B", 2));
    rig.replica.try_execute();
    REQUIRE(rig.replica.last_exec() == 0);
    CHECK(rig.replica.seq_status(2) == msg::kStatusCommitted);
    rig.replica.commit_value(b, 1, req("C", 1, "C", "D", 1));
    rig.replica.try_execute();
    CHECK(rig.replica.last_exec() == 2);
}

TEST_CASE("an accept from a stale leader is NACKed, not obeyed") {
    Rig rig("n2");
    rig.replica.set_promised(msg::Ballot{5, 3});
    msg::Envelope acc;
    acc.kind = msg::Kind::Accept;
    acc.from = "n1";
    acc.ballot = msg::Ballot{4, 1};
    acc.seq = 1;
    acc.req = req("A", 1, "A", "B", 1);
    rig.deliver(acc);

    CHECK(rig.replica.seq_status(1) == msg::kStatusNone);
    REQUIRE(rig.sent.size() == 1);
    CHECK(rig.sent[0].e.kind == msg::Kind::Nack);
    CHECK(rig.sent[0].to == "n1");
    CHECK(rig.sent[0].e.high == msg::Ballot{5, 3});
}

TEST_CASE("an idle replica promises immediately, a defending one buffers") {
    Rig idle("n2");
    msg::Envelope prep;
    prep.kind = msg::Kind::Prepare;
    prep.from = "n3";
    prep.ballot = msg::Ballot{1, 3};
    idle.deliver(prep);
    REQUIRE(idle.sent.size() == 1);
    CHECK(idle.sent[0].e.kind == msg::Kind::Ack);

    Rig busy("n4");
    busy.replica.set_view(msg::Ballot{1, 1});
    busy.replica.set_leader("n1");
    busy.deliver(request_from(msg::kClientID, req("A", 1, "A", "B", 1)));
    busy.sent.clear();
    msg::Envelope higher;
    higher.kind = msg::Kind::Prepare;
    higher.from = "n3";
    higher.ballot = msg::Ballot{2, 3};
    busy.deliver(higher);
    CHECK(busy.of_kind(msg::Kind::Ack).empty());
    CHECK(busy.replica.buffered_prepares() == 1);

    // Once its own timer expires the replica stops defending and answers the
    // highest buffered prepare.
    busy.replica.set_now(busy.replica.deadline());
    busy.replica.on_timer_expired();
    const auto acks = busy.of_kind(msg::Kind::Ack);
    REQUIRE(acks.size() == 1);
    CHECK(acks[0].e.ballot == msg::Ballot{2, 3});
    CHECK(acks[0].to == "n3");
}

TEST_CASE("strategy 2 restarts for the oldest remaining request when its owner executes") {
    Rig rig("n2");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("C", 1, "C", "D", 1);
    const auto next = req("B", 1, "B", "C", 1);
    const auto last = req("A", 1, "A", "B", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    const auto original = rig.replica.deadline();
    rig.replica.deliver(request_from(msg::kClientID, next), start + Millis(10));
    rig.replica.deliver(request_from(msg::kClientID, last), start + Millis(20));
    // Duplicate arrivals do not extend the original request's wait.
    rig.replica.deliver(request_from(msg::kClientID, owner), start + Millis(30));
    CHECK(rig.replica.deadline() == original);

    const auto finished = original - Millis(1);
    rig.replica.set_now(finished);
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, owner);
    rig.replica.try_execute();
    const auto restarted = rig.replica.deadline();
    REQUIRE(restarted > original);
    CHECK(restarted >= finished + Millis(300));
    CHECK(restarted < finished + Millis(500));
    rig.sent.clear();
    rig.replica.tick(original);
    CHECK(rig.of_kind(msg::Kind::Prepare).empty());

    // B arrived before A, even though the pending map sorts A before B.
    // Completing A must leave B's deadline alone.
    rig.replica.set_now(original + Millis(1));
    rig.replica.commit_value(msg::Ballot{1, 1}, 2, last);
    rig.replica.try_execute();
    CHECK(rig.replica.deadline() == restarted);
    rig.replica.deliver(request_from(msg::kClientID, next), original + Millis(2));
    CHECK(rig.replica.deadline() == restarted);
    rig.sent.clear();
    rig.replica.tick(restarted);
    CHECK(rig.of_kind(msg::Kind::Prepare).size() == 4);

    rig.replica.commit_value(msg::Ballot{1, 1}, 3, next);
    rig.replica.try_execute();
    CHECK(rig.replica.status().pending == 0);
    rig.sent.clear();
    rig.replica.tick(restarted + Millis(2000));
    CHECK(rig.of_kind(msg::Kind::Prepare).empty());
}

TEST_CASE("strategy 2 keeps the owner's deadline when another request executes") {
    Rig rig("n2");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("A", 1, "A", "B", 1);
    const auto other = req("B", 1, "B", "C", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    const auto deadline = rig.replica.deadline();
    rig.replica.deliver(request_from(msg::kClientID, other), start + Millis(10));
    rig.replica.set_now(deadline - Millis(1));
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, other);
    rig.replica.try_execute();
    CHECK(rig.replica.deadline() == deadline);
    rig.sent.clear();
    rig.replica.tick(deadline);
    CHECK(rig.of_kind(msg::Kind::Prepare).size() == 4);
}

TEST_CASE("strategy 2 gives a new owner fresh patience after the previous owner stalled") {
    Rig rig("n2");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("A", 1, "A", "B", 1);
    const auto next = req("B", 1, "B", "C", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    rig.replica.deliver(request_from(msg::kClientID, next), start + Millis(10));
    for (int i = 0; i < 8; ++i) rig.replica.tick(rig.replica.deadline());
    const auto finished = rig.replica.deadline() - Millis(1);
    rig.replica.set_now(finished);
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, owner);
    rig.replica.try_execute();
    CHECK(rig.replica.deadline() >= finished + Millis(300));
    CHECK(rig.replica.deadline() < finished + Millis(500));

    // The new owner is defending again, rather than inheriting the expired
    // owner's stalled flag and immediately answering a competing PREPARE.
    rig.sent.clear();
    msg::Envelope prepare;
    prepare.kind = msg::Kind::Prepare;
    prepare.from = "n3";
    prepare.ballot = msg::Ballot{100, 3};
    rig.replica.deliver(prepare, finished + Millis(1));
    CHECK(rig.of_kind(msg::Kind::Ack).empty());
    CHECK(rig.replica.buffered_prepares() == 1);
    rig.replica.tick(rig.replica.deadline());
    CHECK(rig.of_kind(msg::Kind::Ack).size() == 1);
}

TEST_CASE("strategy 2 restarts when state transfer answers its owner") {
    Rig rig("n2");
    Rig donor("n1");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("A", 1, "A", "B", 1);
    const auto next = req("B", 1, "B", "C", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    rig.replica.deliver(request_from(msg::kClientID, next), start + Millis(10));
    const auto original = rig.replica.deadline();
    donor.replica.commit_value(msg::Ballot{1, 1}, 1, owner);
    donor.replica.try_execute();
    msg::Envelope ask;
    ask.kind = msg::Kind::StateReq;
    ask.from = "n2";
    ask.seq = 1;
    donor.deliver(ask);
    const auto responses = donor.of_kind(msg::Kind::StateResp);
    REQUIRE(responses.size() == 1);
    rig.replica.deliver(responses.front().e, original - Millis(1));
    CHECK(rig.replica.last_exec() == 1);
    CHECK(rig.replica.status().pending == 1);
    CHECK(rig.replica.deadline() > original);
}

TEST_CASE("strategy 2 resumes the oldest request on reconnect") {
    Rig rig("n2");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("B", 1, "B", "C", 1);
    const auto other = req("A", 1, "A", "B", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    rig.replica.deliver(request_from(msg::kClientID, other), start + Millis(10));
    const auto original = rig.replica.deadline();
    rig.replica.set_live(false, start + Millis(20));
    rig.sent.clear();
    rig.replica.tick(original + Millis(1000));
    CHECK(rig.sent.empty());
    rig.replica.set_live(true, original + Millis(1000));
    const auto resumed = rig.replica.deadline();
    CHECK(resumed >= original + Millis(1300));
    rig.replica.set_now(resumed - Millis(1));
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, other);
    rig.replica.try_execute();
    CHECK(rig.replica.deadline() == resumed);
    rig.sent.clear();
    rig.replica.tick(resumed);
    CHECK(rig.of_kind(msg::Kind::Prepare).size() == 4);
}

TEST_CASE("strategy 2 restarts after a superseded owner is pruned before proposing") {
    Rig rig("n2");
    const auto start = TimePoint{} + Millis(1000);
    const auto owner = req("A", 1, "A", "B", 1);
    const auto newer = req("A", 2, "A", "B", 1);
    const auto next = req("B", 1, "B", "C", 1);
    rig.replica.deliver(request_from(msg::kClientID, owner), start);
    rig.replica.deliver(request_from(msg::kClientID, next), start + Millis(10));
    const auto original = rig.replica.deadline();
    rig.replica.set_now(original - Millis(1));
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, newer);
    rig.replica.try_execute();
    const std::vector<msg::LogEntry> log = {{msg::Ballot{1, 1}, 1, newer}};
    rig.replica.set_election(msg::Ballot{2, 2},
                             {{"n1", {log}}, {"n2", {log}}, {"n3", {log}}});
    rig.replica.become_leader();
    CHECK(rig.replica.status().pending == 1);
    CHECK(rig.replica.deadline() > original);
}

TEST_CASE("a backup relays the request and redirects the client that sent it") {
    Rig rig("n3");
    rig.replica.set_view(msg::Ballot{4, 2});
    rig.replica.set_leader("n2");
    rig.deliver(request_from(msg::kClientID, req("A", 1, "A", "B", 1)));

    bool relayed = false;
    const msg::Envelope* redirect = nullptr;
    for (const auto& s : rig.sent) {
        if (s.to == "n2" && s.e.kind == msg::Kind::Request) relayed = true;
        if (s.to == msg::kClientID && s.e.kind == msg::Kind::Nack) redirect = &s.e;
    }
    CHECK(relayed);
    REQUIRE(redirect != nullptr);
    CHECK(redirect->high == msg::Ballot{4, 2});
    CHECK(redirect->client == "A");

    // A request relayed by a peer is not redirected: that client never
    // addressed this replica, so its hint is not the stale one.
    rig.sent.clear();
    rig.deliver(request_from("n4", req("B", 1, "B", "C", 1)));
    CHECK(rig.of_kind(msg::Kind::Nack).empty());
}

TEST_CASE("a disconnected replica drops messages and resyncs on reconnect") {
    Rig rig("n2");
    rig.replica.set_live(false, Clock::now());
    rig.deliver(request_from(msg::kClientID, req("A", 1, "A", "B", 1)));
    CHECK(rig.sent.empty());
    CHECK_FALSE(rig.replica.live());

    rig.replica.set_live(true, Clock::now());
    CHECK(rig.replica.live());
    // Reconnecting broadcasts a SYNC to the other four replicas and resumes as
    // a backup rather than assuming it is still the leader.
    CHECK(rig.of_kind(msg::Kind::Sync).size() == 4);
    CHECK_FALSE(rig.replica.is_leader());
}

TEST_CASE("a NACK carrying a higher ballot makes a leader step down") {
    Rig rig("n1");
    rig.replica.set_election(msg::Ballot{2, 1}, {{"n1", {}}});
    rig.replica.become_leader();
    REQUIRE(rig.replica.is_leader());

    msg::Envelope nack;
    nack.kind = msg::Kind::Nack;
    nack.from = "n4";
    nack.high = msg::Ballot{5, 4};
    rig.deliver(nack);
    CHECK_FALSE(rig.replica.is_leader());
    CHECK(rig.replica.promised() == msg::Ballot{5, 4});
}

TEST_CASE("SYNC is answered only with committed instances the peer lacks") {
    Rig rig("n1");
    rig.replica.commit_value(msg::Ballot{1, 1}, 1, req("A", 1, "A", "B", 1));
    rig.replica.commit_value(msg::Ballot{1, 1}, 2, req("B", 1, "B", "C", 1));
    rig.replica.try_execute();
    rig.sent.clear();

    msg::Envelope sync;
    sync.kind = msg::Kind::Sync;
    sync.from = "n5";
    sync.from_seq = 2;
    rig.deliver(sync);
    const auto resp = rig.of_kind(msg::Kind::SyncResp);
    REQUIRE(resp.size() == 1);
    REQUIRE(resp[0].e.entries.size() == 1);
    CHECK(resp[0].e.entries[0].seq == 2);

    // Nothing to add: a converged peer generates no catch-up traffic at all.
    rig.sent.clear();
    sync.from_seq = 3;
    rig.deliver(sync);
    CHECK(rig.of_kind(msg::Kind::SyncResp).empty());
}

}  // TEST_SUITE
