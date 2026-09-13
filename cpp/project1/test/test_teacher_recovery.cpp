// Regression oracles from the instructor's five-node example: the highest
// accepted ballot determines the value of a sequence number, and an unchosen
// minority value can be replaced when the next promise quorum does not see it.
#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "doctest/doctest.h"
#include "node/replica.hpp"

using namespace pb;

namespace {

struct TeacherSent {
    std::string to;
    msg::Envelope message;
};

struct TeacherNetwork {
    TimePoint now = Clock::now();
    std::map<std::string, std::unique_ptr<node::Replica>> nodes;
    std::vector<TeacherSent> sent;

    TeacherNetwork() {
        for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
            node::Config cfg;
            cfg.id = id;
            cfg.peers = {"n1", "n2", "n3", "n4", "n5"};
            cfg.clients = {"A", "B", "C", "D", "E"};
            auto replica = std::make_unique<node::Replica>(cfg);
            replica->set_now(now);
            replica->set_sender([this](const std::string& to, const msg::Envelope& e) {
                sent.push_back({to, e});
            });
            nodes.emplace(id, std::move(replica));
        }
    }

    node::Replica& at(const std::string& id) { return *nodes.at(id); }

    msg::Envelope deliver(const std::string& from, const std::string& to, msg::Kind kind,
                          std::optional<msg::Ballot> ballot = std::nullopt,
                          std::optional<int> seq = std::nullopt) {
        auto it = std::find_if(sent.begin(), sent.end(), [&](const TeacherSent& s) {
            return s.to == to && s.message.from == from && s.message.kind == kind &&
                   (!ballot || s.message.ballot == *ballot) &&
                   (!seq || s.message.seq == *seq);
        });
        REQUIRE_MESSAGE(it != sent.end(), "missing generated message ", from, " -> ", to,
                        " kind=", msg::kind_name(kind));
        const auto e = it->message;
        sent.erase(it);
        at(to).deliver(e, now);
        return e;
    }

    void request(const std::string& to, const msg::Request& req) {
        msg::Envelope e;
        e.kind = msg::Kind::Request;
        e.from = msg::kClientID;
        e.req = req;
        at(to).deliver(e, now);
    }

    void finish_grace(const std::string& id) {
        now += node::kPromiseGrace + Millis{1};
        at(id).tick(now);
        REQUIRE(at(id).is_leader());
    }
};

const msg::Request kA{"A", 1, {"A", "D", 2}, false};
const msg::Request kB{"B", 1, {"B", "D", 3}, false};
const msg::Request kC{"C", 1, {"C", "D", 4}, false};

void seed_accepted(TeacherNetwork& net, const std::string& node, const msg::Ballot& ballot,
                   const msg::Request& req) {
    msg::Envelope e;
    e.kind = msg::Kind::Accept;
    e.from = ballot.leader_id();
    e.ballot = ballot;
    e.seq = 1;
    e.req = req;
    net.at(node).deliver(e, net.now);
    REQUIRE(net.at(node).log().at(1).accepted);
    REQUIRE_FALSE(net.at(node).log().at(1).committed);
}

}  // namespace

TEST_SUITE("replica") {

TEST_CASE("teacher example selects B at sequence 1 and assigns fresh C sequence 2") {
    TeacherNetwork net;
    // Start at exactly the instructor's permitted snapshot. The second test
    // independently produces its minority-overwrite history through messages.
    for (const auto& id : {"n1", "n4"}) seed_accepted(net, id, {4, 4}, kA);
    for (const auto& id : {"n2", "n3", "n5"}) seed_accepted(net, id, {5, 5}, kB);
    net.sent.clear();

    net.at("n2").start_election();
    CHECK(net.at("n2").promised() == msg::Ballot{6, 2});
    for (const auto& id : {"n1", "n3"}) {
        net.deliver("n2", id, msg::Kind::Prepare);
        // These replicas are timing an accepted request; the assignment makes
        // them answer the buffered PREPARE only when that timer expires.
        net.at(id).on_timer_expired();
        const auto promise = net.deliver(id, "n2", msg::Kind::Ack);
        REQUIRE(promise.entries.size() == 1);
        CHECK(promise.entries[0].req == (std::string{id} == "n1" ? kA : kB));
    }
    net.finish_grace("n2");

    const auto& views = net.at("n2").recorded_views();
    REQUIRE(views.size() == 1);
    REQUIRE(views[0].entries.size() == 1);
    CHECK(views[0].ballot == msg::Ballot{6, 2});
    CHECK(views[0].entries[0] == msg::LogEntry{{6, 2}, 1, kB});
    CHECK(net.at("n2").next_seq() == 2);
    REQUIRE(net.at("n2").log().size() == 1);
    CHECK(net.at("n2").log().at(1).req == kB);
    CHECK_FALSE(net.at("n2").log().at(1).committed);

    net.request("n2", kC);
    REQUIRE(net.at("n2").log().size() == 2);
    CHECK(net.at("n2").log().at(1).req == kB);
    CHECK(net.at("n2").log().at(2).req == kC);
    CHECK(net.at("n2").next_seq() == 3);

    // Applying the generated new view replaces n1's lower-ballot A at seq 1.
    const auto nv = net.deliver("n2", "n1", msg::Kind::NewView);
    CHECK(nv.entries[0].req == kB);
    REQUIRE(net.at("n1").log().size() == 1);
    CHECK(net.at("n1").log().at(1).req == kB);
    CHECK(net.at("n1").log().at(1).accept_b == msg::Ballot{6, 2});
}

TEST_CASE("a generated election omitting minority A permits B to replace its slot") {
    TeacherNetwork net;
    // n4 legitimately wins ballot (4,4) before losing communication with three
    // replicas. No accepted-value state is injected in this test.
    net.at("n4").set_promised({3, 4});
    net.at("n4").start_election();
    for (const auto& id : {"n1", "n2", "n3", "n5"}) {
        net.deliver("n4", id, msg::Kind::Prepare);
        const auto promise = net.deliver(id, "n4", msg::Kind::Ack);
        CHECK(promise.entries.empty());
    }
    REQUIRE(net.at("n4").is_leader());
    net.now += Millis{200};
    net.request("n4", kA);
    const auto old_accept = net.deliver("n4", "n1", msg::Kind::Accept);
    CHECK(old_accept.ballot == msg::Ballot{4, 4});
    CHECK(old_accept.seq == 1);
    for (const auto& id : {"n1", "n4"}) {
        REQUIRE(net.at(id).log().size() == 1);
        CHECK(net.at(id).log().at(1).req == kA);
        CHECK_FALSE(net.at(id).log().at(1).committed);
    }
    for (const auto& id : {"n2", "n3", "n5"}) CHECK(net.at(id).log().empty());
    // All undelivered messages are delayed/lost; in particular A reaches no
    // third acceptor and the new election contacts only n2, n3, and n5.
    net.sent.clear();
    net.at("n5").start_election();
    CHECK(net.at("n5").promised() == msg::Ballot{5, 5});
    for (const auto& id : {"n2", "n3"}) {
        net.deliver("n5", id, msg::Kind::Prepare);
        const auto promise = net.deliver(id, "n5", msg::Kind::Ack);
        CHECK(promise.entries.empty());
    }
    net.finish_grace("n5");
    REQUIRE(net.at("n5").recorded_views().size() == 1);
    CHECK(net.at("n5").recorded_views()[0].entries.empty());
    CHECK(net.at("n5").next_seq() == 1);
    net.request("n5", kB);
    CHECK(net.at("n5").log().at(1).req == kB);
    CHECK(net.at("n5").log().at(1).accept_b == msg::Ballot{5, 5});
    for (const auto& id : {"n2", "n3"}) {
        net.deliver("n5", id, msg::Kind::Accept);
        net.deliver(id, "n5", msg::Kind::Accepted);
    }
    CHECK(net.at("n5").log().at(1).committed);
    CHECK(net.at("n5").log().at(1).executed);
    CHECK(net.at("n5").balances().at("A") == 10);
    CHECK(net.at("n5").balances().at("B") == 7);

    // The higher-ballot ACCEPT overwrites both copies of minority A, while
    // each map contains exactly one transaction at sequence 1.
    for (const auto& id : {"n1", "n4"}) {
        const auto replacement = net.deliver("n5", id, msg::Kind::Accept);
        CHECK(replacement.req == kB);
        REQUIRE(net.at(id).log().size() == 1);
        CHECK(net.at(id).log().at(1).req == kB);
        CHECK(net.at(id).log().at(1).accept_b == msg::Ballot{5, 5});
        CHECK_FALSE(net.at(id).log().at(1).executed);
        CHECK(net.at(id).balances().at("A") == 10);
    }
}

TEST_CASE("an alternative promise quorum reuses uncommitted sequence numbers 12 and 13") {
    TeacherNetwork net;
    const msg::Ballot old_ballot{1, 1};
    const msg::Ballot new_ballot{2, 3};

    // This is an alternative message schedule, not a replay of the report's
    // Case 6. Generate the committed prefix on all five replicas through real
    // protocol messages; no accepted records or sequence counters are seeded.
    net.at("n1").start_election();
    for (const auto& id : {"n2", "n3", "n4", "n5"}) {
        net.deliver("n1", id, msg::Kind::Prepare, old_ballot);
        net.deliver(id, "n1", msg::Kind::Ack, old_ballot);
    }
    REQUIRE(net.at("n1").is_leader());
    for (const auto& id : {"n2", "n3", "n4", "n5"}) {
        net.deliver("n1", id, msg::Kind::NewView, old_ballot);
    }
    for (int seq = 1; seq <= 11; ++seq) {
        const msg::Request prefix{seq % 2 ? "E" : "D", seq,
                                  {seq % 2 ? "E" : "D", seq % 2 ? "D" : "E", 1}, false};
        net.request("n1", prefix);
        for (const auto& id : {"n2", "n3", "n4", "n5"}) {
            net.deliver("n1", id, msg::Kind::Accept, old_ballot, seq);
        }
        for (const auto& id : {"n2", "n3"}) {
            net.deliver(id, "n1", msg::Kind::Accepted, old_ballot, seq);
        }
        for (const auto& id : {"n2", "n3", "n4", "n5"}) {
            net.deliver("n1", id, msg::Kind::Commit, old_ballot, seq);
        }
    }
    for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
        REQUIRE(net.at(id).log().size() == 11);
        REQUIRE(net.at(id).last_exec() == 11);
        CHECK(net.at(id).log().at(11).committed);
    }

    // Only n1 and n2 accept the old transactions at 12 and 13. The other
    // ACCEPTs and all later relayed REQUESTs stay queued, not delivered.
    net.request("n1", kA);
    net.request("n1", kC);
    for (const int seq : {12, 13}) {
        net.deliver("n1", "n2", msg::Kind::Accept, old_ballot, seq);
        net.deliver("n2", "n1", msg::Kind::Accepted, old_ballot, seq);
        CHECK(net.at("n1").log().at(seq).votes.size() == 2);
        for (const auto& id : {"n1", "n2"}) {
            CHECK(net.at(id).log().at(seq).req == (seq == 12 ? kA : kC));
            CHECK_FALSE(net.at(id).log().at(seq).committed);
        }
        for (const auto& id : {"n3", "n4", "n5"}) {
            CHECK(net.at(id).log().count(seq) == 0);
        }
    }

    // n3, n4 and n5 form the new promise quorum. Their actual generated
    // PROMISEs end at 11, so the new leader has no recovered 12 or 13.
    net.at("n3").start_election();
    CHECK(net.at("n3").promised() == new_ballot);
    for (const auto& id : {"n4", "n5"}) {
        net.deliver("n3", id, msg::Kind::Prepare, new_ballot);
        const auto promise = net.deliver(id, "n3", msg::Kind::Ack, new_ballot);
        REQUIRE(promise.entries.size() == 11);
        CHECK(promise.entries.back().seq == 11);
    }
    net.finish_grace("n3");
    const auto& recovered = net.at("n3").recorded_views().back();
    REQUIRE(recovered.entries.size() == 11);
    CHECK(recovered.entries.back().seq == 11);
    CHECK(net.at("n3").next_seq() == 12);
    for (const auto& id : {"n4", "n5"}) {
        net.deliver("n3", id, msg::Kind::NewView, new_ballot);
    }

    const msg::Request new_d{"D", 15, {"D", "E", 1}, false};
    net.request("n3", kB);
    net.request("n3", new_d);
    CHECK(net.at("n3").log().at(12).req == kB);
    CHECK(net.at("n3").log().at(13).req == new_d);
    CHECK(net.at("n3").next_seq() == 14);
    for (const int seq : {12, 13}) {
        for (const auto& id : {"n4", "n5"}) {
            net.deliver("n3", id, msg::Kind::Accept, new_ballot, seq);
            net.deliver(id, "n3", msg::Kind::Accepted, new_ballot, seq);
        }
        CHECK(net.at("n3").log().at(seq).committed);
        for (const auto& id : {"n1", "n2"}) {
            net.deliver("n3", id, msg::Kind::Accept, new_ballot, seq);
            CHECK(net.at(id).log().at(seq).req == (seq == 12 ? kB : new_d));
            CHECK(net.at(id).log().at(seq).accept_b == new_ballot);
            CHECK_FALSE(net.at(id).log().at(seq).executed);
        }
        for (const auto& id : {"n1", "n2", "n4", "n5"}) {
            net.deliver("n3", id, msg::Kind::Commit, new_ballot, seq);
        }
    }
    for (const auto& id : {"n1", "n2", "n3", "n4", "n5"}) {
        CHECK(net.at(id).log().size() == 13);
        CHECK(net.at(id).last_exec() == 13);
        CHECK(net.at(id).balances().at("A") == 10);
        CHECK(net.at(id).balances().at("C") == 10);
    }
}

}  // TEST_SUITE
