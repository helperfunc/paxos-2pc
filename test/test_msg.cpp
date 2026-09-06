#include "doctest.h"

#include <map>

#include "msg/msg.hpp"

TEST_SUITE("unit")
{
    TEST_CASE("shard mapping: three clusters of 3000 items")
    {
        msg::Config cfg;
        cfg.clusters = 3;
        cfg.per_cluster = 3;
        cfg.items = 9000;
        const std::map<int, int> cases{{1, 1}, {3000, 1}, {3001, 2}, {4001, 2}, {6000, 2}, {6001, 3}, {9000, 3}};
        for (const auto& [id, want] : cases) {
            CHECK(cfg.cluster_of(id) == want);
        }
    }

    TEST_CASE("shard mapping: five clusters of 1800 items")
    {
        msg::Config cfg;
        cfg.clusters = 5;
        cfg.per_cluster = 5;
        cfg.items = 9000;
        const std::map<int, int> cases{{1, 1},    {1800, 1}, {1801, 2}, {3600, 2}, {3601, 3},
                                       {5400, 3}, {5401, 4}, {7200, 4}, {7201, 5}, {9000, 5}};
        for (const auto& [id, want] : cases) {
            CHECK(cfg.cluster_of(id) == want);
        }
    }

    TEST_CASE("shard mapping: a resharding override wins")
    {
        msg::Config cfg;
        cfg.clusters = 3;
        cfg.per_cluster = 3;
        cfg.items = 9000;
        cfg.overrides[3001] = 1;
        CHECK(cfg.cluster_of(3001) == 1);
        CHECK(cfg.cluster_of(3002) == 2);
    }

    TEST_CASE("node ids and cluster membership")
    {
        CHECK(msg::nodes_of(2, 3) == std::vector<std::string>{"n4", "n5", "n6"});
        const auto five = msg::nodes_of(3, 5);
        CHECK(five.front() == "n11");
        CHECK(five.back() == "n15");
        CHECK(msg::cluster_of_node(11, 5) == 3);
        CHECK(msg::cluster_of_node(4, 3) == 2);
        bool round_trips = true;
        for (int i = 1; i <= 25; ++i) {
            round_trips = round_trips && msg::node_index(msg::node_id(i)) == i;
        }
        CHECK(round_trips);
        CHECK(msg::node_index("x9") == 0);
        CHECK(msg::node_index("n") == 0);
        CHECK(msg::node_index("nx") == 0);
    }

    TEST_CASE("ballots are ordered by round then node")
    {
        const msg::Ballot a{1, 4};
        const msg::Ballot b{1, 5};
        const msg::Ballot c{2, 1};
        CHECK(a.less(b));
        CHECK(b.less(c));
        CHECK_FALSE(a.less(a));
        CHECK(msg::Ballot{}.zero());
        CHECK_FALSE(msg::Ballot{1, 0}.zero());
    }

    TEST_CASE("only no-op, intra and prepare entries are sequenced")
    {
        CHECK(msg::phase_sequenced(msg::Phase::Noop));
        CHECK(msg::phase_sequenced(msg::Phase::Intra));
        CHECK(msg::phase_sequenced(msg::Phase::Prep));
        CHECK_FALSE(msg::phase_sequenced(msg::Phase::Cmt));
        CHECK_FALSE(msg::phase_sequenced(msg::Phase::Abrt));
        CHECK(msg::phase_name(msg::Phase::Prep) == "P");
        CHECK(msg::phase_name(msg::Phase::Cmt) == "C");
        CHECK(msg::phase_name(msg::Phase::Abrt) == "A");
        CHECK(msg::phase_name(msg::Phase::Intra) == "I");
    }

    TEST_CASE("administrative kinds sort after every protocol kind")
    {
        CHECK(msg::is_admin(msg::Kind::AdminFlush));
        CHECK(msg::is_admin(msg::Kind::AdminReply));
        CHECK_FALSE(msg::is_admin(msg::Kind::TPCDecision));
        CHECK_FALSE(msg::is_admin(msg::Kind::Request));
    }
}
