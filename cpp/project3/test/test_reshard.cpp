#include "doctest.h"

#include "reshard/reshard.hpp"

TEST_SUITE("unit")
{
    // Items 1, 2 and 3 live in c1 and all three trade with item 10, which sits
    // in c2.  Moving 10 into c1 removes every cut edge.
    TEST_CASE("reshard: the obvious move is found")
    {
        const std::vector<std::vector<int>> edges{{1, 10}, {2, 10}, {3, 10}, {1, 2}};
        const std::map<int, int> part{{1, 1}, {2, 1}, {3, 1}, {10, 2}};
        auto h = reshard::build(edges, part, 2);
        h.sizes = {3000, 3000};
        CHECK(reshard::cut(h, h.part) == 3);
        const auto next = reshard::partition(h);
        CHECK(reshard::cut(h, next) == 0);
        const auto moves = reshard::diff(h.part, next);
        REQUIRE(moves.size() == 1);
        CHECK(moves[0].item == 10);
        CHECK(moves[0].from == 2);
        CHECK(moves[0].to == 1);
    }

    TEST_CASE("reshard: an optimal mapping is left alone")
    {
        const std::vector<std::vector<int>> edges{{1, 2}, {2, 3}, {10, 11}};
        const std::map<int, int> part{{1, 1}, {2, 1}, {3, 1}, {10, 2}, {11, 2}};
        auto h = reshard::build(edges, part, 2);
        h.sizes = {3000, 3000};
        CHECK(reshard::cut(h, h.part) == 0);
        CHECK(reshard::diff(h.part, reshard::partition(h)).empty());
    }

    TEST_CASE("reshard: the balance constraint can block a move")
    {
        const std::vector<std::vector<int>> edges{{1, 2}, {1, 3}, {2, 3}};
        const std::map<int, int> part{{1, 1}, {2, 1}, {3, 2}};

        auto tight = reshard::build(edges, part, 2);
        tight.sizes = {5000, 1000};
        tight.tol = 0.1;
        CHECK(reshard::diff(tight.part, reshard::partition(tight)).empty());

        auto loose = reshard::build(edges, part, 2);
        loose.sizes = {3000, 3000};
        loose.tol = 0.1;
        const auto moves = reshard::diff(loose.part, reshard::partition(loose));
        REQUIRE(moves.size() == 1);
        CHECK(moves[0].item == 3);
        CHECK(moves[0].to == 1);
    }

    TEST_CASE("reshard: read-only requests carry no locality information")
    {
        const auto h = reshard::build({{5}, {5, 6}, {7}}, {{5, 1}, {6, 2}, {7, 3}}, 3);
        CHECK(h.edges.size() == 1);
        CHECK_FALSE(h.part.contains(7));
    }

    TEST_CASE("reshard: the partitioner is deterministic")
    {
        const std::vector<std::vector<int>> edges{{1, 10}, {2, 10}, {3, 11}, {4, 11}, {10, 11}};
        const std::map<int, int> part{{1, 1}, {2, 1}, {3, 1}, {4, 1}, {10, 2}, {11, 2}};
        auto h = reshard::build(edges, part, 2);
        h.sizes = {3000, 3000};
        const auto first = reshard::partition(h);
        for (int i = 0; i < 20; ++i) {
            CHECK(reshard::partition(h) == first);
        }
    }

    TEST_CASE("reshard: a three-way workload becomes entirely local")
    {
        std::vector<std::vector<int>> edges;
        std::map<int, int> part;
        for (int i = 1; i <= 20; ++i) {
            part[i] = 1;
        }
        for (int i = 6001; i <= 6005; ++i) {
            part[i] = 3;
            for (int j = 1; j <= 4; ++j) {
                edges.push_back({j, i});
            }
        }
        auto h = reshard::build(edges, part, 3);
        h.sizes = {3000, 3000, 3000};
        const int before = reshard::cut(h, h.part);
        const auto next = reshard::partition(h);
        const int after = reshard::cut(h, next);
        CHECK(after < before);
        CHECK(after == 0);
    }
}
