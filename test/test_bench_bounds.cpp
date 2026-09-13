#include "doctest.h"
#include "bench/bench.hpp"

#include <limits>

TEST_SUITE("unit") {
    TEST_CASE("benchmark uniform sampling weights item populations rather than shard counts") {
        for (const std::string mode : {"read", "intra", "cross"}) {
            bench::Params p;
            p.n = 100000; p.items = 10; p.clusters = 3; p.seed = 71;
            if (mode == "read") { p.read_pct = 100; }
            if (mode == "cross") { p.cross_pct = 100; }
            bench::Generator g(p);
            int first_six = 0, from_first = 0, to_last = 0;
            for (const auto& op : g.all()) {
                if (op.sender <= 6) { ++first_six; }
                if (mode == "cross" && op.sender <= 3) {
                    ++from_first;
                    if (op.receiver >= 7) { ++to_last; }
                }
            }
            CAPTURE(mode);
            CHECK(first_six >= 59000);
            CHECK(first_six <= 61000);
            if (mode == "cross") {
                CHECK(to_last * 100 >= from_first * 55);
                CHECK(to_last * 100 <= from_first * 59);
            }
        }
    }

    TEST_CASE("benchmark bounds: remainder items and singleton shards preserve the requested mix") {
        for (const int items : {1, 3, 5, 10, 13}) {
            for (const int clusters : {1, 3, 5}) {
                for (const int cross : {0, 100}) {
                    for (const int read : {0, 100}) {
                        bench::Params p;
                        p.n = 1000; p.items = items; p.clusters = clusters;
                        p.cross_pct = cross; p.read_pct = read; p.skew = .9; p.seed = 21;
                        bench::Generator g(p);
                        if (!g.error().empty()) { continue; }
                        msg::Config cfg;
                        cfg.items = items; cfg.clusters = clusters;
                        for (const auto& op : g.all()) {
                            REQUIRE(op.sender >= 1);
                            REQUIRE(op.sender <= items);
                            if (!op.read_only) {
                                REQUIRE(op.receiver >= 1);
                                REQUIRE(op.receiver <= items);
                                REQUIRE(op.receiver != op.sender);
                                REQUIRE(op.cross == (cfg.cluster_of(op.sender) != cfg.cluster_of(op.receiver)));
                            }
                        }
                    }
                }
            }
        }
        bench::Params p;
        p.n = 3000; p.items = 10; p.clusters = 3; p.read_pct = 100; p.seed = 5;
        bench::Generator g(p);
        bool seen_last = false;
        for (const auto& op : g.all()) { seen_last = seen_last || op.sender == 10; }
        CHECK(seen_last);
    }

    TEST_CASE("benchmark bounds: impossible workloads report an error before generation") {
        for (const int scenario : {0, 1, 2, 3, 4, 5, 6}) {
            bench::Params p;
            if (scenario == 0) { p.items = 3; p.clusters = 3; }
            if (scenario == 1) { p.items = 1; p.cross_pct = 100; }
            if (scenario == 2) { p.clusters = 1; p.cross_pct = 1; }
            if (scenario == 3) { p.items = -1; }
            if (scenario == 4) { p.read_pct = 101; }
            if (scenario == 5) { p.skew = std::numeric_limits<double>::quiet_NaN(); }
            if (scenario == 6) { p.n = -1; }
            bench::Generator g(p);
            CHECK_FALSE(g.error().empty());
            CHECK(g.all().empty());
            CHECK(g.next().sender == 0);
        }
        bench::Params p;
        p.items = 1; p.clusters = 3; p.read_pct = 100; p.n = 10;
        bench::Generator g(p);
        CHECK(g.error().empty());
        CHECK(g.all().size() == 10);
    }
}
