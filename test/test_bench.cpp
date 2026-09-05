#include "doctest.h"

#include <map>
#include <random>
#include <vector>

#include "bench/bench.hpp"

TEST_SUITE("unit")
{
    TEST_CASE("zipf: skew 0 is a uniform distribution")
    {
        std::mt19937_64 rnd(7);
        bench::Zipf z(100, 0, &rnd);
        std::vector<int> counts(100, 0);
        const int n = 100000;
        for (int i = 0; i < n; ++i) {
            counts[static_cast<std::size_t>(z.next())]++;
        }
        int lo = counts[0];
        int hi = counts[0];
        for (int c : counts) {
            lo = c < lo ? c : lo;
            hi = c > hi ? c : hi;
        }
        CHECK(lo > 700);
        CHECK(hi < 1300);
    }

    TEST_CASE("zipf: a high theta concentrates on a few hot keys")
    {
        std::mt19937_64 rnd(7);
        bench::Zipf z(1000, 0.99, &rnd);
        std::vector<int> counts(1000, 0);
        const int n = 100000;
        for (int i = 0; i < n; ++i) {
            counts[static_cast<std::size_t>(z.next())]++;
        }
        int hot = 0;
        for (int i = 0; i < 10; ++i) {
            hot += counts[static_cast<std::size_t>(i)];
        }
        CHECK(hot >= n / 4);
        CHECK(counts[0] > counts[999]);
    }

    TEST_CASE("zipf: every draw stays in range")
    {
        for (double theta : {0.0, 0.5, 0.9, 0.99, 1.5}) {
            std::mt19937_64 rnd(3);
            bench::Zipf z(37, theta, &rnd);
            bool in_range = true;
            for (int i = 0; i < 5000; ++i) {
                const int v = z.next();
                in_range = in_range && v >= 0 && v < 37;
            }
            CHECK_MESSAGE(in_range, "theta " << theta << " produced an out-of-range draw");
        }
    }

    TEST_CASE("generator: the read and cross-shard shares are honoured")
    {
        msg::Config cfg;
        cfg.clusters = 3;
        cfg.per_cluster = 3;
        cfg.items = 9000;
        bench::Params p;
        p.n = 4000;
        p.read_pct = 25;
        p.cross_pct = 40;
        p.skew = 0;
        p.items = 9000;
        p.clusters = 3;
        p.seed = 11;
        bench::Generator g(p);
        const auto ops = g.all();
        const auto mix = bench::describe(ops, cfg);
        CHECK(mix.reads + mix.intra + mix.cross == 4000);
        CHECK(mix.reads > 850);
        CHECK(mix.reads < 1150);
        // 40 % of the 75 % read-write share is about 30 % of the total.
        CHECK(mix.cross > 1000);
        CHECK(mix.cross < 1400);
        bool distinct = true;
        bool labelled = true;
        for (const auto& o : ops) {
            if (o.read_only) {
                continue;
            }
            distinct = distinct && o.sender != o.receiver;
            const bool same_shard = cfg.cluster_of(o.sender) == cfg.cluster_of(o.receiver);
            labelled = labelled && (same_shard != o.cross);
        }
        CHECK_MESSAGE(distinct, "a transfer must have two distinct records");
        CHECK_MESSAGE(labelled, "an op labelled cross=true must really span two shards");
    }

    TEST_CASE("generator: skew creates hot keys")
    {
        bench::Params p;
        p.n = 20000;
        p.skew = 0.99;
        p.items = 9000;
        p.clusters = 3;
        p.seed = 5;
        bench::Generator g(p);
        std::map<int, int> counts;
        for (const auto& o : g.all()) {
            counts[o.sender]++;
        }
        CHECK(counts.size() < 6000);
        int max = 0;
        for (const auto& [id, c] : counts) {
            (void)id;
            max = c > max ? c : max;
        }
        CHECK(max >= 200);
    }

    TEST_CASE("generator: the same seed produces the same workload")
    {
        bench::Params p;
        p.n = 500;
        p.read_pct = 20;
        p.cross_pct = 30;
        p.skew = 0.8;
        p.items = 9000;
        p.clusters = 3;
        p.seed = 4242;
        const auto a = bench::Generator(p).all();
        const auto b = bench::Generator(p).all();
        REQUIRE(a.size() == b.size());
        bool same = true;
        for (std::size_t i = 0; i < a.size(); ++i) {
            same = same && a[i].sender == b[i].sender && a[i].receiver == b[i].receiver
                   && a[i].read_only == b[i].read_only;
        }
        CHECK_MESSAGE(same, "the same seed must produce the same workload");
    }
}
