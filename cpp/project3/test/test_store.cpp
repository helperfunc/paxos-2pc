#include "doctest.h"

#include <filesystem>

#include "helpers.hpp"
#include "store/store.hpp"

TEST_SUITE("unit")
{
    TEST_CASE("store: seeding, reading, applying and the modified set")
    {
        test::TempDir dir;
        auto s = store::Store::open(dir.str(), "n1");
        REQUIRE(s.has_value());
        auto& db = **s;

        // Only the items of this node's shard are seeded.
        db.reset(30, 10, [](int id) { return id <= 10; });
        CHECK(db.get(1).value_or(-1) == 10);
        CHECK(db.get(10).value_or(-1) == 10);
        CHECK_FALSE(db.get(11).has_value());
        CHECK(db.total() == 100);
        CHECK(db.modified().empty());

        db.apply({{1, -1}, {2, 1}});
        CHECK(db.get(1).value_or(-1) == 9);
        CHECK(db.get(2).value_or(-1) == 11);
        CHECK(db.total() == 100);
        CHECK(db.modified() == std::vector<int>{1, 2});

        // The file really holds the data: it is on disk and not empty.
        CHECK(std::filesystem::exists(db.path()));
        CHECK(std::filesystem::file_size(db.path()) > 0);
    }

    TEST_CASE("store: reset is the flush operation")
    {
        test::TempDir dir;
        auto s = store::Store::open(dir.str(), "n2");
        REQUIRE(s.has_value());
        auto& db = **s;
        db.reset(20, 10, nullptr);
        db.apply({{3, 5}});
        CHECK(db.get(3).value_or(-1) == 15);
        db.reset(20, 10, nullptr);
        CHECK(db.get(3).value_or(-1) == 10);
        CHECK(db.modified().empty());
        CHECK(db.total() == 200);
    }

    TEST_CASE("store: put and delete are the resharding paths")
    {
        test::TempDir dir;
        auto s = store::Store::open(dir.str(), "n3");
        REQUIRE(s.has_value());
        auto& db = **s;
        db.reset(10, 10, nullptr);
        db.put({{99, 42}});
        CHECK(db.get(99).value_or(-1) == 42);
        CHECK(db.total() == 142);
        db.del({99, 1});
        CHECK_FALSE(db.get(99).has_value());
        CHECK_FALSE(db.get(1).has_value());
        CHECK(db.total() == 90);
    }

    TEST_CASE("store: a large shard is seeded and summed correctly")
    {
        test::TempDir dir;
        auto s = store::Store::open(dir.str(), "n4");
        REQUIRE(s.has_value());
        auto& db = **s;
        db.reset(9000, 10, [](int id) { return id >= 3001 && id <= 6000; });
        CHECK(db.total() == 30000);
        CHECK_FALSE(db.get(3000).has_value());
        CHECK(db.get(3001).value_or(-1) == 10);
        CHECK(db.get(6000).value_or(-1) == 10);
        CHECK_FALSE(db.get(6001).has_value());
    }
}
