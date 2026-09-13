// CSV parser tests, including the two real test files.
#include "doctest/doctest.h"
#include "testcase/testcase.hpp"

using namespace pb;

namespace {
std::string tests_dir() { return PB_TESTS_DIR; }
}  // namespace

TEST_SUITE("testcase") {

TEST_CASE("a set header carries the number and the live-node list") {
    const std::string csv =
        "Set Number,Transactions,Live Nodes\n"
        "1,\"(A, J, 3)\",\"[n1, n2, n3, n4, n5]\"\n"
        ",\"(C, D, 1)\",\n"
        "2,\"(B, I, 2)\",\"[n1,n2]\"\n"
        ",LF,\n"
        ",\"(J , C, 4)\",\n";
    auto sets = testcase::parse(csv);
    REQUIRE(sets.has_value());
    REQUIRE(sets->size() == 2);

    CHECK((*sets)[0].number == 1);
    CHECK((*sets)[0].live_nodes == std::vector<std::string>{"n1", "n2", "n3", "n4", "n5"});
    REQUIRE((*sets)[0].steps.size() == 2);
    CHECK((*sets)[0].steps[0].txn == msg::Txn{"A", "J", 3});
    CHECK((*sets)[0].steps[1].txn == msg::Txn{"C", "D", 1});

    CHECK((*sets)[1].number == 2);
    CHECK((*sets)[1].live_nodes == std::vector<std::string>{"n1", "n2"});
    REQUIRE((*sets)[1].steps.size() == 3);
    CHECK((*sets)[1].steps[1].fail_leader);
    CHECK((*sets)[1].steps[1].str() == "LF");
    CHECK((*sets)[1].steps[2].txn == msg::Txn{"J", "C", 4});
}

TEST_CASE("whitespace anywhere in a transaction is ignored") {
    auto t = testcase::parse_txn("( A , J , 1 )");
    REQUIRE(t.has_value());
    CHECK(*t == msg::Txn{"A", "J", 1});
}

TEST_CASE("malformed input is reported, not guessed at") {
    CHECK_FALSE(testcase::parse_txn("(A, J)").has_value());
    CHECK_FALSE(testcase::parse_txn("(A, J, x)").has_value());
    CHECK_FALSE(testcase::parse_txn("(, J, 1)").has_value());
    CHECK_FALSE(testcase::parse("x,\"(A, B, 1)\",\n").has_value());
    CHECK_FALSE(testcase::parse("1,\"(A, B, 1)\",\"[q9]\"\n").has_value());
    CHECK_FALSE(testcase::parse(",\"(A, B, 1)\",\n").has_value());
}

TEST_CASE("testcases.csv parses into the ten documented sets") {
    auto sets = testcase::parse_file(tests_dir() + "/testcases.csv");
    REQUIRE(sets.has_value());
    REQUIRE(sets->size() == 10);
    CHECK((*sets)[0].steps.size() == 5);
    CHECK((*sets)[4].live_nodes == std::vector<std::string>{"n1", "n2"});
    // Set 6 has one LF between the first and the second transaction.
    REQUIRE((*sets)[5].steps.size() == 4);
    CHECK((*sets)[5].steps[1].fail_leader);
    // Set 9 has two LFs.
    int lfs = 0;
    for (const auto& st : (*sets)[8].steps) {
        if (st.fail_leader) ++lfs;
    }
    CHECK(lfs == 2);
    // Set 10 is fifty transactions and no failure.
    CHECK((*sets)[9].steps.size() == 50);
}

TEST_CASE("demo.csv parses into four sets with three LF rows") {
    auto sets = testcase::parse_file(tests_dir() + "/demo.csv");
    REQUIRE(sets.has_value());
    REQUIRE(sets->size() == 4);
    int lfs = 0;
    for (const auto& s : *sets) {
        for (const auto& st : s.steps) {
            if (st.fail_leader) ++lfs;
        }
    }
    CHECK(lfs == 3);
    CHECK((*sets)[3].live_nodes == std::vector<std::string>{"n1", "n2", "n3", "n5"});
}

TEST_CASE("a missing file is an error") {
    CHECK_FALSE(testcase::parse_file(tests_dir() + "/does-not-exist.csv").has_value());
}

}  // TEST_SUITE
