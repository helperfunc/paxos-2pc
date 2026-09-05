#include "doctest.h"

#include "helpers.hpp"
#include "testcase/testcase.hpp"

namespace {

const char* kSample =
    "Set Number,Transactions,Live Nodes\r\n"
    "1,\"(1001, 1002, 1)\",\"[n1, n2, n3]\"\r\n"
    ",\"(3001, 3002, 1)\",\r\n"
    ",(1002),\r\n"
    "2,\"(1, 2, 1)\",\"[n1, n3]\"\r\n"
    ",F(n2),\r\n"
    ",\"(3, 4, 1)\",\r\n"
    ",R(n2),\r\n"
    ",-3,\r\n";

} // namespace

TEST_SUITE("unit")
{
    TEST_CASE("testcase: every command form parses")
    {
        auto t = testcase::parse_cmd("(1001, 1002, 1)");
        REQUIRE(t.has_value());
        CHECK(t->op == testcase::Op::Transfer);
        CHECK(t->sender == 1001);
        CHECK(t->receiver == 1002);
        CHECK(t->amount == 1);

        auto spaced = testcase::parse_cmd("(163,  164, 1)");
        REQUIRE(spaced.has_value());
        CHECK(spaced->sender == 163);
        CHECK(spaced->receiver == 164);

        auto read = testcase::parse_cmd("(1002)");
        REQUIRE(read.has_value());
        CHECK(read->op == testcase::Op::Read);
        CHECK(read->sender == 1002);

        auto dash = testcase::parse_cmd("-1002");
        REQUIRE(dash.has_value());
        CHECK(dash->op == testcase::Op::Read);
        CHECK(dash->sender == 1002);

        auto fail = testcase::parse_cmd("F(n2)");
        REQUIRE(fail.has_value());
        CHECK(fail->op == testcase::Op::Fail);
        CHECK(fail->node == "n2");

        auto recover = testcase::parse_cmd("R(n9)");
        REQUIRE(recover.has_value());
        CHECK(recover->op == testcase::Op::Recover);
        CHECK(recover->node == "n9");

        auto upper = testcase::parse_cmd(" F(N12) ");
        REQUIRE(upper.has_value());
        CHECK(upper->op == testcase::Op::Fail);
        CHECK(upper->node == "n12");

        CHECK_FALSE(testcase::parse_cmd("(1,2)").has_value());
        CHECK_FALSE(testcase::parse_cmd("").has_value());
    }

    TEST_CASE("testcase: the command text is spelled the way the file does")
    {
        CHECK(testcase::parse_cmd("(1001, 1002, 1)")->text() == "(1001, 1002, 1)");
        CHECK(testcase::parse_cmd("-1002")->text() == "(1002)");
        CHECK(testcase::parse_cmd("F(n2)")->text() == "F(n2)");
    }

    TEST_CASE("testcase: sets, live nodes and segments")
    {
        auto sets = testcase::parse(kSample);
        REQUIRE(sets.has_value());
        REQUIRE(sets->size() == 2);
        CHECK((*sets)[0].number == 1);
        CHECK((*sets)[0].cmds.size() == 3);
        CHECK((*sets)[0].live == std::vector<std::string>{"n1", "n2", "n3"});
        REQUIRE((*sets)[1].cmds.size() == 5);
        CHECK((*sets)[1].cmds[4].op == testcase::Op::Read);
        CHECK((*sets)[1].cmds[4].sender == 3);

        // (1,2,1) | F(n2) | (3,4,1) | R(n2) | -3
        const auto segs = (*sets)[1].segments();
        REQUIRE(segs.size() == 3);
        CHECK(segs[0].txns.size() == 1);
        REQUIRE(segs[0].after.size() == 1);
        CHECK(segs[0].after[0].op == testcase::Op::Fail);
        CHECK(segs[1].txns.size() == 1);
        REQUIRE(segs[1].after.size() == 1);
        CHECK(segs[1].after[0].op == testcase::Op::Recover);
        CHECK(segs[2].txns.size() == 1);
        CHECK(segs[2].after.empty());
    }

    TEST_CASE("testcase: an empty live column means every node")
    {
        testcase::Set s;
        s.live = {"n1", "n4"};
        const auto m = s.live_set(9);
        CHECK(m.at("n1"));
        CHECK(m.at("n4"));
        CHECK_FALSE(m.contains("n2"));
        const auto all = testcase::Set{}.live_set(4);
        CHECK(all.size() == 4);
        CHECK(all.at("n3"));
    }

    TEST_CASE("testcase: the project's own files load")
    {
        for (const char* f : {"testcases.csv", "testcases_new.csv", "demo.csv"}) {
            auto sets = testcase::load(test::data_file(f));
            REQUIRE_MESSAGE(sets.has_value(), f);
            CHECK(!sets->empty());
            for (const auto& s : *sets) {
                CHECK_MESSAGE(!s.cmds.empty(), f);
            }
        }
    }

    TEST_CASE("testcase: the 5x5 set is present and complete")
    {
        auto sets = testcase::load(test::data_file("testcases_new.csv"));
        REQUIRE(sets.has_value());
        const testcase::Set* fifteen = nullptr;
        for (const auto& s : *sets) {
            if (s.number == 15) {
                fifteen = &s;
            }
        }
        REQUIRE(fifteen != nullptr);
        CHECK(fifteen->cmds.size() == 10);
        CHECK(fifteen->live.size() == 15);
        CHECK(fifteen->cmds.front().sender == 1);
        CHECK(fifteen->cmds.front().receiver == 1801);
    }
}
