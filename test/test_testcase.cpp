#include "doctest.h"

#include "helpers.hpp"
#include "testcase/testcase.hpp"

#include <cstdint>
#include <string>
#include <vector>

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

    // The syntax the specification's bonus 1 gives for the consistency level,
    // in every shape a command can take.
    TEST_CASE("testcase: a command may name its consistency level")
    {
        struct Case {
            const char* in;
            testcase::Op op;
            int sender;
            int receiver;
            std::int64_t amount;
            const char* level;
        };
        const std::vector<Case> cases{
            {"(1, 3001, 5, linearizable)", testcase::Op::Transfer, 1, 3001, 5, "linearizable"},
            {"(1, 3001, 5, sequential)", testcase::Op::Transfer, 1, 3001, 5, "sequential"},
            {"(1, 3001, 5, eventual)", testcase::Op::Transfer, 1, 3001, 5, "eventual"},
            {"(1002, linearizable)", testcase::Op::Read, 1002, 0, 0, "linearizable"},
            {"(1002, sequential)", testcase::Op::Read, 1002, 0, 0, "sequential"},
            {"(1002,eventual)", testcase::Op::Read, 1002, 0, 0, "eventual"},
            {"  ( 1002 ,  EVENTUAL )  ", testcase::Op::Read, 1002, 0, 0, "eventual"},
            {"-1002, sequential", testcase::Op::Read, 1002, 0, 0, "sequential"},
            // No level named: the driver's default applies, so the field stays
            // empty.
            {"(1, 3001, 5)", testcase::Op::Transfer, 1, 3001, 5, ""},
            {"(1002)", testcase::Op::Read, 1002, 0, 0, ""},
            {"-1002", testcase::Op::Read, 1002, 0, 0, ""},
        };
        for (const auto& c : cases) {
            CAPTURE(c.in);
            auto got = testcase::parse_cmd(c.in);
            REQUIRE(got.has_value());
            CHECK(got->op == c.op);
            CHECK(got->sender == c.sender);
            CHECK(got->receiver == c.receiver);
            CHECK(got->amount == c.amount);
            CHECK(got->level == c.level);
        }

        // The rendered form round-trips, which is what the set report prints.
        for (const char* in : {"(1, 3001, 5, eventual)", "(1002, sequential)", "(1, 3001, 5)"}) {
            CAPTURE(in);
            auto c = testcase::parse_cmd(in);
            REQUIRE(c.has_value());
            CHECK(c->text() == in);
            auto again = testcase::parse_cmd(c->text());
            REQUIRE(again.has_value());
            CHECK(again->op == c->op);
            CHECK(again->sender == c->sender);
            CHECK(again->receiver == c->receiver);
            CHECK(again->amount == c->amount);
            CHECK(again->level == c->level);
        }

        CHECK_FALSE(testcase::parse_cmd("(1, 3001, 5, causal)").has_value());
        CHECK_FALSE(testcase::parse_cmd("(1002, causal)").has_value());
    }

    // What makes the supplied test files behave exactly as they did before the
    // levels existed: they name none, so every command in them runs at the
    // default, which is the specification's own behaviour.
    TEST_CASE("testcase: the supplied files name no consistency level")
    {
        for (const char* f : {"testcases.csv", "testcases_new.csv", "demo.csv"}) {
            auto sets = testcase::load(test::data_file(f));
            REQUIRE_MESSAGE(sets.has_value(), f);
            for (const auto& s : *sets) {
                for (const auto& c : s.cmds) {
                    CHECK_MESSAGE(c.level.empty(),
                                  f << " set " << s.number << ": " << c.raw << " names the level "
                                    << c.level);
                }
            }
        }
    }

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
