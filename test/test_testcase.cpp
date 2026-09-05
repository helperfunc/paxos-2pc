// The CSV parser and the attack grammar.
#include "doctest.h"

#include <string>

#include "testcase/testcase.hpp"

TEST_SUITE("unit") {

namespace {
std::string tests_dir() { return std::string(PBFT_PROJECT_DIR) + "/tests/"; }
}  // namespace

TEST_CASE("transactions parse in both forms") {
  auto t = testcase::parse_txn("(A, B, 12)");
  REQUIRE(t.has_value());
  CHECK(t->type == msg::ReqType::kTransfer);
  CHECK(t->sender == "A");
  CHECK(t->receiver == "B");
  CHECK(t->amount == 12);
  CHECK(t->client() == "A");

  auto r = testcase::parse_txn("(E)");
  REQUIRE(r.has_value());
  CHECK(r->type == msg::ReqType::kRead);
  CHECK(r->sender == "E");
  CHECK(r->str() == "(E)");

  CHECK_FALSE(testcase::parse_txn("A, B, 1").has_value());
  CHECK_FALSE(testcase::parse_txn("(A, B)").has_value());
}

TEST_CASE("the attack grammar covers every behaviour and every spelling") {
  auto a = testcase::parse_attacks("[time; dark(n6); equivocation(n7)]");
  REQUIRE(a.has_value());
  CHECK(a->time);
  CHECK(a->dark == std::vector<std::string>{"n6"});
  CHECK(a->equiv == std::vector<std::string>{"n7"});
  CHECK_FALSE(a->sign);
  CHECK_FALSE(a->crash);
  CHECK(a->any());

  auto b = testcase::parse_attacks("[equivocation(n5, n6)]");
  REQUIRE(b.has_value());
  CHECK(b->equiv == std::vector<std::string>{"n5", "n6"});

  auto c = testcase::parse_attacks("[crash]");
  REQUIRE(c.has_value());
  CHECK(c->crash);

  auto d = testcase::parse_attacks("[sign]");
  REQUIRE(d.has_value());
  CHECK(d->sign);

  auto empty = testcase::parse_attacks("[]");
  REQUIRE(empty.has_value());
  CHECK_FALSE(empty->any());

  CHECK_FALSE(testcase::parse_attacks("[dark]").has_value());
  CHECK_FALSE(testcase::parse_attacks("[equivocation]").has_value());
  CHECK_FALSE(testcase::parse_attacks("[teleport]").has_value());
  CHECK_FALSE(testcase::parse_attacks("[dark(n9)]").has_value());
  CHECK_FALSE(testcase::parse_attacks("time").has_value());
}

TEST_CASE("node lists parse") {
  auto l = testcase::parse_node_list("[n1, n2, n7]");
  REQUIRE(l.has_value());
  CHECK(*l == std::vector<std::string>{"n1", "n2", "n7"});
  auto e = testcase::parse_node_list("[]");
  REQUIRE(e.has_value());
  CHECK(e->empty());
  CHECK_FALSE(testcase::parse_node_list("[n8]").has_value());
  CHECK_FALSE(testcase::parse_node_list("n1").has_value());
}

TEST_CASE("the official test file parses into ten sets") {
  auto sets = testcase::load(tests_dir() + "testcases.csv");
  REQUIRE(sets.has_value());
  REQUIRE(sets->size() == 10);

  const auto& s1 = (*sets)[0];
  CHECK(s1.number == 1);
  CHECK(s1.txns.size() == 5);
  CHECK(s1.live.size() == 7);
  CHECK(s1.byzantine.empty());
  CHECK(s1.txns.back().type == msg::ReqType::kRead);

  const auto& s2 = (*sets)[1];
  CHECK(s2.live == std::vector<std::string>{"n1", "n2", "n3", "n4", "n5"});
  CHECK(s2.txns[0].amount == 12);

  const auto& s5 = (*sets)[4];
  CHECK(s5.byzantine == std::vector<std::string>{"n1"});
  CHECK(s5.attacks.equiv == std::vector<std::string>{"n6", "n7"});

  const auto& s6 = (*sets)[5];
  CHECK(s6.attacks.time);
  CHECK(s6.attacks.dark == std::vector<std::string>{"n6"});
  CHECK(s6.attacks.equiv == std::vector<std::string>{"n7"});

  const auto& s9 = (*sets)[8];
  CHECK(s9.byzantine == std::vector<std::string>{"n1", "n2"});
  CHECK(s9.attacks.crash);
  CHECK(s9.is_byzantine("n2"));
  CHECK(s9.is_live("n7"));

  const auto& s10 = (*sets)[9];
  CHECK(s10.txns.size() == 50);
  CHECK(s10.attacks.dark == std::vector<std::string>{"n1", "n2"});
}

TEST_CASE("the demo file parses into five sets") {
  auto sets = testcase::load(tests_dir() + "demo.csv");
  REQUIRE(sets.has_value());
  REQUIRE(sets->size() == 5);
  CHECK((*sets)[0].txns.size() == 10);
  CHECK((*sets)[4].txns.size() == 20);
}

TEST_CASE("a quoted field containing commas stays one field") {
  const auto rows = testcase::read_csv("1,\"(A, B, 1)\",\"[n1, n2]\",[],[]\n");
  REQUIRE(rows.size() == 1);
  REQUIRE(rows[0].size() == 5);
  CHECK(rows[0][1] == "(A, B, 1)");
  CHECK(rows[0][2] == "[n1, n2]");
}

}  // TEST_SUITE
