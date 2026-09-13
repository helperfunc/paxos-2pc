// The CSV test files, including the attack grammar in the last column.
//
// A row whose first column is non-empty starts a new set; following rows with
// an empty first column add transactions to it. The attack column is a
// bracketed, semicolon-separated list, e.g. "[time; dark(n6); equivocation(n7)]".
#pragma once

#include <expected>
#include <string>
#include <vector>

#include "msg/control.hpp"
#include "msg/msg.hpp"

namespace testcase {

// Txn is one row of the transactions column.
struct Txn {
  msg::ReqType type = msg::ReqType::kTransfer;
  std::string sender;
  std::string receiver;
  int amount = 0;

  // The client that issues the transaction: the sender in both forms.
  const std::string& client() const { return sender; }
  std::string str() const;
};

// Set is one test case.
struct Set {
  int number = 0;
  std::vector<Txn> txns;
  std::vector<std::string> live;
  std::vector<std::string> byzantine;
  msg::AttackSpec attacks;
  std::string attack_raw;

  bool is_live(const std::string& id) const;
  bool is_byzantine(const std::string& id) const;
};

// load reads and parses a test file.
std::expected<std::vector<Set>, std::string> load(const std::string& path);

// parse reads the CSV body.
std::expected<std::vector<Set>, std::string> parse(const std::string& body);

// parse_txn parses "(A, B, 1)" or "(E)".
std::expected<Txn, std::string> parse_txn(const std::string& s);

// parse_attacks parses the attack column.
std::expected<msg::AttackSpec, std::string> parse_attacks(const std::string& s);

// parse_node_list parses "[n1, n2, n3]" and "[]".
std::expected<std::vector<std::string>, std::string> parse_node_list(const std::string& s);

// read_csv splits a CSV body into records of fields, honouring quoted fields.
std::vector<std::vector<std::string>> read_csv(const std::string& body);

}  // namespace testcase
