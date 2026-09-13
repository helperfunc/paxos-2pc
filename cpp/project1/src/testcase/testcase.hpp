// Parser for the assignment's CSV test-input format.
//
// The file has three columns: "Set Number", "Transactions" and "Live Nodes".
// Only the first row of a set carries the set number and the live-node list;
// the remaining rows leave those cells empty. A transaction cell holds a triple
// such as "(A, B, 3)" (whitespace anywhere is ignored), and the literal token
// "LF" instead means "fail the current leader at this point in the set".
#pragma once

#include <expected>
#include <string>
#include <vector>

#include "msg/msg.hpp"

namespace pb::testcase {

// Step is one row inside a set: either a transaction or a leader failure.
struct Step {
    msg::Txn txn;
    bool fail_leader = false;

    [[nodiscard]] std::string str() const;
};

// Set is one test case: an ordered list of steps plus the nodes connected for
// its whole duration.
struct Set {
    int number = 0;
    std::vector<Step> steps;
    std::vector<std::string> live_nodes;
};

std::expected<std::vector<Set>, std::string> parse(const std::string& text);
std::expected<std::vector<Set>, std::string> parse_file(const std::string& path);

// parse_txn parses a "(S, R, amt)" triple.
std::expected<msg::Txn, std::string> parse_txn(const std::string& cell);

}  // namespace pb::testcase
