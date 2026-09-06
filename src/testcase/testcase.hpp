// The CSV test-file parser.
//
// A file has three columns: set number, one command, and (on the first row of
// a set) the list of live nodes.  Commands come in four shapes:
//
//     (sender, receiver, amount)   a transfer
//     (sender)                     a read-only balance request
//     -sender                      a read-only balance request (alternate form)
//     F(ni) / R(ni)                fail or recover a node
//
// A transfer or a read may name the consistency level it wants as a final
// field, as the specification's bonus 1 spells it:
//
//     (sender, receiver, amount, linearizable)
//     (sender, sequential)
//
// Only those three may be named.  When the level is left out the driver's
// default applies, and that default is msg::kUnspecified -- the behaviour the
// project specification asks for -- so a file that names no level anywhere
// runs exactly as it did before the levels existed.
#pragma once

#include <cstdint>
#include <expected>
#include <map>
#include <string>
#include <vector>

namespace testcase {

enum class Op { Transfer, Read, Fail, Recover };

// Cmd is a single row of a set.
struct Cmd {
    Op op = Op::Transfer;
    int sender = 0;
    int receiver = 0;
    std::int64_t amount = 0;
    std::string node;
    std::string raw;

    // level is the consistency level the row asked for, or "" when the row
    // named none and the driver's default applies.
    std::string level;

    // text renders the command the way the input file spells it.
    std::string text() const;
};

// Segment is a run of transactions delimited by failure/recovery commands.
// The project requires the transactions before an F or R to be processed to
// completion before the F or R is applied.
struct Segment {
    std::vector<Cmd> txns;
    std::vector<Cmd> after; // the F/R commands that follow this batch
};

// Set is one test case.
struct Set {
    int number = 0;
    std::vector<std::string> live;
    std::vector<Cmd> cmds;

    std::vector<Segment> segments() const;
    // live_set turns the live-node column into a lookup table; an empty
    // column means every node is live.
    std::map<std::string, bool> live_set(int total) const;
};

std::expected<Cmd, std::string> parse_cmd(const std::string& s);
std::expected<std::vector<Set>, std::string> parse(const std::string& content);
std::expected<std::vector<Set>, std::string> load(const std::string& path);

// parse_csv splits RFC 4180 style content into rows of fields; it is exposed
// for the unit tests.
std::vector<std::vector<std::string>> parse_csv(const std::string& content);

} // namespace testcase
