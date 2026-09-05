#include "testcase/testcase.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <format>
#include <fstream>
#include <sstream>

namespace pb::testcase {
namespace {

std::string trim(std::string_view s) {
    const auto is_space = [](unsigned char c) { return std::isspace(c) != 0; };
    std::size_t b = 0;
    while (b < s.size() && is_space(static_cast<unsigned char>(s[b]))) ++b;
    std::size_t e = s.size();
    while (e > b && is_space(static_cast<unsigned char>(s[e - 1]))) --e;
    return std::string(s.substr(b, e - b));
}

bool equal_fold(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

std::vector<std::string> split(std::string_view s, char sep) {
    std::vector<std::string> out;
    std::size_t start = 0;
    for (std::size_t i = 0; i <= s.size(); ++i) {
        if (i == s.size() || s[i] == sep) {
            out.emplace_back(s.substr(start, i - start));
            start = i + 1;
        }
    }
    return out;
}

// split_csv_line splits one CSV record, honouring double quotes and the ""
// escape. The test files quote the transaction and live-node cells because they
// contain commas.
std::vector<std::string> split_csv_line(std::string_view line) {
    std::vector<std::string> fields;
    std::string cur;
    bool in_quotes = false;
    for (std::size_t i = 0; i < line.size(); ++i) {
        const char ch = line[i];
        if (in_quotes) {
            if (ch == '"') {
                if (i + 1 < line.size() && line[i + 1] == '"') {
                    cur.push_back('"');
                    ++i;
                } else {
                    in_quotes = false;
                }
            } else {
                cur.push_back(ch);
            }
        } else if (ch == '"') {
            in_quotes = true;
        } else if (ch == ',') {
            fields.push_back(cur);
            cur.clear();
        } else {
            cur.push_back(ch);
        }
    }
    fields.push_back(cur);
    return fields;
}

std::expected<int, std::string> to_int(const std::string& s) {
    int v = 0;
    const auto* first = s.data();
    const auto* last = s.data() + s.size();
    if (!s.empty() && s.front() == '+') ++first;
    const auto res = std::from_chars(first, last, v);
    if (res.ec != std::errc{} || res.ptr != last) {
        return std::unexpected(std::format("{:?} is not a number", s));
    }
    return v;
}

std::expected<std::vector<std::string>, std::string> parse_nodes(const std::string& cell) {
    std::string s = trim(cell);
    if (s.empty()) return std::vector<std::string>{};
    if (!s.empty() && s.front() == '[') s.erase(s.begin());
    if (!s.empty() && s.back() == ']') s.pop_back();
    std::vector<std::string> out;
    for (const auto& raw : split(s, ',')) {
        const std::string p = trim(raw);
        if (p.empty()) continue;
        if (msg::node_index(p) == 0) return std::unexpected(std::format("bad node name {:?}", p));
        out.push_back(p);
    }
    return out;
}

}  // namespace

std::string Step::str() const { return fail_leader ? "LF" : txn.str(); }

std::expected<msg::Txn, std::string> parse_txn(const std::string& cell) {
    std::string s = trim(cell);
    if (!s.empty() && s.front() == '(') s.erase(s.begin());
    if (!s.empty() && s.back() == ')') s.pop_back();
    const auto parts = split(s, ',');
    if (parts.size() != 3) return std::unexpected(std::format("bad transaction {:?}", cell));
    const std::string from = trim(parts[0]);
    const std::string to = trim(parts[1]);
    auto amt = to_int(trim(parts[2]));
    if (!amt) return std::unexpected(std::format("bad amount in {:?}", cell));
    if (from.empty() || to.empty()) return std::unexpected(std::format("bad transaction {:?}", cell));
    return msg::Txn{from, to, *amt};
}

std::expected<std::vector<Set>, std::string> parse(const std::string& text) {
    std::vector<Set> sets;
    std::istringstream in(text);
    std::string line;
    int row = 0;
    Set* cur = nullptr;
    while (std::getline(in, line)) {
        ++row;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const auto fields = split_csv_line(line);
        const auto col = [&](std::size_t j) -> std::string {
            return j < fields.size() ? trim(fields[j]) : std::string{};
        };
        const std::string set_cell = col(0);
        const std::string txn_cell = col(1);
        const std::string live_cell = col(2);
        if (row == 1 && equal_fold(set_cell, "Set Number")) continue;  // header
        if (set_cell.empty() && txn_cell.empty() && live_cell.empty()) continue;

        if (!set_cell.empty()) {
            auto num = to_int(set_cell);
            if (!num) return std::unexpected(std::format("row {}: bad set number {:?}", row, set_cell));
            auto live = parse_nodes(live_cell);
            if (!live) return std::unexpected(std::format("row {}: {}", row, live.error()));
            Set s;
            s.number = *num;
            s.live_nodes = *live;
            sets.push_back(std::move(s));
            cur = &sets.back();
        }
        if (cur == nullptr) {
            return std::unexpected(std::format("row {}: transaction before any set number", row));
        }
        // A live-node list may also appear on a continuation row (some files put
        // it beside the second transaction); take it if we have none yet.
        if (set_cell.empty() && !live_cell.empty() && cur->live_nodes.empty()) {
            auto live = parse_nodes(live_cell);
            if (!live) return std::unexpected(std::format("row {}: {}", row, live.error()));
            cur->live_nodes = *live;
        }
        if (txn_cell.empty()) continue;
        if (equal_fold(txn_cell, "LF")) {
            cur->steps.push_back(Step{msg::Txn{}, true});
            continue;
        }
        auto t = parse_txn(txn_cell);
        if (!t) return std::unexpected(std::format("row {}: {}", row, t.error()));
        cur->steps.push_back(Step{*t, false});
    }
    return sets;
}

std::expected<std::vector<Set>, std::string> parse_file(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) return std::unexpected(std::format("cannot open {}", path));
    std::ostringstream ss;
    ss << f.rdbuf();
    return parse(ss.str());
}

}  // namespace pb::testcase
