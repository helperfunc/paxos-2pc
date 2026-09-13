#include "testcase/testcase.hpp"

#include <algorithm>
#include <cctype>
#include <format>
#include <fstream>
#include <regex>
#include <sstream>

namespace testcase {
namespace {

std::string trim(std::string_view s) {
  std::size_t a = 0;
  std::size_t b = s.size();
  while (a < b && std::isspace(static_cast<unsigned char>(s[a])) != 0) ++a;
  while (b > a && std::isspace(static_cast<unsigned char>(s[b - 1])) != 0) --b;
  return std::string(s.substr(a, b - a));
}

bool equal_fold(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (std::size_t i = 0; i < a.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(a[i])) != std::tolower(static_cast<unsigned char>(b[i]))) return false;
  }
  return true;
}

std::string lower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
  return s;
}

const std::regex& transfer_re() {
  static const std::regex re(R"(^\(\s*([A-Za-z]+)\s*,\s*([A-Za-z]+)\s*,\s*(-?\d+)\s*\)$)");
  return re;
}
const std::regex& read_re() {
  static const std::regex re(R"(^\(\s*([A-Za-z]+)\s*\)$)");
  return re;
}
const std::regex& attack_re() {
  static const std::regex re(R"(^([A-Za-z-]+)\s*(?:\(([^)]*)\))?$)");
  return re;
}
const std::regex& node_re() {
  static const std::regex re("^n[1-7]$");
  return re;
}

std::vector<std::string> split(const std::string& s, char sep) {
  std::vector<std::string> out;
  std::string cur;
  for (char ch : s) {
    if (ch == sep) {
      out.push_back(cur);
      cur.clear();
    } else {
      cur.push_back(ch);
    }
  }
  out.push_back(cur);
  return out;
}

std::expected<std::vector<std::string>, std::string> split_args(const std::string& raw) {
  const std::string s = trim(raw);
  std::vector<std::string> out;
  if (s.empty()) return out;
  for (const auto& part : split(s, ',')) {
    const std::string p = trim(part);
    if (p.empty()) continue;
    if (!std::regex_match(p, node_re())) return std::unexpected(std::format("unrecognised node \"{}\" in attack arguments", p));
    out.push_back(p);
  }
  return out;
}

}  // namespace

std::string Txn::str() const {
  if (type == msg::ReqType::kRead) return std::format("({})", sender);
  return std::format("({}, {}, {})", sender, receiver, amount);
}

bool Set::is_live(const std::string& id) const {
  return std::find(live.begin(), live.end(), id) != live.end();
}

bool Set::is_byzantine(const std::string& id) const {
  return std::find(byzantine.begin(), byzantine.end(), id) != byzantine.end();
}

// read_csv implements just enough of RFC 4180 for these files: comma
// separated fields, double quotes around a field that contains a comma, "" for
// a literal quote, and CRLF or LF line endings. Leading space in a field is
// dropped, matching the Go reader's TrimLeadingSpace.
std::vector<std::vector<std::string>> read_csv(const std::string& body) {
  std::vector<std::vector<std::string>> rows;
  std::vector<std::string> row;
  std::string field;
  bool in_quotes = false;
  bool field_started = false;

  auto end_field = [&] {
    row.push_back(field);
    field.clear();
    field_started = false;
  };
  auto end_row = [&] {
    end_field();
    rows.push_back(row);
    row.clear();
  };

  for (std::size_t i = 0; i < body.size(); ++i) {
    const char ch = body[i];
    if (in_quotes) {
      if (ch == '"') {
        if (i + 1 < body.size() && body[i + 1] == '"') {
          field.push_back('"');
          ++i;
        } else {
          in_quotes = false;
        }
      } else {
        field.push_back(ch);
      }
      continue;
    }
    if (ch == '"' && !field_started) {
      in_quotes = true;
      field_started = true;
      continue;
    }
    if (ch == ',') {
      end_field();
      continue;
    }
    if (ch == '\r') continue;
    if (ch == '\n') {
      end_row();
      continue;
    }
    if (!field_started && ch == ' ') continue;  // TrimLeadingSpace
    field_started = true;
    field.push_back(ch);
  }
  if (!field.empty() || !row.empty() || field_started) end_row();
  // Drop a trailing empty record produced by a final newline.
  while (!rows.empty() && rows.back().size() == 1 && rows.back()[0].empty()) rows.pop_back();
  return rows;
}

std::expected<Txn, std::string> parse_txn(const std::string& raw) {
  const std::string s = trim(raw);
  std::smatch m;
  if (std::regex_match(s, m, transfer_re())) {
    Txn t;
    t.type = msg::ReqType::kTransfer;
    t.sender = m[1].str();
    t.receiver = m[2].str();
    try {
      t.amount = std::stoi(m[3].str());
    } catch (const std::exception&) {
      return std::unexpected(std::format("bad amount in \"{}\"", s));
    }
    return t;
  }
  if (std::regex_match(s, m, read_re())) {
    Txn t;
    t.type = msg::ReqType::kRead;
    t.sender = m[1].str();
    return t;
  }
  return std::unexpected(std::format("unrecognised transaction \"{}\"", s));
}

std::expected<std::vector<std::string>, std::string> parse_node_list(const std::string& raw) {
  const std::string s = trim(raw);
  std::vector<std::string> out;
  if (s.empty()) return out;
  if (s.front() != '[' || s.back() != ']')
    return std::unexpected(std::format("expected a bracketed list, got \"{}\"", s));
  const std::string body = trim(s.substr(1, s.size() - 2));
  if (body.empty()) return out;
  for (const auto& part : split(body, ',')) {
    const std::string p = trim(part);
    if (p.empty()) continue;
    if (!std::regex_match(p, node_re())) return std::unexpected(std::format("unrecognised node \"{}\"", p));
    out.push_back(p);
  }
  return out;
}

std::expected<msg::AttackSpec, std::string> parse_attacks(const std::string& raw) {
  msg::AttackSpec spec;
  const std::string s = trim(raw);
  if (s.empty() || s == "[]") return spec;
  if (s.front() != '[' || s.back() != ']')
    return std::unexpected(std::format("expected a bracketed list, got \"{}\"", s));
  const std::string body = trim(s.substr(1, s.size() - 2));
  if (body.empty()) return spec;
  for (const auto& part : split(body, ';')) {
    const std::string p = trim(part);
    if (p.empty()) continue;
    std::smatch m;
    if (!std::regex_match(p, m, attack_re())) return std::unexpected(std::format("unrecognised attack \"{}\"", p));
    const std::string name = lower(m[1].str());
    auto args = split_args(m[2].matched ? m[2].str() : std::string());
    if (!args) return std::unexpected(args.error());
    if (name == "sign") {
      spec.sign = true;
    } else if (name == "crash") {
      spec.crash = true;
    } else if (name == "time" || name == "timing") {
      spec.time = true;
    } else if (name == "dark" || name == "in-dark" || name == "indark") {
      if (args->empty()) return std::unexpected(std::string("dark attack needs at least one target"));
      spec.dark.insert(spec.dark.end(), args->begin(), args->end());
    } else if (name == "equivocation" || name == "equivocate") {
      if (args->empty()) return std::unexpected(std::string("equivocation attack needs at least one target"));
      spec.equiv.insert(spec.equiv.end(), args->begin(), args->end());
    } else {
      return std::unexpected(std::format("unknown attack \"{}\"", name));
    }
  }
  return spec;
}

std::expected<std::vector<Set>, std::string> parse(const std::string& body) {
  const auto rows = read_csv(body);
  std::vector<Set> sets;
  bool have_current = false;
  for (std::size_t i = 0; i < rows.size(); ++i) {
    const auto& row = rows[i];
    if (i == 0 && !row.empty() && equal_fold(trim(row[0]), "set number")) continue;
    if (row.empty()) continue;
    auto get = [&](std::size_t j) { return j < row.size() ? trim(row[j]) : std::string(); };
    const std::string num = get(0);
    const std::string txn_str = get(1);
    const std::string live_str = get(2);
    const std::string byz_str = get(3);
    const std::string atk_str = get(4);
    if (num.empty() && txn_str.empty()) continue;
    if (!num.empty()) {
      int n = 0;
      try {
        n = std::stoi(num);
      } catch (const std::exception&) {
        return std::unexpected(std::format("row {}: bad set number \"{}\"", i + 1, num));
      }
      auto live = parse_node_list(live_str);
      if (!live) return std::unexpected(std::format("row {}: live: {}", i + 1, live.error()));
      auto byz = parse_node_list(byz_str);
      if (!byz) return std::unexpected(std::format("row {}: byzantine: {}", i + 1, byz.error()));
      auto atk = parse_attacks(atk_str);
      if (!atk) return std::unexpected(std::format("row {}: attack: {}", i + 1, atk.error()));
      Set s;
      s.number = n;
      s.live = std::move(*live);
      s.byzantine = std::move(*byz);
      s.attacks = std::move(*atk);
      s.attack_raw = atk_str;
      sets.push_back(std::move(s));
      have_current = true;
    }
    if (!have_current) return std::unexpected(std::format("row {}: transaction before any set number", i + 1));
    if (!txn_str.empty()) {
      auto t = parse_txn(txn_str);
      if (!t) return std::unexpected(std::format("row {}: {}", i + 1, t.error()));
      sets.back().txns.push_back(std::move(*t));
    }
  }
  return sets;
}

std::expected<std::vector<Set>, std::string> load(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  if (!f) return std::unexpected(std::format("cannot open {}", path));
  std::ostringstream ss;
  ss << f.rdbuf();
  return parse(ss.str());
}

}  // namespace testcase
