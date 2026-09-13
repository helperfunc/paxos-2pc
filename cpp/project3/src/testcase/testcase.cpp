#include "testcase/testcase.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <fstream>
#include <sstream>

#include "msg/msg.hpp"

namespace testcase {
namespace {

std::string trim(std::string s)
{
    const auto is_space = [](unsigned char c) { return std::isspace(c) != 0; };
    while (!s.empty() && is_space(static_cast<unsigned char>(s.front()))) {
        s.erase(s.begin());
    }
    while (!s.empty() && is_space(static_cast<unsigned char>(s.back()))) {
        s.pop_back();
    }
    return s;
}

std::string lower(std::string s)
{
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

std::string upper(std::string s)
{
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    return s;
}

bool parse_int(const std::string& s, std::int64_t& out)
{
    const std::string t = trim(s);
    if (t.empty()) {
        return false;
    }
    const char* begin = t.data();
    const char* end = t.data() + t.size();
    if (*begin == '+') {
        ++begin;
    }
    auto [ptr, ec] = std::from_chars(begin, end, out);
    return ec == std::errc() && ptr == end;
}

std::vector<std::string> parse_live(const std::string& field)
{
    std::string s = trim(field);
    if (!s.empty() && s.front() == '[') {
        s.erase(s.begin());
    }
    if (!s.empty() && s.back() == ']') {
        s.pop_back();
    }
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string part;
    while (std::getline(ss, part, ',')) {
        part = trim(part);
        if (!part.empty()) {
            out.push_back(lower(part));
        }
    }
    return out;
}

} // namespace

std::string Cmd::text() const
{
    const std::string suffix = level.empty() ? "" : ", " + level;
    switch (op) {
    case Op::Transfer:
        return "(" + std::to_string(sender) + ", " + std::to_string(receiver) + ", "
               + std::to_string(amount) + suffix + ")";
    case Op::Read:
        return "(" + std::to_string(sender) + suffix + ")";
    case Op::Fail:
        return "F(" + node + ")";
    case Op::Recover:
        return "R(" + node + ")";
    }
    return raw;
}

std::vector<Segment> Set::segments() const
{
    std::vector<Segment> out;
    Segment cur;
    for (const auto& c : cmds) {
        if (c.op == Op::Fail || c.op == Op::Recover) {
            cur.after.push_back(c);
            continue;
        }
        if (!cur.after.empty()) {
            out.push_back(std::move(cur));
            cur = Segment{};
        }
        cur.txns.push_back(c);
    }
    out.push_back(std::move(cur));
    return out;
}

std::map<std::string, bool> Set::live_set(int total) const
{
    std::map<std::string, bool> m;
    if (live.empty()) {
        for (int i = 1; i <= total; ++i) {
            m["n" + std::to_string(i)] = true;
        }
        return m;
    }
    for (const auto& n : live) {
        m[n] = true;
    }
    return m;
}

std::vector<std::vector<std::string>> parse_csv(const std::string& content)
{
    std::vector<std::vector<std::string>> rows;
    std::vector<std::string> row;
    std::string field;
    bool in_quotes = false;
    bool row_started = false;
    const auto end_field = [&] {
        row.push_back(field);
        field.clear();
    };
    const auto end_row = [&] {
        end_field();
        rows.push_back(row);
        row.clear();
        row_started = false;
    };
    for (std::size_t i = 0; i < content.size(); ++i) {
        const char c = content[i];
        row_started = true;
        if (in_quotes) {
            if (c == '"') {
                if (i + 1 < content.size() && content[i + 1] == '"') {
                    field.push_back('"');
                    ++i;
                } else {
                    in_quotes = false;
                }
            } else {
                field.push_back(c);
            }
            continue;
        }
        switch (c) {
        case '"':
            in_quotes = true;
            break;
        case ',':
            end_field();
            break;
        case '\r':
            break;
        case '\n':
            end_row();
            break;
        default:
            field.push_back(c);
            break;
        }
    }
    if (row_started || !field.empty() || !row.empty()) {
        end_row();
    }
    return rows;
}

std::expected<Cmd, std::string> parse_cmd(const std::string& s)
{
    const std::string raw = trim(s);
    Cmd c;
    c.raw = raw;
    if (raw.empty()) {
        return std::unexpected("empty command");
    }
    const std::string up = upper(raw);
    if ((up.starts_with("F(") || up.starts_with("R(")) && raw.back() == ')') {
        c.op = up[0] == 'R' ? Op::Recover : Op::Fail;
        c.node = lower(trim(raw.substr(2, raw.size() - 3)));
        if (c.node.empty()) {
            return std::unexpected("bad node in \"" + raw + "\"");
        }
        return c;
    }
    std::string body = raw;
    if (!body.empty() && body.front() == '(') {
        body.erase(body.begin());
    }
    if (!body.empty() && body.back() == ')') {
        body.pop_back();
    }
    std::vector<std::string> fields;
    {
        std::stringstream ss(body);
        std::string part;
        while (std::getline(ss, part, ',')) {
            fields.push_back(trim(part));
        }
    }
    // A trailing non-numeric field names the consistency level.  Taking it off
    // before the numbers are parsed keeps the error message for a genuinely
    // malformed number intact.
    if (fields.size() > 1) {
        const std::string last = lower(fields.back());
        std::int64_t ignored = 0;
        if (!last.empty() && !parse_int(last, ignored)) {
            if (!msg::is_level(last)) {
                return std::unexpected("unknown consistency level \"" + last + "\" in \"" + raw + "\"");
            }
            c.level = last;
            fields.pop_back();
        }
    }
    // The alternate read-only spelling: a bare negative item id, optionally
    // with a level after it.
    if (fields.size() == 1 && !fields.front().empty() && fields.front().front() == '-') {
        std::int64_t v = 0;
        if (!parse_int(fields.front().substr(1), v)) {
            return std::unexpected("bad read command \"" + raw + "\"");
        }
        c.op = Op::Read;
        c.sender = static_cast<int>(v);
        return c;
    }
    std::vector<std::int64_t> nums;
    for (const auto& part : fields) {
        if (part.empty()) {
            continue;
        }
        std::int64_t v = 0;
        if (!parse_int(part, v)) {
            return std::unexpected("bad number \"" + part + "\" in \"" + raw + "\"");
        }
        nums.push_back(v);
    }
    if (nums.size() == 1) {
        c.op = Op::Read;
        c.sender = static_cast<int>(nums[0] < 0 ? -nums[0] : nums[0]);
        return c;
    }
    if (nums.size() == 3) {
        c.op = Op::Transfer;
        c.sender = static_cast<int>(nums[0]);
        c.receiver = static_cast<int>(nums[1]);
        c.amount = nums[2];
        return c;
    }
    return std::unexpected("unrecognised command \"" + raw + "\"");
}

std::expected<std::vector<Set>, std::string> parse(const std::string& content)
{
    const auto rows = parse_csv(content);
    std::vector<Set> sets;
    bool have_current = false;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        std::vector<std::string> row = rows[i];
        for (auto& f : row) {
            f = trim(f);
        }
        if (i == 0 && !row.empty() && lower(row[0]) == "set number") {
            continue;
        }
        if (row.empty() || (row[0].empty() && (row.size() < 2 || row[1].empty()))) {
            continue;
        }
        if (!row[0].empty()) {
            std::int64_t num = 0;
            if (!parse_int(row[0], num)) {
                return std::unexpected("testcase: bad set number \"" + row[0] + "\" on line "
                                       + std::to_string(i + 1));
            }
            Set s;
            s.number = static_cast<int>(num);
            if (row.size() > 2) {
                s.live = parse_live(row[2]);
            }
            sets.push_back(std::move(s));
            have_current = true;
        }
        if (!have_current) {
            continue;
        }
        if (row.size() < 2 || row[1].empty()) {
            continue;
        }
        auto c = parse_cmd(row[1]);
        if (!c) {
            return std::unexpected("testcase: line " + std::to_string(i + 1) + ": " + c.error());
        }
        sets.back().cmds.push_back(std::move(*c));
    }
    return sets;
}

std::expected<std::vector<Set>, std::string> load(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return std::unexpected("testcase: cannot open " + path);
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    return parse(ss.str());
}

} // namespace testcase
