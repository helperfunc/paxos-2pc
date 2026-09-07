#include <charconv>
#include <format>
#include <iostream>
#include <sstream>
#include <string>

#include "driver/driver.hpp"

namespace driver {
namespace {

constexpr const char* kHelp =
    "commands:\n"
    "  next                       run the next test set\n"
    "  skip                       skip the next test set\n"
    "  printbalance <id>          balance of one item on every node of its cluster\n"
    "  printdb                    balances of every item modified in this set, all nodes\n"
    "  printview                  all NEW-VIEW messages exchanged in this set\n"
    "  performance                throughput and latency of the last run\n"
    "  printall                   the report of the last completed set, exactly as --auto\n"
    "                             printed it (a replay: it asks the nodes nothing)\n"
    "  printreshard [n]           reshard using the last n transactions (default: all)\n"
    "  bench [--n N] [--read P] [--cross P] [--skew S] [--window W] [--seed X]\n"
    "        [--consistency linearizable|sequential|eventual]\n"
    "                             run the benchmark on a freshly flushed system\n"
    "  status                     per-node leader/ballot/lock summary\n"
    "  verify                     check the global balance invariant\n"
    "  help                       this text\n"
    "  quit                       stop and shut the nodes down\n";

std::vector<std::string> fields(const std::string& line)
{
    std::vector<std::string> out;
    std::istringstream ss(line);
    std::string f;
    while (ss >> f) {
        out.push_back(f);
    }
    return out;
}

std::string lower(std::string s)
{
    for (auto& c : s) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return s;
}

std::string trim_spaces(std::string s)
{
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) {
        s.erase(s.begin());
    }
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) {
        s.pop_back();
    }
    return s;
}

bool to_int(const std::string& s, int& out)
{
    const char* b = s.data();
    const char* e = s.data() + s.size();
    auto [ptr, ec] = std::from_chars(b, e, out);
    return ec == std::errc() && ptr == e;
}

} // namespace

std::expected<BenchParams, std::string> parse_bench(const std::vector<std::string>& args)
{
    BenchParams p;
    for (std::size_t i = 0; i < args.size(); ++i) {
        std::string a = args[i];
        while (!a.empty() && a.front() == '-') {
            a.erase(a.begin());
        }
        std::string val;
        if (const auto j = a.find('='); j != std::string::npos) {
            val = a.substr(j + 1);
            a = a.substr(0, j);
        } else if (i + 1 < args.size()) {
            val = args[++i];
        } else {
            return std::unexpected(std::format("bench: missing value for \"{}\"", a));
        }
        bool ok = true;
        if (a == "n") {
            ok = to_int(val, p.n);
        } else if (a == "read") {
            ok = to_int(val, p.read_pct);
        } else if (a == "cross") {
            ok = to_int(val, p.cross_pct);
        } else if (a == "skew") {
            try {
                p.skew = std::stod(val);
            } catch (...) {
                ok = false;
            }
        } else if (a == "window" || a == "w") {
            ok = to_int(val, p.window);
        } else if (a == "seed") {
            try {
                p.seed = std::stoll(val);
            } catch (...) {
                ok = false;
            }
        } else if (a == "consistency" || a == "level") {
            const std::string v = lower(trim_spaces(val));
            if (!msg::is_level(v)) {
                return std::unexpected(std::format("bench: unknown consistency level \"{}\"", val));
            }
            p.level = v;
        } else {
            return std::unexpected(std::format("bench: unknown option \"{}\"", a));
        }
        if (!ok) {
            return std::unexpected(std::format("bench: bad value for \"{}\": {}", a, val));
        }
    }
    return p;
}

// interactive runs the driver's prompt loop.  In auto mode it runs every
// selected set without prompting and prints PrintDB, PrintView, Performance
// and the invariant check after each one.
//
// Every mode renders the same thing: run_set renders the full report of a set
// once, when the set completes, and the mode decides which of its sections go
// to the output.  --auto prints all of them; --auto --summary keeps the
// transactions, the balances and the invariant check and drops the per-node
// dumps; the prompt prints the transactions, because it has a command of its
// own for every other section -- and `printall`, which replays the whole
// buffer, byte for byte what --auto would have printed.
void Driver::interactive(const std::vector<testcase::Set>& sets, bool auto_mode, std::istream& in)
{
    if (auto_mode) {
        sec_ = summary_ ? Sections::summary() : Sections::all();
        for (const auto& s : sets) {
            if (auto r = run_set(s); !r) {
                print(std::format("error: {}\n", r.error()));
                return;
            }
        }
        return;
    }
    // At the prompt a set reports its transactions and nothing else: every
    // other section has a command of its own, and `printall` has them all.
    sec_ = Sections::at_prompt();
    std::size_t i = 0;
    std::string line;
    for (;;) {
        if (i < sets.size()) {
            print(std::format("\n[next: set {}, {} commands] > ", sets[i].number, sets[i].cmds.size()));
        } else {
            print("\n[no sets left] > ");
        }
        if (!std::getline(in, line)) {
            return;
        }
        const auto f = fields(line);
        if (f.empty()) {
            continue;
        }
        const std::string cmd = lower(f[0]);
        if (cmd == "next" || cmd == "n" || cmd == "run") {
            if (i >= sets.size()) {
                print("no sets left\n");
                continue;
            }
            if (auto r = run_set(sets[i]); !r) {
                print(std::format("error: {}\n", r.error()));
            }
            ++i;
        } else if (cmd == "skip" || cmd == "s") {
            if (i < sets.size()) {
                print(std::format("skipping set {}\n", sets[i].number));
                ++i;
            }
        } else if (cmd == "printbalance" || cmd == "pb" || cmd == "balance") {
            if (f.size() < 2) {
                print("usage: printbalance <id>\n");
                continue;
            }
            std::string arg = f[1];
            while (!arg.empty() && (arg.front() == '(' || arg.back() == ')')) {
                if (arg.front() == '(') {
                    arg.erase(arg.begin());
                } else {
                    arg.pop_back();
                }
            }
            int id = 0;
            if (!to_int(arg, id)) {
                print(std::format("bad item id \"{}\"\n", f[1]));
                continue;
            }
            print_balance(id);
        } else if (cmd == "printdb" || cmd == "db") {
            print_db();
        } else if (cmd == "printview" || cmd == "view") {
            print_view();
        } else if (cmd == "performance" || cmd == "perf") {
            performance();
        } else if (cmd == "printall" || cmd == "all") {
            print_all();
        } else if (cmd == "printreshard" || cmd == "reshard") {
            int last = 0;
            if (f.size() > 1) {
                to_int(f[1], last);
            }
            print_reshard(last);
        } else if (cmd == "bench" || cmd == "benchmark") {
            auto p = parse_bench({f.begin() + 1, f.end()});
            if (!p) {
                print(p.error() + "\n");
                continue;
            }
            benchmark(*p);
        } else if (cmd == "status") {
            status();
        } else if (cmd == "verify") {
            if (verify()) {
                print("  invariant: total balance preserved\n");
            }
        } else if (cmd == "help" || cmd == "?") {
            print(kHelp);
        } else if (cmd == "quit" || cmd == "exit" || cmd == "q") {
            return;
        } else {
            print(std::format("unknown command \"{}\" (try 'help')\n", f[0]));
        }
    }
}

} // namespace driver
