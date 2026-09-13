#include <algorithm>
#include <charconv>
#include <format>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>

#include "driver/driver.hpp"

namespace driver {
std::expected<void, std::string> Driver::resume_session(bool auto_mode, std::istream& in)
{
    auto replies = cl_->admin_all(nodes(), [](const std::string&) { msg::Message m; m.kind = msg::Kind::AdminStatus; return m; });
    if (replies.size() != nodes().size()) { return std::unexpected("resume requires every replica's stored configuration"); }
    const auto stored = replies.begin()->second.config;
    for (const auto& [id, reply] : replies) {
        const auto& c = reply.config;
        if (reply.status == "storage_error" || c.clusters != stored.clusters || c.per_cluster != stored.per_cluster
            || c.items != stored.items || c.start != stored.start || c.epoch != stored.epoch || c.overrides != stored.overrides) {
            return std::unexpected("resume configuration/epoch/mapping disagreement on " + id);
        }
    }
    cfg_ = stored; epoch_ = stored.epoch; cl_->set_config(stored); resume_mode_ = true;
    // Give restored replicas time to reacquire authority and reconcile logs.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    const auto note = settle(std::chrono::seconds(5));
    if (!note.empty()) { print(note + "\n"); }
    print("Resumed existing state without FLUSH. Commands: transfer S R AMT, read S, fail NODE, recover NODE, status, printdb, printbalance ID, printview, verify, quit.\n");
    if (auto_mode) { status(); print_db(); return {}; }
    interactive({}, false, in);
    return {};
}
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
        if (resume_mode_ && (cmd == "fail" || cmd == "recover")) {
            const auto registered = nodes();
            if (f.size() != 2 || std::find(registered.begin(), registered.end(), f[1]) == registered.end()) {
                print("usage: fail NODE or recover NODE (registered node ID required)\n"); continue;
            }
            msg::Message request;
            request.kind = cmd == "fail" ? msg::Kind::AdminFail : msg::Kind::AdminRecover;
            const auto reply = cl_->admin(f[1], request);
            if (!reply) { print("error: " + reply.error() + "\n"); }
            else if (!reply->ok) { print("error: " + reply->text + "\n"); }
            else {
                cfg_.live[f[1]] = cmd == "recover";
                cl_->set_live(cfg_.live);
                print(cmd + " " + f[1] + ": " + reply->text + "\n");
            }
            continue;
        }
        if (resume_mode_ && (cmd == "next" || cmd == "n" || cmd == "run" || cmd == "bench" || cmd == "benchmark"
            || cmd == "reshard" || cmd == "printreshard")) {
            print("resume mode does not reset or redistribute saved state; start a fresh run explicitly\n"); continue;
        }
        if (resume_mode_ && (cmd == "transfer" || cmd == "read")) {
            const bool read = cmd == "read";
            int sender = 0, receiver = 0, amount = 0;
            if (f.size() != (read ? 2u : 4u) || !to_int(f[1], sender)
                || (!read && (!to_int(f[2], receiver) || !to_int(f[3], amount)))
                || sender < 1 || sender > cfg_.items || (!read && (receiver < 1 || receiver > cfg_.items || amount <= 0))) {
                print("usage: transfer S R AMT or read S\n"); continue;
            }
            const auto result = cl_->submit(sender, receiver, amount, read);
            print(std::format("{} {} balance={} request={}\n", cmd, result.status, result.balance, result.txn.id));
            continue;
        }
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
