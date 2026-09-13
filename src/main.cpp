// paxosbank_cpp is the whole project in one binary, with the same two
// subcommands and the same flags as the Go original:
//
//   paxosbank_cpp node --id n1 --listen 127.0.0.1:9301
//                      --peers n1=127.0.0.1:9301,...,n5=127.0.0.1:9305
//                      --client 127.0.0.1:9300 [--verbose]
//
//   paxosbank_cpp run  --tests tests/testcases.csv [--auto [--summary]] [--sets 1,2,3]
//                      [--verbose]
//
//   paxosbank_cpp bench [--ops 1000] [--accounts 100] [--hot 10] [--skew 0.9]
//                       [--concurrency 10]
//
// "node" runs one replica; "run" is the driver, which spawns five replicas,
// hosts the ten clients and executes the CSV test sets; "bench" spawns the same
// five replicas and drives the SmallBank benchmark through them.
#include <atomic>
#include <exception>
#include <charconv>
#include <condition_variable>
#include <expected>
#include <csignal>
#include <cstdlib>
#include <format>
#include <iostream>
#include <map>
#include <mutex>
#include <print>
#include <set>
#include <string>
#include <vector>

#include "common/net.hpp"
#include "driver/proc_cluster.hpp"
#include "driver/runner.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"
#include "transport/tcp.hpp"

namespace {

// The ten banking clients, each starting with ten units.
const std::vector<std::string> kClients = {"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"};
// The 2f+1 = 5 replicas.
const std::vector<std::string> kNodeIDs = {"n1", "n2", "n3", "n4", "n5"};

constexpr const char* kDefaultHost = "127.0.0.1";
constexpr int kDefaultBasePort = 9301;  // n1..n5 use 9301..9305
constexpr int kDefaultClientPort = 9300;

void usage() {
    std::print(stderr,
               "usage:\n"
               "  paxosbank_cpp node --id n1 --listen 127.0.0.1:9301 --peers n1=...,n5=... "
               "--client 127.0.0.1:9300 [--verbose]\n"
               "  paxosbank_cpp run  --tests tests/testcases.csv [--auto [--summary]] "
               "[--sets 1,2,3] [--verbose] [--checkpoint-period N]\n"
               "  paxosbank_cpp bench [--ops 1000] [--accounts 100] [--hot 10] [--skew 0.9] "
               "[--concurrency 10] [--initial 1000] [--seed 1] [--printdb]\n");
}

// Flags is a minimal long-option parser: "--name value" for options that take
// one, "--name" for the boolean ones.
class Flags {
public:
    Flags(const std::vector<std::string>& args, const std::set<std::string>& bools) {
        for (std::size_t i = 0; i < args.size(); ++i) {
            std::string a = args[i];
            if (a.rfind("--", 0) != 0) continue;
            a.erase(0, 2);
            const auto eq = a.find('=');
            if (eq != std::string::npos) {
                values_[a.substr(0, eq)] = a.substr(eq + 1);
                continue;
            }
            if (bools.contains(a)) {
                values_[a] = "true";
                continue;
            }
            if (i + 1 < args.size()) values_[a] = args[++i];
        }
    }

    [[nodiscard]] std::string str(const std::string& name, const std::string& def) const {
        auto it = values_.find(name);
        return it == values_.end() ? def : it->second;
    }
    [[nodiscard]] bool flag(const std::string& name) const { return values_.contains(name); }
    [[nodiscard]] int number(const std::string& name, int def) const {
        auto it = values_.find(name);
        if (it == values_.end()) return def;
        int v = def;
        const auto* first = it->second.data();
        const auto* last = first + it->second.size();
        if (std::from_chars(first, last, v).ec != std::errc{}) return def;
        return v;
    }

private:
    std::map<std::string, std::string> values_;
};

std::map<std::string, std::string> parse_peers(const std::string& s, std::string& err) {
    std::map<std::string, std::string> out;
    std::string cur;
    std::vector<std::string> parts;
    for (char ch : s) {
        if (ch == ',') {
            parts.push_back(cur);
            cur.clear();
        } else {
            cur.push_back(ch);
        }
    }
    parts.push_back(cur);
    for (const auto& p : parts) {
        if (p.empty()) continue;
        const auto eq = p.find('=');
        if (eq == std::string::npos) {
            err = std::format("bad peer spec {:?}, want id=host:port", p);
            return {};
        }
        out[p.substr(0, eq)] = p.substr(eq + 1);
    }
    if (out.empty()) err = "no peers given";
    return out;
}

std::mutex g_quit_mu;
std::condition_variable g_quit_cv;
bool g_quit = false;

void request_quit() {
    {
        std::lock_guard lk(g_quit_mu);
        g_quit = true;
    }
    g_quit_cv.notify_all();
}

extern "C" void on_signal(int) { request_quit(); }

// ----------------------------------------------------------------- node mode

int run_node(const std::vector<std::string>& args) {
    const Flags fs(args, {"verbose"});
    const std::string id = fs.str("id", "");
    if (id.empty() || pb::msg::node_index(id) == 0) {
        std::println(stderr, "--id must be one of n1..n5");
        return 2;
    }
    std::string err;
    auto addrs = parse_peers(fs.str("peers", ""), err);
    if (!err.empty()) {
        std::println(stderr, "--peers: {}", err);
        return 2;
    }
    std::string listen = fs.str("listen", "");
    if (listen.empty()) listen = addrs.count(id) != 0 ? addrs[id] : std::string{};
    if (listen.empty()) {
        std::println(stderr, "--listen is required");
        return 2;
    }
    const std::string client_addr =
        fs.str("client", std::format("{}:{}", kDefaultHost, kDefaultClientPort));

    std::vector<std::string> ids;
    for (const auto& [k, v] : addrs) ids.push_back(k);

    pb::node::Config cfg;
    cfg.id = id;
    cfg.peers = ids;
    cfg.clients = kClients;
    cfg.verbose = fs.flag("verbose");
    cfg.initial_balance = 10;
    // Checkpointing is an optional feature: 0 (the default) or less disables it.
    cfg.checkpoint_period = fs.number("checkpoint-period", 0);
    pb::node::Node node(cfg);

    std::map<std::string, std::string> send_addrs = addrs;
    send_addrs[pb::msg::kClientID] = client_addr;
    auto transport = std::make_shared<pb::TcpTransport>(id, send_addrs);
    node.set_transport(transport);

    auto listen_addr = pb::net::parse_address(listen);
    if (!listen_addr) {
        std::println(stderr, "--listen: {}", listen_addr.error());
        return 2;
    }
    pb::TcpServer server;
    auto ctrl = [&node](std::span<const std::byte> body) {
        pb::Reader r(body);
        auto req = pb::node::CtrlRequest::decode(r);
        pb::node::CtrlReply rep;
        if (!r.ok()) {
            rep.ok = false;
        } else {
            rep = node.handle_ctrl(req);
            if (req.op == pb::node::CtrlOp::Shutdown) request_quit();
        }
        pb::Writer w;
        rep.encode(w);
        return w.take();
    };
    if (auto r = server.start(*listen_addr, node.inbox(), ctrl); !r) {
        std::println(stderr, "listen on {}: {}", listen, r.error());
        return 1;
    }
    node.start();

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    {
        std::unique_lock lk(g_quit_mu);
        g_quit_cv.wait(lk, [] { return g_quit; });
    }
    node.stop();
    server.stop();
    transport->close();
    return 0;
}

// start_cluster spawns the five replica processes and reports where they are.
std::expected<void, std::string> start_cluster(pb::driver::ProcCluster& cluster, int base_port,
                                               int client_port, int period, bool verbose) {
    pb::driver::ProcOptions popts;
    for (std::size_t i = 0; i < kNodeIDs.size(); ++i) {
        popts.node_addrs[kNodeIDs[i]] =
            std::format("{}:{}", kDefaultHost, base_port + static_cast<int>(i));
    }
    popts.client_addr = std::format("{}:{}", kDefaultHost, client_port);
    popts.verbose = verbose;
    popts.checkpoint_period = period;
    if (auto r = cluster.start(popts); !r) return std::unexpected(r.error());
    std::println("started {} replicas on {}:{}-{}, clients on {}", kNodeIDs.size(), kDefaultHost,
                 base_port, base_port + static_cast<int>(kNodeIDs.size()) - 1, popts.client_addr);
    return {};
}

// ---------------------------------------------------------------- bench mode

int run_bench(const std::vector<std::string>& args) {
    const Flags fs(args, {"verbose", "printdb"});
    pb::driver::BenchOptions bo;
    bo.accounts = fs.number("accounts", 100);
    bo.hot = fs.number("hot", 10);
    bo.ops = fs.number("ops", 1000);
    bo.concurrency = fs.number("concurrency", 10);
    bo.initial = fs.number("initial", 1000);
    bo.seed = static_cast<std::uint64_t>(fs.number("seed", 1));
    {
        const std::string sk = fs.str("skew", "0.9");
        char* end = nullptr;
        const double v = std::strtod(sk.c_str(), &end);
        if (end == sk.c_str() || *end != 0) {
            std::println(stderr, "--skew: {:?} is not a number", sk);
            return 2;
        }
        bo.skew = v;
    }

    pb::driver::ProcCluster cluster;
    if (auto r = start_cluster(cluster, fs.number("base-port", kDefaultBasePort),
                               fs.number("client-port", kDefaultClientPort),
                               fs.number("checkpoint-period", 0), fs.flag("verbose"));
        !r) {
        std::println(stderr, "start cluster: {}", r.error());
        return 1;
    }

    pb::driver::Options opts;
    opts.cluster = &cluster;
    opts.clients = kClients;
    opts.out = &std::cout;
    opts.client_timeout = pb::Millis(fs.number("client-timeout", 1000));
    opts.max_sends = fs.number("client-sends", 5);
    opts.checkpoint_period = fs.number("checkpoint-period", 0);
    {
        pb::driver::Runner runner(std::move(opts));
        runner.print_bench(runner.bench(bo));
        if (fs.flag("printdb")) runner.print_db(true);
    }
    cluster.close();
    return 0;
}

// --------------------------------------------------------------- driver mode

int run_driver(const std::vector<std::string>& args) {
    const Flags fs(args, {"auto", "summary", "verbose"});
    const std::string tests = fs.str("tests", "tests/testcases.csv");
    const bool automatic = fs.flag("auto");
    // --summary shortens what an automatic run prints after each set. It has
    // nothing to shorten at the prompt, where a section is printed because it
    // was asked for.
    const bool summary = fs.flag("summary");
    const bool verbose = fs.flag("verbose");
    const int base_port = fs.number("base-port", kDefaultBasePort);
    const int client_port = fs.number("client-port", kDefaultClientPort);
    const int timeout_ms = fs.number("client-timeout", 1000);
    const int max_sends = fs.number("client-sends", 5);
    // Checkpointing is an optional feature: 0 (the default) or less disables it,
    // and the driver passes the flag on to the replicas only when it was given.
    const int checkpoint_period = fs.number("checkpoint-period", 0);

    auto sets = pb::testcase::parse_file(tests);
    if (!sets) {
        std::println(stderr, "parse {}: {}", tests, sets.error());
        return 1;
    }
    std::println("loaded {} sets from {}", sets->size(), tests);

    std::set<int> only;
    {
        const std::string s = fs.str("sets", "");
        std::string cur;
        for (std::size_t i = 0; i <= s.size(); ++i) {
            if (i == s.size() || s[i] == ',') {
                if (!cur.empty()) {
                    try {
                        only.insert(std::stoi(cur));
                    } catch (...) {
                        std::println(stderr, "--sets: {:?} is not a number", cur);
                        return 2;
                    }
                }
                cur.clear();
            } else if (std::isspace(static_cast<unsigned char>(s[i])) == 0) {
                cur.push_back(s[i]);
            }
        }
    }

    pb::driver::ProcCluster cluster;
    if (auto r = start_cluster(cluster, base_port, client_port, checkpoint_period, verbose); !r) {
        std::println(stderr, "start cluster: {}", r.error());
        return 1;
    }

    pb::driver::Options opts;
    opts.cluster = &cluster;
    opts.clients = kClients;
    opts.sets = *sets;
    opts.only = only;
    opts.automatic = automatic;
    opts.summary = summary;
    opts.verbose = verbose;
    opts.out = &std::cout;
    opts.client_timeout = pb::Millis(timeout_ms);
    opts.max_sends = max_sends;
    opts.checkpoint_period = checkpoint_period;

    {
        pb::driver::Runner runner(std::move(opts));
        runner.run(std::cin);
    }
    cluster.close();
    return 0;
}

}  // namespace

int main(int argc, char** argv) try {
    pb::net::startup();
    std::vector<std::string> args(argv + 1, argv + argc);
    if (args.empty()) {
        usage();
        return 2;
    }
    const std::string cmd = args[0];
    const std::vector<std::string> rest(args.begin() + 1, args.end());
    if (cmd == "node") return run_node(rest);
    if (cmd == "run") return run_driver(rest);
    if (cmd == "bench") return run_bench(rest);
    if (cmd == "-h" || cmd == "--help" || cmd == "help") {
        usage();
        return 0;
    }
    usage();
    return 2;
} catch (const std::exception& e) {
    std::println(stderr, "error: {}", e.what());
    return 1;
}
