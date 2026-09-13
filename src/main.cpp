// shardbank_cpp is the single binary of the project.  It has two subcommands:
//
//     shardbank_cpp node ...   run one replica
//     shardbank_cpp run  ...   run the driver: spawn the replicas, execute a
//                              test file, host the client and the prompt
//
// See README.md for the full option list.
#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <format>
#include <iostream>
#include <map>
#include <print>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "client/client.hpp"
#include "common/proc.hpp"
#include "driver/driver.hpp"
#include "msg/msg.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"
#include "transport/transport.hpp"

namespace {

void usage()
{
    std::print(std::cerr,
               "usage:\n"
               "  shardbank_cpp node --id nI --listen HOST:PORT --peers n1=addr,... --client addr [options]\n"
               "  shardbank_cpp run  --tests FILE [--clusters K] [--per-cluster M] [--auto] [--summary]\n"
               "                     [--sets 1,2] [--window N] [--serial] [--retry-locked N]\n"
               "                     [--decision-retry MS] [--default-consistency LEVEL] [--verbose]\n"
               "                     [--durable | --resume] (--resume inspects existing state, no CSV/FLUSH)\n");
}

// Flags is a minimal command-line parser: "--name value", "--name=value" and
// boolean "--flag".
class Flags {
public:
    explicit Flags(const std::vector<std::string>& args)
    {
        for (std::size_t i = 0; i < args.size(); ++i) {
            std::string a = args[i];
            if (!a.starts_with("--")) {
                continue;
            }
            a = a.substr(2);
            if (const auto eq = a.find('='); eq != std::string::npos) {
                values_[a.substr(0, eq)] = a.substr(eq + 1);
                continue;
            }
            if (i + 1 < args.size() && !args[i + 1].starts_with("--")) {
                values_[a] = args[++i];
            } else {
                values_[a] = "true";
            }
        }
    }

    std::string str(const std::string& name, const std::string& def) const
    {
        auto it = values_.find(name);
        return it == values_.end() ? def : it->second;
    }

    int number(const std::string& name, int def) const
    {
        auto it = values_.find(name);
        if (it == values_.end()) {
            return def;
        }
        int v = def;
        const char* b = it->second.data();
        const char* e = b + it->second.size();
        if (std::from_chars(b, e, v).ec != std::errc()) {
            return def;
        }
        return v;
    }

    bool flag(const std::string& name) const
    {
        auto it = values_.find(name);
        return it != values_.end() && it->second != "false" && it->second != "0";
    }

    bool has(const std::string& name) const { return values_.contains(name); }

private:
    std::map<std::string, std::string> values_;
};

bool valid_resume_layout(const Flags& f)
{
    if (!f.flag("resume")) { return true; }
    for (const auto* name : {"clusters", "per-cluster", "items"}) {
        if (f.has(name) && f.number(name, 0) <= 0) {
            std::print(std::cerr, "shardbank: --{} must be positive with --resume\n", name);
            return false;
        }
    }
    return true;
}

std::vector<std::string> split(const std::string& s, char sep)
{
    std::vector<std::string> out;
    std::string cur;
    for (char c : s) {
        if (c == sep) {
            out.push_back(cur);
            cur.clear();
        } else {
            cur.push_back(c);
        }
    }
    out.push_back(cur);
    return out;
}

std::string trim(std::string s)
{
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) {
        s.erase(s.begin());
    }
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) {
        s.pop_back();
    }
    return s;
}

std::atomic<common::ProcessGroup*> g_fleet{nullptr};

extern "C" void on_signal(int)
{
    if (auto* f = g_fleet.exchange(nullptr); f != nullptr) {
        f->kill_all();
    }
    std::_Exit(1);
}

int run_node(const std::vector<std::string>& args)
{
    const Flags f(args);
    if (!valid_resume_layout(f)) { return 1; }
    const std::string id = f.str("id", "");
    const std::string listen = f.str("listen", "");
    if (id.empty() || listen.empty()) {
        std::print(std::cerr, "shardbank: node: --id and --listen are required\n");
        return 1;
    }
    std::map<std::string, std::string> addrs;
    addrs[client::kEndpoint] = f.str("client", "127.0.0.1:9500");
    for (const auto& p : split(f.str("peers", ""), ',')) {
        const std::string t = trim(p);
        if (t.empty()) {
            continue;
        }
        const auto eq = t.find('=');
        if (eq == std::string::npos) {
            std::print(std::cerr, "shardbank: node: bad --peers entry \"{}\"\n", t);
            return 1;
        }
        addrs[t.substr(0, eq)] = t.substr(eq + 1);
    }
    msg::Config cfg;
    cfg.clusters = f.number("clusters", 3);
    cfg.per_cluster = f.number("per-cluster", 3);
    cfg.items = f.number("items", 9000);
    cfg.start = 10;

    node::Options o;
    o.id = id;
    o.dir = f.str("data", "data");
    o.verbose = f.flag("verbose");
    o.durable = f.flag("durable") || f.flag("resume");
    o.resume = f.flag("resume");
    o.config = cfg;
    if (o.resume) {
        if (!f.has("clusters")) { o.config.clusters = 0; }
        if (!f.has("per-cluster")) { o.config.per_cluster = 0; }
        if (!f.has("items")) { o.config.items = 0; }
        o.config.start = 0;
    }
    if (const int d = f.number("decision-retry", 0); d > 0) {
        o.timers.decision = std::chrono::milliseconds(d);
    }
    auto n = node::Node::create(o);
    if (!n) {
        std::print(std::cerr, "shardbank: {}\n", n.error());
        return 1;
    }
    node::Node* raw = n->get();
    auto tr = transport::Tcp::create(id, listen, addrs, [raw](msg::Message&& m) { raw->deliver(std::move(m)); });
    if (!tr) {
        std::print(std::cerr, "shardbank: {}\n", tr.error());
        return 1;
    }
    (*n)->set_transport(tr->get());
    (*n)->start();
    // The driver kills its children; a replica started by hand runs until it
    // is interrupted.
    for (;;) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
}

int run_driver(const std::vector<std::string>& args)
{
    const Flags f(args);
    if (!valid_resume_layout(f)) { return 1; }
    const std::string tests = f.str("tests", "tests/testcases.csv");
    int clusters = f.number("clusters", 3);
    int per_cluster = f.number("per-cluster", 3);
    int items = f.number("items", 9000);
    const bool auto_mode = f.flag("auto");
    // --summary shortens the report --auto writes after each set; it has
    // nothing to say at the prompt, which prints a section when asked for it.
    const bool summary = f.flag("summary");
    const int window = f.number("window", 16);
    const bool serial = f.flag("serial");
    const int retry_locked = f.number("retry-locked", 0);
    const bool verbose = f.flag("verbose");
    const std::string data_dir = f.str("data", "data");
    const bool resume = f.flag("resume");
    const bool durable = f.flag("durable") || resume;
    if (resume && (f.has("tests") || f.has("sets"))) {
        std::print(std::cerr, "resume is a recovery/inspection session; do not supply --tests or --sets\n");
        return 1;
    }
    msg::Config restored;
    if (resume) {
        // Read every replica before starting any process. Omitted geometry
        // flags adopt the saved layout; explicit flags must agree with it.
        node::Options probe;
        probe.id = "n1"; probe.dir = data_dir; probe.resume = true;
        probe.config.clusters = f.has("clusters") ? clusters : 0;
        probe.config.per_cluster = f.has("per-cluster") ? per_cluster : 0;
        probe.config.items = f.has("items") ? items : 0;
        probe.config.start = 0;
        auto first = node::Node::create(probe);
        if (!first) { std::print(std::cerr, "shardbank: resume preflight: {}\n", first.error()); return 1; }
        restored = (*first)->cfg_;
        first->reset();
        clusters = restored.clusters; per_cluster = restored.per_cluster; items = restored.items;
        probe.config = restored;
        for (int i = 2; i <= clusters * per_cluster; ++i) {
            probe.id = msg::node_id(i);
            auto replica = node::Node::create(probe);
            if (!replica) { std::print(std::cerr, "shardbank: resume preflight {}: {}\n", probe.id, replica.error()); return 1; }
            const auto& saved = (*replica)->cfg_;
            if (saved.epoch != restored.epoch || saved.overrides != restored.overrides) {
                std::print(std::cerr, "shardbank: resume preflight {}: epoch/mapping disagreement\n", probe.id); return 1;
            }
        }
    }
    // The period of the two-phase commit termination protocol, in
    // milliseconds; it is handed to every replica the driver spawns.
    const int decision_retry = f.number(
        "decision-retry",
        static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(node::Timers{}.decision)
                             .count()));
    // The level a CSV row that names none runs at.  The default is the
    // specification's own read; linearizable, sequential and eventual are the
    // opt-in levels.
    const std::string consistency = f.str("default-consistency", msg::kUnspecified);
    if (consistency != msg::kUnspecified && !msg::is_level(consistency)) {
        std::print(std::cerr, "shardbank: run: unknown consistency level \"{}\"\n", consistency);
        return 1;
    }

    auto sets = resume ? std::expected<std::vector<testcase::Set>, std::string>(std::vector<testcase::Set>{}) : testcase::load(tests);
    if (!sets) {
        std::print(std::cerr, "shardbank: {}\n", sets.error());
        return 1;
    }
    if (f.has("sets")) {
        std::set<int> want;
        for (const auto& s : split(f.str("sets", ""), ',')) {
            const std::string t = trim(s);
            if (t.empty()) {
                continue;
            }
            int v = 0;
            const char* b = t.data();
            if (std::from_chars(b, b + t.size(), v).ec != std::errc()) {
                std::print(std::cerr, "shardbank: run: bad --sets entry \"{}\"\n", t);
                return 1;
            }
            want.insert(v);
        }
        std::vector<testcase::Set> keep;
        for (const auto& s : *sets) {
            if (want.contains(s.number)) {
                keep.push_back(s);
            }
        }
        if (keep.empty()) {
            std::print(std::cerr, "shardbank: run: none of the requested sets exist in {}\n", tests);
            return 1;
        }
        *sets = keep;
    }

    const std::string exe = common::executable_path();
    std::error_code ec;
    const std::string abs = std::filesystem::absolute(data_dir, ec).string();
    std::filesystem::create_directories(abs, ec);

    const int total = clusters * per_cluster;
    const auto addrs = driver::addrs(total);
    std::string peers;
    for (int i = 1; i <= total; ++i) {
        const std::string id = msg::node_id(i);
        if (!peers.empty()) {
            peers += ",";
        }
        peers += id + "=" + addrs.at(id);
    }

    common::ProcessGroup fleet;
    g_fleet.store(&fleet);
    std::signal(SIGINT, on_signal);
    for (int i = 1; i <= total; ++i) {
        const std::string id = msg::node_id(i);
        std::vector<std::string> a{"node",
                                   "--id", id,
                                   "--clusters", std::to_string(clusters),
                                   "--per-cluster", std::to_string(per_cluster),
                                   "--items", std::to_string(items),
                                   "--listen", addrs.at(id),
                                   "--peers", peers,
                                   "--client", addrs.at(client::kEndpoint),
                                   "--data", abs,
                                   "--decision-retry", std::to_string(decision_retry)};
        if (verbose) {
            a.push_back("--verbose");
        }
        if (durable) { a.push_back(resume ? "--resume" : "--durable"); }
        if (auto ok = fleet.spawn(exe, a); !ok) {
            std::print(std::cerr, "shardbank: {}\n", ok.error());
            fleet.kill_all();
            return 1;
        }
    }

    msg::Config cfg;
    cfg.clusters = clusters;
    cfg.per_cluster = per_cluster;
    cfg.items = items;
    cfg.start = 10;
    if (resume) { cfg = restored; }
    client::Options co;
    co.config = cfg;
    co.retry_locked = retry_locked;
    co.fresh_incarnation = durable;
    client::Client cl(co);
    auto tr = transport::Tcp::create(client::kEndpoint,
                                     std::format("{}:{}", driver::kHost, driver::kClientPort), addrs,
                                     [&cl](msg::Message&& m) { cl.deliver(std::move(m)); });
    if (!tr) {
        std::print(std::cerr, "shardbank: {}\n", tr.error());
        fleet.kill_all();
        return 1;
    }
    cl.set_transport(tr->get());
    cl.start();

    driver::Options dopts;
    dopts.cl = &cl;
    dopts.out = &std::cout;
    dopts.window = window;
    dopts.serial = serial;
    dopts.verbose = verbose;
    dopts.consistency = consistency;
    dopts.summary = summary;
    driver::Driver d(dopts);
    int rc = 0;
    if (auto ok = d.wait_ready(std::chrono::seconds(15)); !ok) {
        std::print(std::cerr, "shardbank: {}\n", ok.error());
        rc = 1;
    } else {
        std::print("shardbank: {} clusters x {} nodes, {} data items, window {}\n", clusters, per_cluster,
                   items, serial ? 1 : (window > 0 ? window : 1));
        if (resume) {
            if (const auto resumed = d.resume_session(auto_mode, std::cin); !resumed) {
                std::print(std::cerr, "shardbank: {}\n", resumed.error()); rc = 1;
            }
        } else { d.interactive(*sets, auto_mode, std::cin); }
    }
    // Shut the node processes down before the transport, otherwise the
    // listener's reader threads would still be blocked on live peers.
    g_fleet.store(nullptr);
    fleet.kill_all();
    cl.stop();
    (*tr)->close();
    return rc;
}

} // namespace

int main(int argc, char** argv)
{
    std::vector<std::string> args(argv + 1, argv + argc);
    if (args.empty()) {
        usage();
        return 2;
    }
    const std::string sub = args.front();
    const std::vector<std::string> rest(args.begin() + 1, args.end());
    if (sub == "node") {
        return run_node(rest);
    }
    if (sub == "run") {
        return run_driver(rest);
    }
    usage();
    return sub == "help" || sub == "-h" || sub == "--help" ? 0 : 2;
}
