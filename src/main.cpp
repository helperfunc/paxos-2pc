// pbftbank_cpp is the entry point for the linear-PBFT banking application.
//
//   pbftbank_cpp node  --id n3 --listen 127.0.0.1:9403 --peers n1=...,n7=... --client 127.0.0.1:9400
//   pbftbank_cpp run   --tests tests/testcases.csv [--auto [--summary]] [--sets 1,5] [--verbose]
//   pbftbank_cpp bench [--ops 200] [--accounts 100] [--hot 10] [--skew 0.9] [--clients 10]
//
// 'run' spawns the seven replica processes itself, hosts the ten clients in its
// own process, and drops into a prompt after each set unless --auto was given.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <format>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <print>
#include <string>
#include <thread>
#include <vector>

#include "bench/bench.hpp"
#include "client/client.hpp"
#include "common/net.hpp"
#include "common/proc.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"
#include "transport/tcp.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <csignal>
#endif

namespace {

void usage() {
  std::fputs(
      "linear-PBFT banking application\n"
      "\n"
      "usage:\n"
      "  pbftbank_cpp node --id <nX> --listen <addr> --peers n1=addr,...,n7=addr --client <addr>\n"
      "                    [--verbose] [--exit-with-parent]\n"
      "  pbftbank_cpp run  --tests <file.csv> [--auto [--summary]] [--sets 1,5] [--verbose]\n"
      "                    [--in-process]\n"
      "  pbftbank_cpp bench [--ops 200] [--accounts 100] [--hot 10] [--skew 0.9] [--clients 10]\n"
      "\n"
      "'pbftbank_cpp run' spawns the seven replica processes itself; 'pbftbank_cpp node' is\n"
      "what it spawns and is rarely started by hand. 'pbftbank_cpp bench' runs the SmallBank\n"
      "workload through the same seven replicas and the same consensus path; it is also\n"
      "available as the 'bench' command at the per-set prompt.\n"
      "\n"
      "The bonus features are off unless they are asked for, so that a plain run produces\n"
      "the output the plain protocol produces:\n"
      "  --checkpoint-period <n>   checkpoint every nth executed request\n"
      "  --fast-path               skip the commit phase when all 3f+1 replicas prepared\n"
      "  --threshold-signatures    one Shoup threshold signature per certificate\n",
      stderr);
}

// Flags is a tiny "--name value" / "--flag" parser, enough for the flag set the
// Go binary exposes.
class Flags {
 public:
  Flags(int argc, char** argv, int from) {
    for (int i = from; i < argc; ++i) {
      std::string a = argv[i];
      if (a.rfind("--", 0) != 0) continue;
      a = a.substr(2);
      const auto eq = a.find('=');
      if (eq != std::string::npos) {
        values_[a.substr(0, eq)] = a.substr(eq + 1);
        continue;
      }
      if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
        values_[a] = argv[++i];
      } else {
        values_[a] = "true";
      }
    }
  }

  std::string str(const std::string& name, const std::string& def) const {
    const auto it = values_.find(name);
    return it == values_.end() ? def : it->second;
  }
  bool flag(const std::string& name) const {
    const auto it = values_.find(name);
    if (it == values_.end()) return false;
    return it->second != "false" && it->second != "0";
  }
  int integer(const std::string& name, int def) const {
    const auto it = values_.find(name);
    if (it == values_.end()) return def;
    try {
      return std::stoi(it->second);
    } catch (const std::exception&) {
      return def;
    }
  }
  double number(const std::string& name, double def) const {
    const auto it = values_.find(name);
    if (it == values_.end()) return def;
    try {
      return std::stod(it->second);
    } catch (const std::exception&) {
      return def;
    }
  }
  // duration accepts the Go spellings the README documents: "1200ms", "3s",
  // "1.5s", or a bare number of milliseconds.
  std::chrono::milliseconds duration(const std::string& name, std::chrono::milliseconds def) const {
    const auto it = values_.find(name);
    if (it == values_.end()) return def;
    const std::string& v = it->second;
    std::size_t pos = 0;
    double n = 0;
    try {
      n = std::stod(v, &pos);
    } catch (const std::exception&) {
      return def;
    }
    const std::string unit = v.substr(pos);
    double ms = n;
    if (unit == "s") ms = n * 1000.0;
    else if (unit == "m") ms = n * 60000.0;
    else if (unit == "us") ms = n / 1000.0;
    return std::chrono::milliseconds(static_cast<long long>(ms));
  }

 private:
  std::map<std::string, std::string> values_;
};

std::vector<std::string> split_commas(const std::string& s) {
  std::vector<std::string> out;
  std::string cur;
  for (char ch : s) {
    if (ch == ',') {
      out.push_back(cur);
      cur.clear();
    } else {
      cur.push_back(ch);
    }
  }
  if (!cur.empty()) out.push_back(cur);
  return out;
}

// ---------------------------------------------------------------------------
// A stop signal shared by the Ctrl+C handler, the parent-pipe watcher and main.
// ---------------------------------------------------------------------------

std::mutex g_stop_mu;
std::condition_variable g_stop_cv;
bool g_stop = false;

void request_stop() {
  {
    std::lock_guard<std::mutex> lk(g_stop_mu);
    g_stop = true;
  }
  g_stop_cv.notify_all();
}

void wait_for_stop() {
  std::unique_lock<std::mutex> lk(g_stop_mu);
  g_stop_cv.wait(lk, [] { return g_stop; });
}

std::atomic<driver::Cluster*> g_cluster{nullptr};

#ifdef _WIN32
BOOL WINAPI console_handler(DWORD type) {
  if (type == CTRL_C_EVENT || type == CTRL_BREAK_EVENT || type == CTRL_CLOSE_EVENT) {
    std::fputs("pbftbank_cpp: interrupted; stopping the replicas\n", stderr);
    if (auto* c = g_cluster.exchange(nullptr)) c->close();
    request_stop();
    std::_Exit(130);
  }
  return FALSE;
}
#else
void signal_handler(int) {
  if (auto* c = g_cluster.exchange(nullptr)) c->close();
  request_stop();
  std::_Exit(130);
}
#endif

void install_interrupt_handler() {
#ifdef _WIN32
  SetConsoleCtrlHandler(console_handler, TRUE);
#else
  std::signal(SIGINT, signal_handler);
#endif
}

// ---------------------------------------------------------------------------
// pbftbank_cpp node
// ---------------------------------------------------------------------------

int run_node(int argc, char** argv) {
  const Flags f(argc, argv, 2);
  const std::string id = f.str("id", "");
  const std::string listen = f.str("listen", "");
  const std::string peers = f.str("peers", "");
  const std::string client_addr = f.str("client", driver::kClientAddr);
  const bool verbose = f.flag("verbose");
  const bool with_parent = f.flag("exit-with-parent");
  if (id.empty() || listen.empty() || peers.empty()) {
    usage();
    return 2;
  }
  std::map<std::string, std::string> table;
  for (const auto& p : split_commas(peers)) {
    const auto eq = p.find('=');
    if (eq == std::string::npos) {
      std::println(stderr, "bad --peers entry \"{}\"", p);
      return 2;
    }
    table[p.substr(0, eq)] = p.substr(eq + 1);
  }
  table[msg::kClientEndpoint] = client_addr;

  // The listener starts accepting inside create(), before the replica itself
  // exists, and 'run' probes every replica with a control call the moment its
  // port answers. The handler therefore has to cope with that window instead of
  // dereferencing a null replica; the empty response leaves the node field
  // blank, which is how the probe tells "not ready yet" from a real answer.
  std::atomic<node::Node*> holder{nullptr};
  auto tr = transport::TcpTransport::create(id, listen, table, [&holder](const msg::ControlReq& req) {
    node::Node* n = holder.load();
    if (n == nullptr) return msg::ControlResp{};
    return n->control(req);
  });
  if (!tr) {
    std::println(stderr, "{}: {}", id, tr.error());
    return 1;
  }
  node::Node replica(id, *tr, verbose);
  replica.start();
  holder.store(&replica);
  if (verbose) {
    std::println("replica {} listening on {}", id, listen);
    std::fflush(stdout);
  }

  install_interrupt_handler();

  // Leave with the driver: 'run' hands every replica a pipe on standard input
  // and keeps the write end for as long as it lives, so the read below returns
  // as soon as the driver is gone however it died. The job object the driver
  // puts every child into does the same thing from the other side.
  std::thread watcher;
  if (with_parent) {
    watcher = std::thread([] {
      char buf[256];
      while (std::fread(buf, 1, sizeof(buf), stdin) > 0) {
      }
      request_stop();
    });
    watcher.detach();
  }

  wait_for_stop();
  holder.store(nullptr);
  (*tr)->close();
  replica.shutdown();
  return 0;
}

// ---------------------------------------------------------------------------
// pbftbank_cpp run
// ---------------------------------------------------------------------------

int run_driver(int argc, char** argv) {
  const Flags f(argc, argv, 2);
  const std::string tests = f.str("tests", "tests/testcases.csv");

  auto sets = testcase::load(tests);
  if (!sets) {
    std::println(stderr, "reading {}: {}", tests, sets.error());
    return 1;
  }
  driver::Config cfg = driver::default_config();
  cfg.auto_run = f.flag("auto");
  // --summary is a shorter --auto report; on its own it has nothing to shorten,
  // because the prompt prints its sections one command at a time.
  cfg.summary_only = f.flag("summary");
  cfg.verbose = f.flag("verbose");
  cfg.client_timeout = f.duration("client-timeout", cfg.client_timeout);
  cfg.replica_timeout = f.duration("replica-timeout", cfg.replica_timeout);
  cfg.delay = f.duration("attack-delay", cfg.delay);
  cfg.min_attempts = f.integer("max-retries", cfg.min_attempts);
  cfg.client_stall_window = f.duration("stall-window", cfg.client_stall_window);
  cfg.max_attempts = f.integer("max-attempts", cfg.max_attempts);
  cfg.checkpoint_period = f.integer("checkpoint-period", cfg.checkpoint_period);
  // A zero wait is what turns the fast path off inside the replica, so the wait
  // is installed only when the fast path was asked for.
  if (f.flag("fast-path")) cfg.fast_path_wait = f.duration("fast-path-wait", node::kDefaultFastPathWait);
  cfg.threshold_signatures = f.flag("threshold-signatures");
  cfg.stagger = f.duration("stagger", cfg.stagger);
  const std::string sets_flag = f.str("sets", "");
  if (!sets_flag.empty()) {
    for (const auto& s : split_commas(sets_flag)) {
      try {
        cfg.sets.push_back(std::stoi(s));
      } catch (const std::exception&) {
        std::println(stderr, "bad --sets entry \"{}\"", s);
        return 2;
      }
    }
  }

  std::unique_ptr<driver::Cluster> cluster;
  if (f.flag("in-process")) {
    cluster = std::make_unique<driver::MemCluster>(cfg.verbose);
  } else {
    auto exe = common::executable_path();
    if (!exe) {
      std::println(stderr, "locating this binary: {}", exe.error());
      return 1;
    }
    auto pc = driver::ProcCluster::start(*exe, cfg.verbose);
    if (!pc) {
      std::println(stderr, "starting the replicas: {}", pc.error());
      return 1;
    }
    cluster = std::move(*pc);
  }
  g_cluster.store(cluster.get());
  install_interrupt_handler();

  client::Hub hub(cluster->client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();

  driver::Driver d(cfg, cluster.get(), &hub, driver::stdout_sink());
  auto ok = d.run(*sets, cfg.auto_run ? nullptr : &std::cin);

  hub.stop();
  g_cluster.store(nullptr);
  cluster->close();
  if (!ok) {
    std::println(stderr, "pbftbank_cpp run: {}", ok.error());
    return 1;
  }
  return 0;
}

// ---------------------------------------------------------------------------
// pbftbank_cpp bench
// ---------------------------------------------------------------------------

int run_bench(int argc, char** argv) {
  const Flags f(argc, argv, 2);
  bench::Config bcfg;
  bcfg.ops = f.integer("ops", bcfg.ops);
  bcfg.accounts = f.integer("accounts", bcfg.accounts);
  bcfg.hot = f.integer("hot", bcfg.hot);
  bcfg.hot_fraction = f.number("skew", bcfg.hot_fraction);
  bcfg.clients = f.integer("clients", bcfg.clients);
  bcfg.checking = f.integer("checking", bcfg.checking);
  bcfg.savings = f.integer("savings", bcfg.savings);
  bcfg.max_amount = f.integer("max-amount", bcfg.max_amount);
  bcfg.seed = static_cast<std::uint64_t>(f.integer("seed", static_cast<int>(bcfg.seed)));
  bcfg.mix.amalgamate = f.integer("mix-amalgamate", bcfg.mix.amalgamate);
  bcfg.mix.balance = f.integer("mix-balance", bcfg.mix.balance);
  bcfg.mix.deposit_checking = f.integer("mix-deposit", bcfg.mix.deposit_checking);
  bcfg.mix.send_payment = f.integer("mix-payment", bcfg.mix.send_payment);
  bcfg.mix.transact_savings = f.integer("mix-savings", bcfg.mix.transact_savings);
  bcfg.mix.write_check = f.integer("mix-check", bcfg.mix.write_check);

  driver::Config cfg = driver::default_config();
  cfg.verbose = f.flag("verbose");
  cfg.replica_timeout = f.duration("replica-timeout", cfg.replica_timeout);
  cfg.client_timeout = f.duration("client-timeout", cfg.client_timeout);
  cfg.threshold_signatures = f.flag("threshold-signatures");
  if (f.flag("fast-path")) cfg.fast_path_wait = f.duration("fast-path-wait", node::kDefaultFastPathWait);

  std::unique_ptr<driver::Cluster> cluster;
  if (f.flag("in-process")) {
    cluster = std::make_unique<driver::MemCluster>(cfg.verbose);
  } else {
    auto exe = common::executable_path();
    if (!exe) {
      std::println(stderr, "locating this binary: {}", exe.error());
      return 1;
    }
    auto pc = driver::ProcCluster::start(*exe, cfg.verbose);
    if (!pc) {
      std::println(stderr, "starting the replicas: {}", pc.error());
      return 1;
    }
    cluster = std::move(*pc);
  }
  g_cluster.store(cluster.get());
  install_interrupt_handler();

  client::Hub hub(cluster->client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  driver::Driver d(cfg, cluster.get(), &hub, driver::stdout_sink());
  auto res = d.run_bench(bcfg);
  if (res) d.print_bench(*res);

  hub.stop();
  g_cluster.store(nullptr);
  cluster->close();
  if (!res) {
    std::println(stderr, "pbftbank_cpp bench: {}", res.error());
    return 1;
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  common::net_startup();
  if (argc < 2) {
    usage();
    return 2;
  }
  const std::string sub = argv[1];
  if (sub == "node") return run_node(argc, argv);
  if (sub == "run") return run_driver(argc, argv);
  if (sub == "bench") return run_bench(argc, argv);
  if (sub == "-h" || sub == "--help" || sub == "help") {
    usage();
    return 0;
  }
  std::println(stderr, "unknown subcommand \"{}\"\n", sub);
  usage();
  return 2;
}
