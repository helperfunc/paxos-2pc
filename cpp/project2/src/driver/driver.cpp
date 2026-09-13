#include "driver/driver.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <format>
#include <iostream>
#include <set>
#include <sstream>
#include <thread>

#include "common/timing.hpp"

namespace driver {

Config default_config() { return Config{}; }

Sink stdout_sink() {
  return [](std::string_view s) { std::fwrite(s.data(), 1, s.size(), stdout); };
}

Sink string_sink(std::string* out) {
  return [out](std::string_view s) { out->append(s); };
}

Driver::Driver(Config cfg, Cluster* cluster, client::Hub* hub, Sink out)
    : cfg_(std::move(cfg)), cluster_(cluster), hub_(hub), out_(std::move(out)) {}

// ---------------------------------------------------------------------------
// Running a set
// ---------------------------------------------------------------------------

// next_epoch hands out the flush epochs. They only have to be unique within a
// run and to keep increasing, so that nothing a replica or a client signed
// before a flush can be mistaken for part of the set that follows it. The
// counter is process-wide because the tests build several drivers over one
// cluster.
namespace {

int next_epoch() {
  static std::atomic<int> counter{0};
  return counter.fetch_add(1) + 1;
}

}  // namespace

// next_flush_epoch hands out this flush's epoch: the process-wide counter
// unless the driver was told to number its own sets from cfg_.first_epoch.
int Driver::next_flush_epoch() {
  if (cfg_.first_epoch <= 0) return next_epoch();
  return cfg_.first_epoch + flushes_++;
}

std::expected<void, std::string> Driver::flush(const testcase::Set& s) {
  const int epoch = next_flush_epoch();
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq req;
    req.op = msg::kOpFlush;
    req.cfg.set_number = s.number;
    req.cfg.epoch = epoch;
    req.cfg.alive = s.is_live(id);
    req.cfg.replica_timeout_ms = static_cast<int>(cfg_.replica_timeout.count());
    req.cfg.delay_ms = static_cast<int>(cfg_.delay.count());
    req.cfg.checkpoint_period = cfg_.checkpoint_period;
    req.cfg.fast_path_wait_ms = static_cast<int>(cfg_.fast_path_wait.count());
    req.cfg.threshold_signatures = cfg_.threshold_signatures;
    req.cfg.bench_accounts = cfg_.bench_accounts;
    req.cfg.bench_checking = cfg_.bench_checking;
    req.cfg.bench_savings = cfg_.bench_savings;
    req.cfg.verbose = cfg_.verbose;
    if (s.is_byzantine(id)) req.cfg.attacks = s.attacks;
    if (cfg_.stall_for.count() > 0 &&
        std::find(cfg_.stall_nodes.begin(), cfg_.stall_nodes.end(), id) != cfg_.stall_nodes.end()) {
      req.cfg.stall_ms = static_cast<int>(cfg_.stall_for.count());
      req.cfg.stall_run_ms = static_cast<int>(cfg_.stall_run_for.count());
      req.cfg.stall_after_sends = cfg_.stall_after;
      req.cfg.stall_cycles = cfg_.stall_cycles;
    }
    auto resp = cluster_->control(id, req);
    if (!resp) return std::unexpected(std::format("flushing {} for set {}: {}", id, s.number, resp.error()));
  }
  hub_->set_timings(cfg_.client_timeout, cfg_.min_attempts, cfg_.client_stall_window, cfg_.max_attempts);
  // Reset last, so that the silence the retry rule measures starts when the set
  // does rather than when its parameters were installed.
  hub_->reset(epoch, cfg_.verbose);
  return {};
}

std::vector<std::vector<std::size_t>> Driver::segments(const std::vector<testcase::Txn>& txns) {
  std::vector<std::vector<std::size_t>> out;
  std::vector<std::size_t> cur;
  msg::ReqType kind = msg::ReqType::kTransfer;
  for (std::size_t i = 0; i < txns.size(); ++i) {
    if (!cur.empty() && txns[i].type != kind) {
      out.push_back(cur);
      cur.clear();
    }
    kind = txns[i].type;
    cur.push_back(i);
  }
  if (!cur.empty()) out.push_back(cur);
  return out;
}

std::expected<SetResult, std::string> Driver::run_set(const testcase::Set& s) {
  auto ok = flush(s);
  if (!ok) return std::unexpected(ok.error());

  SetResult res;
  res.set = s;
  res.outcomes.assign(s.txns.size(), client::Outcome{});
  const auto start = std::chrono::steady_clock::now();
  const auto generation = hub_->generation();

  // Transactions are dispatched in file order. Different clients run in
  // parallel; a single client is closed-loop and waits for its previous reply.
  // Read-only rows form their own segment so that they observe the state
  // produced by the transfers written before them in the file.
  for (const auto& seg : segments(s.txns)) {
    std::vector<client::Row> rows;
    rows.reserve(seg.size());
    for (std::size_t idx : seg) {
      const auto& t = s.txns[idx];
      rows.push_back(client::Row{static_cast<int>(idx), t.type, t.sender, t.receiver, t.amount, ""});
    }
    const auto elapsed = std::chrono::duration_cast<Millis>(std::chrono::steady_clock::now() - start);
    auto outcomes = hub_->run_segment(rows, cfg_.stagger, std::max(Millis(0), cfg_.set_deadline - elapsed),
                                     generation);
    for (std::size_t k = 0; k < seg.size() && k < outcomes.size(); ++k) res.outcomes[seg[k]] = std::move(outcomes[k]);
  }
  res.elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);

  // Wait for the replicas to stop executing, then stop them so the inspection
  // commands see a stable state.
  await_quiescence();
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpQuiesce;
    (void)cluster_->control(id, q);
  }

  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintDB;
    auto r = cluster_->control(id, q);
    if (!r) {
      // A replica that has gone away costs us its row; it must not cost us the
      // report for this set or the sets that follow.
      res.unreachable.push_back(std::format("{}: {}", id, r.error()));
      continue;
    }
    res.balances[id] = r->balances;
    if (r->view > res.final_view && s.is_live(id) && !s.is_byzantine(id)) res.final_view = r->view;
  }
  const auto [installed, rounds] = view_stats();
  res.installed = installed;
  res.rounds = rounds;
  for (const auto& o : res.outcomes) {
    if (o.ok) {
      ++res.executed;
    } else {
      ++res.no_reply;
      if (o.skipped) ++res.skipped;
    }
  }
  const auto [consistent, conserved] = invariants(s, res);
  res.consistent = consistent;
  res.conserved = conserved;
  return res;
}

// await_quiescence waits until no replica has executed anything for a short
// while, so that the datastores compared afterwards are the ones the set
// finished with.
//
// A fixed pause was not enough. The clients need only f+1 replies, so a set can
// complete while a straggler is still working through its backlog -- and on a
// busy machine that straggler is still behind when the comparison runs, which
// the report then calls a disagreement. It is not one: the replica had not
// disagreed, it had not finished. So the driver watches the replicas' execution
// counters instead of guessing, and gives up after a bounded wait so a replica
// that is genuinely stuck cannot hang the run. The wait is generous because the
// only cost of waiting is the report arriving later.
void Driver::await_quiescence() {
  constexpr auto kPoll = std::chrono::milliseconds(100);
  constexpr int kStable = 3;  // consecutive polls with no execution anywhere
  constexpr auto kLimit = std::chrono::seconds(10);
  const auto deadline = std::chrono::steady_clock::now() + kLimit;
  std::map<std::string, int> last;
  int quiet = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(kPoll);
    bool moved = false;
    for (const auto& id : msg::node_ids()) {
      msg::ControlReq q;
      q.op = msg::kOpPrintDB;
      auto r = cluster_->control(id, q);
      if (!r) continue;
      const auto prev = last.find(id);
      if (prev == last.end() || prev->second != r->stats.executed) moved = true;
      last[id] = r->stats.executed;
    }
    if (moved) {
      quiet = 0;
      continue;
    }
    if (++quiet >= kStable) return;
  }
}

// view_stats counts the views a quorum of replicas actually installed and the
// number of view-change rounds that were started.
std::pair<int, int> Driver::view_stats() {
  std::map<int, int> holders;
  std::set<int> seen;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintView;
    auto r = cluster_->control(id, q);
    if (!r) continue;
    for (const auto& nv : r->new_views) ++holders[nv.view];
    for (const auto& line : r->lines) {
      int v = 0;
      if (std::sscanf(line.c_str(), "view-change round for view %d", &v) == 1) seen.insert(v);
    }
  }
  int installed = 0;
  for (const auto& [view, count] : holders)
    if (count >= msg::kQuorum) ++installed;
  return {installed, static_cast<int>(seen.size())};
}

namespace {

bool equal_ints(const std::vector<int>& a, const std::vector<int>& b) { return a == b; }

// dark_target reports whether a Byzantine replica in this set was configured to
// keep id in the dark. Such a replica legitimately falls behind, because
// checkpointing is not implemented.
bool dark_target(const testcase::Set& s, const std::string& id) {
  return !s.byzantine.empty() && s.attacks.is_dark(id);
}

}  // namespace

// invariants checks that money is conserved on every live replica and that the
// live replicas that were not kept in the dark agree on the final state.
std::pair<bool, bool> Driver::invariants(const testcase::Set& s, const SetResult& res) {
  bool consistent = true;
  bool conserved = true;
  // comparable is the set the agreement claim is about: live replicas that are
  // honest and that no Byzantine replica kept in the dark. The reference has to
  // come from that set too. Taking the first live replica instead is what made
  // this check vacuous in set 10, where n1 — the first live replica — is one of
  // the two the Byzantine n7 keeps in the dark: every comparison was skipped
  // because one side was a dark target, and the report said the replicas agreed
  // whatever they held.
  auto comparable = [&](const std::string& id) { return !s.is_byzantine(id) && !dark_target(s, id); };
  const std::vector<int>* reference = nullptr;
  for (const auto& id : s.live) {
    const auto it = res.balances.find(id);
    if (it == res.balances.end() || !comparable(id)) continue;
    reference = &it->second;
    break;
  }
  for (const auto& id : s.live) {
    const auto it = res.balances.find(id);
    if (it == res.balances.end()) continue;  // did not answer; already reported
    int sum = 0;
    for (int b : it->second) sum += b;
    if (sum != msg::kStartingBalance * msg::kNumClients) conserved = false;
    if (!comparable(id) || reference == nullptr) continue;
    if (!equal_ints(*reference, it->second)) consistent = false;
  }
  return {consistent, conserved};
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

void Driver::summary(const SetResult& res) {
  const auto& s = res.set;
  auto list = [](const std::vector<std::string>& v) {
    std::string out = "[";
    for (std::size_t i = 0; i < v.size(); ++i) {
      if (i > 0) out += " ";
      out += v[i];
    }
    return out + "]";
  };
  printf_("\n=== Set {} ===\n", s.number);
  printf_("live={} byzantine={} attack={}\n", list(s.live), list(s.byzantine), s.attack_raw);
  const double elapsed_ms = std::chrono::duration<double, std::milli>(res.elapsed).count();
  printf_("transactions: {}, replied: {}, no reply: {}, elapsed: {:.1f}ms\n", s.txns.size(), res.executed, res.no_reply,
          elapsed_ms);
  if (res.skipped > 0) printf_("  {} unanswered transaction(s) were skipped before submission\n", res.skipped);
  for (const auto& o : res.outcomes) {
    if (!o.req) continue;
    printf_("  {}\n", o.str());
  }
  std::chrono::nanoseconds lat{0};
  int n = 0;
  for (const auto& o : res.outcomes) {
    if (!o.ok) continue;
    lat += o.latency;
    ++n;
  }
  if (n > 0) {
    const double tps = common::completion_rate(n, res.elapsed);
    printf_("throughput: {:.1f} replies/s over {:.1f}ms, average latency {:.1f} ms\n", tps, elapsed_ms,
            std::chrono::duration<double, std::milli>(lat).count() / static_cast<double>(n));
  }
  printf_(
      "highest view installed on an honest live replica: {}; view changes completed: {}; view-change rounds "
      "started: {}\n",
      res.final_view, res.installed, res.rounds);
  printf_("money conserved on every live replica: {}; honest live replicas agree: {}\n", res.conserved,
          res.consistent);
  for (const auto& u : res.unreachable) printf_("  ! replica did not answer the inspection calls: {}\n", u);
}

void Driver::print_db() {
  printf_("\n-- PrintDB --\n");
  printf_("{:<6} {:<6}", "node", "view");
  for (const auto& c : msg::client_ids()) printf_(" {:>4}", c);
  printf_("  {:>6}\n", "total");
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintDB;
    auto r = cluster_->control(id, q);
    if (!r) {
      printf_("{:<6} <unreachable: {}>\n", id, r.error());
      continue;
    }
    int sum = 0;
    printf_("{:<6} {:<6}", id, r->view);
    for (int b : r->balances) {
      printf_(" {:>4}", b);
      sum += b;
    }
    printf_("  {:>6}\n", sum);
  }
}

void Driver::print_status(int seq) {
  printf_("PrintStatus({}):", seq);
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintStatus;
    q.seq = seq;
    auto r = cluster_->control(id, q);
    if (!r) {
      printf_(" {}=?", id);
      continue;
    }
    printf_(" {}={:<2}", id, r->status);
  }
  printf_("\n");
}

std::vector<int> Driver::all_seqs() {
  std::set<int> all;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintDB;
    auto r = cluster_->control(id, q);
    if (!r) continue;
    for (int s : r->seqs) all.insert(s);
  }
  return std::vector<int>(all.begin(), all.end());
}

void Driver::print_all_status() {
  const auto seqs = all_seqs();
  printf_("\n-- PrintStatus (all sequence numbers) --\n");
  if (seqs.empty()) {
    printf_("(no consensus instance was started)\n");
    return;
  }
  for (int s : seqs) print_status(s);
}

void Driver::print_log(const std::string& id) {
  msg::ControlReq q;
  q.op = msg::kOpPrintLog;
  auto r = cluster_->control(id, q);
  if (!r) {
    printf_("PrintLog({}): <unreachable: {}>\n", id, r.error());
    return;
  }
  printf_("\n-- PrintLog({}) --\n", id);
  for (const auto& l : r->lines) printf_("{}\n", l);
}

void Driver::print_all_logs() {
  for (const auto& id : msg::node_ids()) print_log(id);
}

void Driver::print_view() {
  printf_("\n-- PrintView --\n");
  struct Entry {
    msg::NewViewDump dump;
    std::vector<std::string> holders;
  };
  std::map<int, Entry> by_view;
  std::vector<std::string> rounds;
  std::set<std::string> seen_round;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintView;
    auto r = cluster_->control(id, q);
    if (!r) continue;
    for (const auto& nv : r->new_views) {
      auto it = by_view.find(nv.view);
      if (it == by_view.end()) it = by_view.emplace(nv.view, Entry{nv, {}}).first;
      it->second.holders.push_back(id);
    }
    for (const auto& line : r->lines) {
      if (seen_round.insert(line).second) rounds.push_back(id + ": " + line);
    }
  }
  if (by_view.empty()) printf_("no NEW-VIEW message was exchanged during this set\n");
  for (const auto& [v, e] : by_view) {
    const auto& nv = e.dump;
    std::string holders;
    for (std::size_t i = 0; i < e.holders.size(); ++i) {
      if (i > 0) holders += ", ";
      holders += e.holders[i];
    }
    printf_("NEW-VIEW view={} leader={} accepted by [{}]\n", nv.view, nv.leader, holders);
    printf_("  V ({} view-change messages):\n", nv.view_changes.size());
    for (const auto& vc : nv.view_changes) {
      // The checkpoint certificate and the digest of min-s are what
      // checkpointing adds to a VIEW-CHANGE. Without it C is empty for every
      // replica in every set, so the columns are left out rather than printed
      // as a row of zeroes the plain protocol never showed.
      std::string chk;
      if (cfg_.checkpoint_period > 0) {
        chk = std::format("checkpoint-certificate={}{} ", vc.num_c,
                          vc.min_s_digest.empty() ? std::string() : " digest=" + vc.min_s_digest);
      }
      printf_("    VIEW-CHANGE from={} new-view={} min-s={} {}prepared={}\n", vc.from, vc.new_view, vc.min_s, chk,
              vc.prepared.size());
      for (const auto& p : vc.prepared)
        printf_("      prepared seq={} view={} digest={} req={} prepares={}\n", p.seq, p.view, p.digest, p.summary,
                p.num_prepares);
      for (const auto& p : vc.fast_votes)
        printf_("      fast-vote seq={} view={} digest={} req={}\n", p.seq, p.view, p.digest, p.summary);
    }
    printf_("  O ({} pre-prepares for the new view):\n", nv.o.size());
    for (const auto& o : nv.o) printf_("      PRE-PREPARE seq={} digest={} req={}\n", o.seq, o.digest, o.summary);
  }
  if (!rounds.empty()) {
    printf_("view-change rounds observed:\n");
    for (const auto& r : rounds) printf_("  {}\n", r);
  }
}

void Driver::print_checkpoints() {
  printf_("\n-- PrintCheckpoints --\n");
  bool any = false;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintCheckpoints;
    auto r = cluster_->control(id, q);
    if (!r) {
      printf_("{:<4} <unreachable: {}>\n", id, r.error());
      continue;
    }
    const auto& c = r->checkpoints;
    printf_("{:<4} period={:<4} executed-to={:<4} stable={}", id, c.period, c.last_exec, c.stable_seq);
    if (c.stable_seq > 0) printf_(" digest={}", c.stable_digest);
    printf_("\n");
    for (const auto& p : c.points) {
      any = true;
      std::string signers;
      for (std::size_t i = 0; i < p.signers.size(); ++i) {
        if (i > 0) signers += ", ";
        signers += p.signers[i];
      }
      printf_("      seq={:<4} own={:<13} matching={}/{} stable={:<5} from=[{}]\n", p.seq,
              p.digest.empty() ? std::string("(not reached)") : p.digest, p.matching, p.total, p.stable, signers);
    }
    for (const auto& t : c.transfers) {
      any = true;
      printf_("      {}\n", t);
    }
  }
  if (!any) {
    if (cfg_.checkpoint_period <= 0) {
      printf_("checkpointing is off; run with --checkpoint-period <n> to switch it on\n");
      return;
    }
    printf_("no replica reached a checkpoint in this set (the period is {} executed requests)\n",
            cfg_.checkpoint_period);
  }
}

namespace {

// SinkGuard diverts a sink into a string for as long as it lives and puts the
// old one back afterwards, whatever happens in between.
class SinkGuard {
 public:
  SinkGuard(Sink* slot, std::string* into) : slot_(slot), saved_(std::move(*slot)) { *slot_ = string_sink(into); }
  ~SinkGuard() { *slot_ = std::move(saved_); }
  SinkGuard(const SinkGuard&) = delete;
  SinkGuard& operator=(const SinkGuard&) = delete;

 private:
  Sink* slot_;
  Sink saved_;
};

}  // namespace

std::string Driver::capture(const std::function<void()>& fn) {
  std::string text;
  SinkGuard guard(&out_, &text);
  fn();
  return text;
}

// render builds a completed set's whole report -- every section, in the order
// --auto has always printed them -- and hands back the buffer. It is called
// once per set, at the moment the set finishes, in every mode, so that the
// replicas are asked exactly once and everything printed for that set
// afterwards is a selection out of these bytes rather than a fresh measurement.
// That is what makes 'printall' the --auto block and not merely something that
// resembles it: a 'bench' at the prompt moves the deployment on, and the report
// of the set that ran before it does not move with it.
Report Driver::render(const SetResult& res) {
  Report rep;
  auto into = [&](Section id, auto&& fn) { rep.push_back(Part{id, capture(fn)}); };
  into(Section::kSummary, [&] { summary(res); });
  into(Section::kDb, [&] { print_db(); });
  into(Section::kStatus, [&] { print_all_status(); });
  into(Section::kView, [&] { print_view(); });
  // Only when checkpointing was asked for; a section that is not part of the
  // block is not rendered into it. The prompt command stays available either
  // way, and says so when nothing was configured.
  if (cfg_.checkpoint_period > 0) into(Section::kCheckpoints, [&] { print_checkpoints(); });
  into(Section::kLogs, [&] { print_all_logs(); });
  return rep;
}

// emit prints the selected sections of a rendered report, in the order they
// were rendered. --summary is a section left out here rather than a second
// formatter that would have to be kept in step with the first.
void Driver::emit(const Report& rep, Sections sections) {
  for (const auto& part : rep)
    if (sections.has(part.id)) out_(part.text);
}

void Driver::print_all() {
  if (!last_) {
    printf_("no set has completed yet\n");
    return;
  }
  emit(*last_);
}

// ---------------------------------------------------------------------------
// Interactive loop
// ---------------------------------------------------------------------------

std::expected<void, std::string> Driver::run(const std::vector<testcase::Set>& sets, std::istream* in) {
  std::set<int> want(cfg_.sets.begin(), cfg_.sets.end());
  std::vector<int> failed;
  for (const auto& s : sets) {
    if (!want.empty() && want.count(s.number) == 0) continue;
    printf_("\n#############################################################\n");
    printf_("Running set {} ({} transactions)\n", s.number, s.txns.size());
    auto res = run_set(s);
    if (!res) {
      // Setting a set up can fail, for instance because a replica has died, but
      // that is this set's problem. Say so where the report would have been and
      // carry on with the next one.
      printf_("\n!! set {} could not be run: {}\n", s.number, res.error());
      failed.push_back(s.number);
      continue;
    }
    // The whole report is rendered here, when the set completes, whatever the
    // mode: --auto renders it because this is where --auto prints, and the
    // prompt renders it because 'printall' has to be able to hand back these
    // bytes later. What differs between the modes is only which of the rendered
    // sections are printed now.
    last_ = render(*res);
    if (cfg_.auto_run) {
      emit(*last_, cfg_.summary_only ? Sections::brief() : Sections::all());
      continue;
    }
    emit(*last_, Sections::at_prompt());
    if (in == nullptr) continue;
    if (prompt(*in, s)) break;
  }
  if (!failed.empty()) {
    std::string list = "[";
    for (std::size_t i = 0; i < failed.size(); ++i) {
      if (i > 0) list += " ";
      list += std::to_string(failed[i]);
    }
    list += "]";
    return std::unexpected(std::format("could not run set(s) {}; see the messages above", list));
  }
  return {};
}

bool Driver::prompt(std::istream& in, const testcase::Set& s) {
  printf_("\nSet {} finished. Type 'help' for the available commands, 'next' to continue.\n", s.number);
  for (;;) {
    printf_("set {}> ", s.number);
    std::string line;
    if (!std::getline(in, line)) return true;
    std::istringstream ls(line);
    std::vector<std::string> fields;
    std::string f;
    while (ls >> f) fields.push_back(f);
    if (fields.empty()) continue;
    std::string cmd = fields[0];
    std::transform(cmd.begin(), cmd.end(), cmd.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    if (cmd == "next" || cmd == "n" || cmd == "skip") return false;
    if (cmd == "quit" || cmd == "q" || cmd == "exit") return true;
    if (cmd == "printdb" || cmd == "db") {
      print_db();
    } else if (cmd == "printview" || cmd == "view") {
      print_view();
    } else if (cmd == "printcheckpoints" || cmd == "checkpoints" || cmd == "cp") {
      print_checkpoints();
    } else if (cmd == "printall" || cmd == "all") {
      print_all();
    } else if (cmd == "bench" || cmd == "smallbank") {
      bench::Config bcfg;
      if (fields.size() > 1) {
        int n = 0;
        try {
          n = std::stoi(fields[1]);
        } catch (const std::exception&) {
          n = 0;
        }
        if (n <= 0) {
          printf_("usage: bench [operations]\n");
          continue;
        }
        bcfg.ops = n;
      }
      auto res = run_bench(bcfg);
      if (!res) {
        printf_("bench: {}\n", res.error());
        continue;
      }
      print_bench(*res);
      printf_("\nThe cluster has been flushed for the benchmark; 'next' starts the following set from a clean "
              "state.\n");
    } else if (cmd == "printstatus" || cmd == "status") {
      if (fields.size() < 2) {
        print_all_status();
        continue;
      }
      try {
        print_status(std::stoi(fields[1]));
      } catch (const std::exception&) {
        printf_("usage: printstatus <sequence number>\n");
      }
    } else if (cmd == "printlog" || cmd == "log") {
      if (fields.size() < 2) {
        print_all_logs();
        continue;
      }
      print_log(fields[1]);
    } else if (cmd == "help" || cmd == "h" || cmd == "?") {
      printf_("  next              run the next set\n");
      printf_("  skip              same as next\n");
      printf_("  printdb           balances at every replica\n");
      printf_("  printstatus [seq] status of one sequence number (or all) at every replica\n");
      printf_("  printlog [node]   log of one replica (or all)\n");
      printf_("  printview         every NEW-VIEW message of this set\n");
      printf_("  printcheckpoints  the checkpoints and state transfers of this set\n");
      printf_("  printall          the report of the last completed set, exactly as --auto printed it\n");
      printf_("  bench [ops]       run the SmallBank benchmark (default {} operations)\n", bench::Config{}.ops);
      printf_("  quit              stop\n");
    } else {
      printf_("unknown command \"{}\"; type 'help'\n", fields[0]);
    }
  }
}

}  // namespace driver
