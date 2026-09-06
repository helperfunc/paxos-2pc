// The baseline test. It runs both supplied CSV files on the shipped defaults
// and compares the whole report, line for line, against the report the program
// produced before any of the bonus features existed
// (tests/baseline/{testcases,demo}.txt). That is the rule this port works to: a
// bonus feature may not change the output of a plain run, and it runs only when
// its own flag is given.
//
// Almost everything is compared literally: the per-transaction result lines,
// the PrintDB rows, the PrintStatus tables, the PrintView contents, the
// per-sequence PrintLog rows, the per-replica counters, the pending lists, and
// the money-conservation and agreement verdicts. Five things are normalised
// first, and each of them is normalised because it is not a property of the
// protocol:
//
//  1. Timings. Elapsed times, per-transaction latencies and throughput are
//     wall-clock measurements of this machine on this day.
//
//  2. The alive= field of the PrintLog header. The baseline says alive=false
//     for all seven replicas in every set, which was a reporting bug: the
//     driver quiesces the replicas before it collects their logs, so the flag
//     it printed described the collection, not the set. It now prints the
//     liveness the set was configured with, so the field cannot be compared
//     against a baseline that got it wrong. "the PrintLog header reports the
//     set's liveness" checks the corrected field directly.
//
//  3. The order in which concurrent events were recorded, which peers'
//     VIEW-CHANGE messages a replica had logged when the set ended, and which
//     of them a new leader put in the V set of its NEW-VIEW. Events are
//     recorded from several loops and a replica stops recording incoming
//     view-changes once it has entered the new view, so both are races. The
//     events block is compared as a sorted multiset, with the trigger that
//     started a view change folded together and the record of receiving a peer's
//     VIEW-CHANGE dropped, because a replica that installed the new view first
//     has none of them.
//
//  4. The consensus order of a set in which some client submits more than one
//     request in the same segment. The driver staggers each client's first
//     request so the leader sees them in file order, but a client's later
//     requests follow its own previous reply and race with everybody else's.
//     Set 10 of testcases.csv and set 5 of demo.csv are the two such sets. For
//     those the sequence numbers are masked, the log rows and status lines are
//     compared as sorted multisets, and the mid-flight balance a reply reports
//     is masked with them. What each request did, and the datastore every
//     replica ends with, are still compared exactly.
//
//  5. The number of view-change rounds in a set that starts rounds but
//     completes none. Set 7 of testcases.csv is the one: its faulty replica
//     signs everything wrong, so no leader is ever accepted and the replicas
//     rotate until the set ends. How many rotations fit in the wall clock is
//     timing, and every counter and event that scales with the rotations goes
//     with it. What is compared for such a set is its outcome: the replies, the
//     datastores, the per-sequence status, the log rows, the pending lists and
//     the counters that do not count rounds.
#include "doctest.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "msg/msg.hpp"
#include "testcase/testcase.hpp"

TEST_SUITE("baseline") {

namespace {

std::string project_dir() { return std::string(PBFT_PROJECT_DIR); }

// Case names one supplied CSV file and the report it has to reproduce.
struct Case {
  std::string name;
  std::string csv;
  std::string want;
};

const std::vector<Case>& cases() {
  static const std::vector<Case> v = {
      {"testcases", project_dir() + "/tests/testcases.csv", project_dir() + "/tests/baseline/testcases.txt"},
      {"demo", project_dir() + "/tests/demo.csv", project_dir() + "/tests/baseline/demo.txt"},
  };
  return v;
}

std::string read_file(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  REQUIRE_MESSAGE(in.good(), "cannot open ", path);
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

std::vector<std::string> split_lines(const std::string& s) {
  std::vector<std::string> out;
  std::string cur;
  for (char ch : s) {
    if (ch == '\n') {
      out.push_back(cur);
      cur.clear();
    } else if (ch != '\r') {
      cur.push_back(ch);
    }
  }
  out.push_back(cur);
  return out;
}

std::string trim_right_spaces(std::string s) {
  while (!s.empty() && s.back() == ' ') s.pop_back();
  return s;
}

std::string trim(const std::string& s) {
  std::size_t a = s.find_first_not_of(" \t");
  if (a == std::string::npos) return "";
  std::size_t b = s.find_last_not_of(" \t");
  return s.substr(a, b - a + 1);
}

bool starts_with(const std::string& s, const std::string& p) { return s.rfind(p, 0) == 0; }

// ---------------------------------------------------------------------------
// The normalisation rules
// ---------------------------------------------------------------------------

struct Res {
  std::regex running_set{R"(^Running set (\d+) \()"};
  std::regex rounds_line{
      R"(^highest view installed on an honest live replica: \d+; view changes completed: (\d+); view-change rounds started: (\d+)$)"};

  std::regex elapsed{R"(elapsed: [0-9][^,]*$)"};
  std::regex throughput{R"(^throughput: .*$)"};
  std::regex latency{R"(\(\d+ms\)$)"};
  std::regex alive{R"(alive=(?:true|false))"};
  std::regex no_reply{R"(NO REPLY after \d+ attempt\(s\)(?: \(.*\))?$)"};

  std::regex vc_received{R"(^    received VIEW-CHANGE for view \d+ from n\d+$)"};
  std::regex vc_timer{R"(^    timer expired with \d+ pending request\(s\); moving towards view (\d+)$)"};
  std::regex vc_join{R"(^    f\+1 view-change messages seen for view (\d+); joining$)"};
  std::regex round_line{
      R"(^  n\d+: (view-change round for view \d+: leader=n\d+) view-change messages from \[[^\]]*\] (new-view installed=\w+)$)"};
  std::regex round_leader{R"(for view \d+: leader=n\d+)"};
  std::regex v_header{R"(^  V \(\d+ view-change messages\):$)"};

  std::regex seq_row{R"(^  seq=\d+ +)"};
  std::regex seq_in_event{R"(seq=\d+ )"};
  std::regex status_line{R"(^PrintStatus\(\d+\): )"};
  // The mid-flight balance is printed in a fixed-width column, so the mask has
  // to swallow the padding with it and the line is right-trimmed afterwards.
  std::regex balance{R"(balance\(([A-J])\)=\d+ *)"};
  std::regex prepared_seq{R"(^(      prepared )seq=\d+ )"};

  std::regex round_count{R"(view-change rounds started: \d+$)"};
  std::regex vc_sent{R"(view-changes-sent=\d+)"};
  std::regex nv_sent{R"(new-views-sent=\d+)"};
  std::regex bad_sigs{R"(invalid-signatures-dropped=\d+)"};
  std::regex other_rejects{R"(other-rejects=\d+)"};
  std::regex log_header{R"(^(node=n\d+ alive=<x> )view=\d+ leader=n\d+( ))"};
  std::regex db_row{R"(^(n\d+ +)\d+( +))"};
};

const Res& res() {
  static const Res r;
  return r;
}

// running_set returns the set number a "Running set N (...)" line announces.
bool running_set(const std::string& l, int* out) {
  std::smatch m;
  if (!std::regex_search(l, m, res().running_set)) return false;
  *out = std::stoi(m[1].str());
  return true;
}

// Options says which sets need the two set-shaped normalisations.
struct Options {
  std::set<int> order_free;  // a client submits more than one request in a segment
  std::set<int> round_free;  // rounds started, none completed
};

// repeats_a_client_in_a_segment reports whether any client submits more than
// one request in the same segment of the set. Such a client's later requests
// follow its own previous reply rather than the driver's stagger, so they race
// with every other client's and the consensus order is not reproducible.
bool repeats_a_client_in_a_segment(const testcase::Set& s) {
  for (const auto& seg : driver::Driver::segments(s.txns)) {
    std::set<std::string> seen;
    for (std::size_t idx : seg)
      if (!seen.insert(s.txns[idx].client()).second) return true;
  }
  return false;
}

// round_free_sets finds the sets of a report that started view-change rounds
// and completed none.
std::set<int> round_free_sets(const std::string& report) {
  std::set<int> out;
  int set = 0;
  for (const auto& l : split_lines(report)) {
    if (running_set(l, &set)) continue;
    std::smatch m;
    if (!std::regex_search(l, m, res().rounds_line)) continue;
    if (std::stoi(m[1].str()) == 0 && std::stoi(m[2].str()) > 0) out.insert(set);
  }
  return out;
}

Options options_for(const std::string& csv, const std::string& want, const std::string& got) {
  auto sets = testcase::load(csv);
  REQUIRE(sets.has_value());
  Options o;
  for (const auto& s : *sets)
    if (repeats_a_client_in_a_segment(s)) o.order_free.insert(s.number);
  for (const auto* r : {&want, &got})
    for (int n : round_free_sets(*r)) o.round_free.insert(n);
  return o;
}

// is_view_change_event reports whether an event belongs to the view-change
// machinery, which in a round-free set repeats once per rotation.
bool is_view_change_event(const std::string& line) {
  const std::string l = trim(line);
  for (const char* p : {"timer expired with ", "f+1 view-change messages seen ", "VIEW-CHANGE to view ",
                        "received VIEW-CHANGE for view ", "dropped VIEW-CHANGE", "rejected VIEW-CHANGE",
                        "entered view ", "NEW-VIEW "}) {
    if (starts_with(l, p)) return true;
  }
  return false;
}

// canonical_event rewrites one recorded event, and returns "" for an event that
// is dropped altogether.
std::string canonical_event(const std::string& line, bool loose, bool rounds) {
  if (rounds && is_view_change_event(line)) return "";
  // Which of its peers' VIEW-CHANGE messages a replica had logged is a race,
  // and so is whether it logged any at all: a replica stops recording them the
  // moment it enters the new view, so one that received the NEW-VIEW first has
  // none. The event is therefore dropped rather than folded. Nothing is lost:
  // the round itself is compared in PrintView, and every replica's
  // view-changes-sent counter is compared literally.
  if (std::regex_search(line, res().vc_received)) return "";
  // Whether a replica moved because its own timer expired or because f+1 peers
  // were already moving is a race between the two.
  std::string l = std::regex_replace(line, res().vc_timer, "    moving towards view $1");
  l = std::regex_replace(l, res().vc_join, "    moving towards view $1");
  if (loose) {
    l = std::regex_replace(l, res().seq_in_event, "seq=<n> ");
    l = trim_right_spaces(std::regex_replace(l, res().balance, "balance($1)=<n> "));
  }
  return l;
}

// normalise_line applies the per-line rules.
std::string normalise_line(const std::string& line, bool loose, bool rounds) {
  std::string l = std::regex_replace(line, res().alive, "alive=<x>");
  l = std::regex_replace(l, res().elapsed, "elapsed: <t>");
  l = std::regex_replace(l, res().throughput, "throughput: <t>");
  l = std::regex_replace(l, res().latency, "(<t>)");
  // The retry rule names the silence it measured, which is a duration, and the
  // baseline predates the rule and names nothing.
  l = std::regex_replace(l, res().no_reply, "NO REPLY");
  if (loose) l = trim_right_spaces(std::regex_replace(l, res().balance, "balance($1)=<n> "));
  if (rounds) {
    l = std::regex_replace(l, res().round_count, "view-change rounds started: <n>");
    l = std::regex_replace(l, res().vc_sent, "view-changes-sent=<n>");
    l = std::regex_replace(l, res().nv_sent, "new-views-sent=<n>");
    l = std::regex_replace(l, res().bad_sigs, "invalid-signatures-dropped=<n>");
    l = std::regex_replace(l, res().other_rejects, "other-rejects=<n>");
    l = std::regex_replace(l, res().log_header, "$1view=<v> leader=<n>$2");
    l = std::regex_replace(l, res().db_row, "$1<v>$2");
  }
  return l;
}

// repeatable says which canonical lines may legitimately appear a different
// number of times in two runs: the ones the normalisation collapsed a racing
// set of peers or triggers into.
bool repeatable(const std::string& e) {
  const std::string t = trim(e);
  return starts_with(t, "moving towards view") || starts_with(t, "view-change round for view");
}

// dedupe_sorted sorts a block and drops the repetitions the normalisation
// created, so that a race over how many of the same canonical line were
// recorded cannot fail the comparison. An entry may itself be several lines.
std::vector<std::string> dedupe_sorted(std::vector<std::string> blk) {
  std::sort(blk.begin(), blk.end());
  std::vector<std::string> out;
  for (std::size_t i = 0; i < blk.size(); ++i) {
    if (i > 0 && blk[i] == blk[i - 1] && repeatable(blk[i])) continue;
    for (const auto& l : split_lines(blk[i])) out.push_back(l);
  }
  return out;
}

// normalise_report turns one report into the lines the comparison uses.
std::vector<std::string> normalise_report(const std::string& report, const Options& o) {
  const auto lines = split_lines(report);
  std::vector<std::string> out;
  int set = 0;
  for (std::size_t i = 0; i < lines.size();) {
    const std::string& l = lines[i];
    int n = 0;
    if (running_set(l, &n)) set = n;
    const bool loose = o.order_free.count(set) != 0;
    const bool rounds = o.round_free.count(set) != 0;

    // The PrintView section of a round-free set is one entry per round.
    if (rounds && starts_with(l, "-- PrintView --")) {
      out.emplace_back("-- PrintView -- <rounds not compared>");
      for (++i; i < lines.size() && !starts_with(lines[i], "-- "); ++i) {
      }
      continue;
    }
    // The V set of a NEW-VIEW carries whichever 2f+1 view-change messages the
    // leader gathered first, and each of them carries whatever its sender had
    // prepared when its own timer fired -- which may be all of it, some of it or
    // none of it. Both are races, so the block is compared as the sorted set of
    // distinct prepared certificates the V set contains, with the senders and
    // the grouping dropped. That union is what O is built from, and O is
    // compared literally straight afterwards; how many replicas each certificate
    // arrived from is not a property of the protocol.
    if (std::regex_search(l, res().v_header)) {
      out.push_back(l);
      ++i;
      std::vector<std::string> certs;
      while (i < lines.size() && starts_with(lines[i], "    VIEW-CHANGE from=")) {
        for (++i; i < lines.size() && starts_with(lines[i], "      prepared "); ++i) {
          std::string p = lines[i];
          if (loose) p = std::regex_replace(p, res().prepared_seq, "$1seq=<n> ");
          certs.push_back(std::move(p));
        }
      }
      std::sort(certs.begin(), certs.end());
      certs.erase(std::unique(certs.begin(), certs.end()), certs.end());
      for (auto& e : certs) out.push_back(std::move(e));
      continue;
    }
    // Which replicas reported a round, and whose messages each of them had
    // logged, is a race.
    if (l == "view-change rounds observed:") {
      out.push_back(l);
      ++i;
      std::vector<std::string> blk;
      for (; i < lines.size() && std::regex_search(lines[i], res().round_line); ++i) {
        std::string r = std::regex_replace(lines[i], res().round_line, "  $1 $2");
        if (rounds) r = std::regex_replace(r, res().round_leader, "for view <v>: leader=<n>");
        blk.push_back(std::move(r));
      }
      for (auto& e : dedupe_sorted(std::move(blk))) out.push_back(std::move(e));
      continue;
    }
    // The events of one replica, recorded from several loops.
    if (l == "  events:") {
      out.push_back(l);
      ++i;
      std::vector<std::string> blk;
      for (; i < lines.size() && starts_with(lines[i], "    "); ++i) {
        std::string e = canonical_event(lines[i], loose, rounds);
        if (!e.empty()) blk.push_back(std::move(e));
      }
      for (auto& e : dedupe_sorted(std::move(blk))) out.push_back(std::move(e));
      continue;
    }
    // The per-sequence log rows and the status table of an order-free set.
    if (loose && std::regex_search(l, res().seq_row)) {
      std::vector<std::string> blk;
      for (; i < lines.size() && std::regex_search(lines[i], res().seq_row); ++i)
        blk.push_back(std::regex_replace(lines[i], res().seq_row, "  seq=<n> "));
      std::sort(blk.begin(), blk.end());
      for (auto& e : blk) out.push_back(std::move(e));
      continue;
    }
    if (loose && std::regex_search(l, res().status_line)) {
      std::vector<std::string> blk;
      for (; i < lines.size() && std::regex_search(lines[i], res().status_line); ++i)
        blk.push_back(std::regex_replace(lines[i], res().status_line, "PrintStatus(<n>): "));
      std::sort(blk.begin(), blk.end());
      for (auto& e : blk) out.push_back(std::move(e));
      continue;
    }
    out.push_back(normalise_line(l, loose, rounds));
    ++i;
  }
  return out;
}

// dump writes a normalised report out, so that a failure can be read line by
// line.
void dump(const std::string& path, const std::vector<std::string>& lines) {
  std::ofstream out(path, std::ios::binary);
  for (const auto& l : lines) out << l << "\n";
}

// compare_to_baseline normalises both reports and reports the first
// differences.
void compare_to_baseline(const Case& bc, const std::string& got) {
  const std::string want = read_file(bc.want);
  const Options o = options_for(bc.csv, want, got);
  const auto a = normalise_report(want, o);
  const auto b = normalise_report(got, o);
  CHECK_MESSAGE(a.size() == b.size(), bc.name, ": the report has ", b.size(), " normalised lines, the baseline ",
                a.size());
  int bad = 0;
  for (std::size_t i = 0; i < a.size() && i < b.size(); ++i) {
    if (a[i] == b[i]) continue;
    if (++bad <= 10) {
      FAIL_CHECK(bc.name, ": line ", i + 1, " differs\n baseline: ", a[i], "\n      got: ", b[i]);
    }
  }
  if (bad > 10) FAIL_CHECK(bc.name, ": and ", bad - 10, " more differing line(s)");
  // A difference here is worth reading line by line, and the normalised form
  // is not something a reader can reconstruct by hand, so it is written out.
  if (bad > 0 || a.size() != b.size()) {
    dump(project_dir() + "/build/baseline-" + bc.name + ".want.txt", a);
    dump(project_dir() + "/build/baseline-" + bc.name + ".got.txt", b);
    MESSAGE("the normalised reports are in build/baseline-", bc.name, ".{want,got}.txt");
  }
}

// run_in_process runs one CSV file through the in-process driver on the shipped
// defaults and returns the whole report.
std::string run_in_process(const std::string& csv) {
  auto sets = testcase::load(csv);
  REQUIRE(sets.has_value());
  driver::Config cfg = driver::default_config();
  cfg.auto_run = true;
  // The flush epoch is inside every request digest, so the report only
  // reproduces a standalone run's digests if the sets are numbered the way a
  // standalone run numbers them.
  cfg.first_epoch = 1;
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto ok = d.run(*sets, nullptr);
  CHECK_MESSAGE(ok.has_value(), "running ", csv);
  hub.stop();
  cluster.close();
  return out;
}

}  // namespace

// The in-process driver on the shipped defaults, held to the pre-bonus
// baseline.
TEST_CASE("the default report matches the baseline") {
  for (const auto& bc : cases()) {
    CAPTURE(bc.name);
    compare_to_baseline(bc, run_in_process(bc.csv));
  }
}

// The real deployment -- seven operating system processes over TCP -- held to
// the same baseline. It is opt-in because it needs the loopback ports and
// doubles the suite's runtime: set PBFT_BASELINE_BIN=1 to run it.
TEST_CASE("the binary's report matches the baseline") {
  if (std::getenv("PBFT_BASELINE_BIN") == nullptr) {
    MESSAGE("set PBFT_BASELINE_BIN=1 to hold the seven-process deployment to the baseline too");
    return;
  }
  for (const auto& bc : cases()) {
    CAPTURE(bc.name);
    const std::string out_path = project_dir() + "/build/baseline-" + bc.name + ".out";
    // cmd.exe strips the first and last quote of a command that begins with
    // one, so the whole line is wrapped in an extra pair; without it a command
    // with several quoted paths is mis-parsed.
    const std::string cmd = std::string("\"\"") + PBFT_BINARY + "\" run --tests \"" + bc.csv +
                            "\" --auto > \"" + out_path + "\" 2>&1\"";
    const int rc = std::system(cmd.c_str());
    REQUIRE_MESSAGE(rc == 0, "running the binary on ", bc.csv, " exited ", rc);
    compare_to_baseline(bc, read_file(out_path));
    std::remove(out_path.c_str());
  }
}

// The direct check on the field the baseline cannot be compared against: a
// replica the set lists as live must say alive=true in its PrintLog header, and
// one left out of the live list must say alive=false. The bug this replaced
// printed false for all seven, because the header was rendered after the driver
// had quiesced them.
TEST_CASE("the PrintLog header reports the set's liveness") {
  auto sets = testcase::load(project_dir() + "/tests/testcases.csv");
  REQUIRE(sets.has_value());
  testcase::Set set;
  for (const auto& s : *sets)
    if (s.number == 2) set = s;  // live=[n1..n5]; n6 and n7 are not
  REQUIRE(set.number == 2);

  driver::Config cfg = driver::default_config();
  cfg.replica_timeout = driver::Millis(700);
  cfg.client_timeout = driver::Millis(1200);
  cfg.delay = driver::Millis(80);
  cfg.min_attempts = 3;
  cfg.stagger = driver::Millis(15);
  cfg.set_deadline = driver::Millis(60000);
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res_set = d.run_set(set);
  REQUIRE(res_set.has_value());
  out.clear();
  d.print_all_logs();
  hub.stop();
  cluster.close();

  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    const std::string want = "node=" + id + " alive=" + (set.is_live(id) ? "true" : "false") + " ";
    CHECK_MESSAGE(out.find(want) != std::string::npos, "PrintLog header for ", id, " does not say ", trim(want));
  }
}

}  // TEST_SUITE
