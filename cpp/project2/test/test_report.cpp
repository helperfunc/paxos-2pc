// The per-set report: the block --auto prints after every set, the prompt's
// 'printall', which prints that same block again on demand, and --summary,
// which prints a slice of it.
//
// The report is rendered once, when the set finishes, into a buffer of
// (section, text) pairs, and all three are selections out of that one buffer.
// This suite is what holds them together. It requires 'printall' to hand back
// the very bytes --auto printed -- and it asks for them after a benchmark has
// flushed the cluster and re-seeded every datastore, so a report that was
// measured again rather than replayed could not possibly still match. It
// requires --summary to be the block's first two sections and nothing else.
#include "doctest.h"

#include <cstdlib>
#include <format>
#include <sstream>
#include <string>
#include <vector>

#include "bench/bench.hpp"
#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "testcase/testcase.hpp"

TEST_SUITE("report") {

namespace {

double time_scale() {
  static const double s = [] {
    const char* v = std::getenv("PBFT_TIME_SCALE");
    if (v == nullptr) return 1.0;
    try {
      const double d = std::stod(v);
      return d > 0 ? d : 1.0;
    } catch (const std::exception&) {
      return 1.0;
    }
  }();
  return s;
}

driver::Millis scaled(long long ms) {
  return driver::Millis(static_cast<long long>(static_cast<double>(ms) * time_scale()));
}

// report_config runs the shipped behaviour on the integration suite's shorter
// timers, and selects the one set these tests need.
driver::Config report_config() {
  driver::Config c = driver::default_config();
  c.replica_timeout = scaled(700);
  c.client_timeout = scaled(1200);
  c.delay = scaled(80);
  c.min_attempts = 3;
  c.stagger = scaled(15);
  c.set_deadline = scaled(60000);
  c.sets = {1};
  return c;
}

// small_bench is a benchmark short enough to run inside a unit test. What it is
// for here is its side effect: it flushes every replica and seeds a SmallBank
// account population, so every datastore, view and log in the deployment is a
// different one afterwards.
bench::Config small_bench() {
  bench::Config c;
  c.ops = 20;
  c.accounts = 20;
  c.hot = 4;
  return c;
}

// demo_sets loads demo.csv. Set 1 -- five transfers and five balance reads on
// five live, honest replicas -- is the set these tests run: nothing fails in it,
// so it finishes in a second or two, and its report still carries every section.
std::vector<testcase::Set> demo_sets() {
  auto sets = testcase::load(std::string(PBFT_PROJECT_DIR) + "/tests/demo.csv");
  REQUIRE(sets.has_value());
  return *sets;
}

// block_of returns the report of set 1 out of a session: everything from the
// header of the summary onwards, which is exactly the sections the driver
// rendered for it.
std::string block_of(const std::string& session) {
  const auto start = session.find("\n=== Set 1 ===\n");
  REQUIRE(start != std::string::npos);
  return session.substr(start);
}

// headers lists the section headers of a report in the order they appear, which
// is the section list a reader actually sees.
std::vector<std::string> headers(const std::string& text) {
  std::vector<std::string> out;
  std::istringstream in(text);
  std::string line;
  while (std::getline(in, line)) {
    if (line.starts_with("=== ") || (line.starts_with("-- ") && line.ends_with(" --"))) out.push_back(line);
  }
  return out;
}

// section_names names the sections of a rendered report, so that the list
// itself can be checked and not only the headers the sections happen to print.
std::vector<std::string> section_names(const driver::Report& rep) {
  std::vector<std::string> out;
  for (const auto& part : rep) {
    switch (part.id) {
      case driver::Section::kSummary:
        out.push_back("summary");
        break;
      case driver::Section::kDb:
        out.push_back("db");
        break;
      case driver::Section::kStatus:
        out.push_back("status");
        break;
      case driver::Section::kView:
        out.push_back("view");
        break;
      case driver::Section::kCheckpoints:
        out.push_back("checkpoints");
        break;
      case driver::Section::kLogs:
        out.push_back("logs");
        break;
    }
  }
  return out;
}

// all_headers is the section list of a full --auto block.
std::vector<std::string> all_headers() {
  return {"=== Set 1 ===",      "-- PrintDB --",      "-- PrintStatus (all sequence numbers) --",
          "-- PrintView --",    "-- PrintLog(n1) --", "-- PrintLog(n2) --",
          "-- PrintLog(n3) --", "-- PrintLog(n4) --", "-- PrintLog(n5) --",
          "-- PrintLog(n6) --", "-- PrintLog(n7) --"};
}

// prompt_blocks splits a piped prompt session into what each command printed.
// The driver writes "set N> " before it reads a line, so the text between two
// prompts is the output of exactly one command.
std::vector<std::string> prompt_blocks(const std::string& session, int set_number) {
  const std::string marker = std::format("set {}> ", set_number);
  std::vector<std::string> out;
  std::size_t pos = session.find(marker);
  while (pos != std::string::npos) {
    const std::size_t begin = pos + marker.size();
    const std::size_t next = session.find(marker, begin);
    out.push_back(session.substr(begin, next == std::string::npos ? std::string::npos : next - begin));
    pos = next;
  }
  return out;
}

// Deployment is a driver over an in-process cluster, which every test here
// needs and none of them varies.
struct Deployment {
  explicit Deployment(const driver::Config& cfg)
      : cluster(false),
        hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts),
        d(cfg, &cluster, &hub, driver::string_sink(&out)) {
    hub.start();
  }
  ~Deployment() {
    hub.stop();
    cluster.close();
  }
  Deployment(const Deployment&) = delete;
  Deployment& operator=(const Deployment&) = delete;

  std::string out;
  driver::MemCluster cluster;
  client::Hub hub;
  driver::Driver d;
};

}  // namespace

// The claim 'printall' makes: the report of the last completed set, exactly as
// --auto printed it. This runs the real --auto path, keeps the bytes it
// printed, then moves the deployment on -- a benchmark flushes all seven
// replicas and re-seeds their datastores -- and requires 'printall' to still
// produce those same bytes. Anything that asked the replicas again would print
// the benchmark's cluster instead, which is what the last check pins.
TEST_CASE("printall replays the block --auto printed, byte for byte") {
  const auto sets = demo_sets();
  driver::Config cfg = report_config();
  cfg.auto_run = true;
  Deployment dep(cfg);

  auto ok = dep.d.run(sets, nullptr);
  CHECK_MESSAGE(ok.has_value(), "running set 1 of demo.csv");
  const std::string block = block_of(dep.out);
  // The whole block, not a fragment of one: every section --auto prints is in
  // the bytes being compared.
  CHECK(headers(block) == all_headers());

  auto measured = dep.d.run_bench(small_bench());
  REQUIRE_MESSAGE(measured.has_value(), "running the benchmark that moves the deployment on");
  dep.out.clear();
  dep.d.print_db();
  const std::string live_db = dep.out;

  dep.out.clear();
  dep.d.print_all();
  const std::string replay = dep.out;

  CHECK_MESSAGE(replay == block, "printall did not reproduce the block --auto printed");
  // And the deployment really had moved on, so the comparison above was not
  // satisfied by nothing having changed.
  CHECK_MESSAGE(block.find(live_db) == std::string::npos,
                "the benchmark left PrintDB unchanged, so this run proves nothing about re-querying");
}

// The same claim at the prompt, where the defect used to show: printall,
// bench, printall. The two blocks have to be the same block, and the live
// printdb in between has to disagree with it -- the report is the set's, the
// print commands are the cluster's.
TEST_CASE("a bench between two printalls does not change what they print") {
  const auto sets = demo_sets();
  Deployment dep(report_config());

  std::istringstream in("printall\nbench 20\nprintdb\nprintall\nquit\n");
  auto ok = dep.d.run(sets, &in);
  CHECK_MESSAGE(ok.has_value(), "running set 1 of demo.csv");

  const auto blocks = prompt_blocks(dep.out, 1);
  REQUIRE(blocks.size() >= 4);
  const std::string& first = blocks[0];
  const std::string& live_db = blocks[2];
  const std::string& second = blocks[3];

  CHECK_MESSAGE(first == second, "printall printed a different report after a bench had flushed the cluster");
  CHECK(headers(first) == all_headers());
  CHECK_MESSAGE(first.find(live_db) == std::string::npos,
                "printdb after the bench agreed with the report, so the bench changed nothing");

  // The summary the prompt printed when the set finished is the report's first
  // section, so the block opens with the lines the reader has already seen --
  // the same bytes, out of the same rendering.
  const auto start = dep.out.find("\n=== Set 1 ===\n");
  const auto end = dep.out.find("\nSet 1 finished.", start);
  REQUIRE(start != std::string::npos);
  REQUIRE(end != std::string::npos);
  CHECK(first.starts_with(dep.out.substr(start, end - start)));
}

// Before a set has finished there is nothing to report, and printall says so
// rather than printing an empty block.
TEST_CASE("printall says so when no set has completed") {
  Deployment dep(report_config());
  dep.d.print_all();

  CHECK(dep.out == "no set has completed yet\n");
}

namespace {

// run_auto runs the set under --auto, with or without --summary, and returns
// what it printed; rendered, when given, takes a copy of the buffer it printed
// from.
std::string run_auto(bool summary_only, driver::Report* rendered = nullptr) {
  const auto sets = demo_sets();
  driver::Config cfg = report_config();
  cfg.auto_run = true;
  cfg.summary_only = summary_only;
  Deployment dep(cfg);
  auto ok = dep.d.run(sets, nullptr);
  CHECK_MESSAGE(ok.has_value(), "running set 1 of demo.csv");
  if (rendered != nullptr && dep.d.last_report() != nullptr) *rendered = *dep.d.last_report();
  return dep.out;
}

}  // namespace

// --summary keeps the summary block and PrintDB and drops the per-replica
// detail. The section list is checked exactly, in both directions: what the
// short report has and what the long one has.
TEST_CASE("--auto --summary prints the summary and PrintDB and nothing else") {
  driver::Report rendered;
  const std::string brief = run_auto(true);
  const std::string full = run_auto(false, &rendered);

  CHECK(headers(brief) == std::vector<std::string>{"=== Set 1 ===", "-- PrintDB --"});
  CHECK(headers(full) == all_headers());
  // PrintCheckpoints is rendered into the block only when checkpointing is on,
  // so with it off the buffer --summary selects from does not carry one and
  // --summary is not what could switch a section on.
  CHECK(section_names(rendered) == std::vector<std::string>{"summary", "db", "status", "view", "logs"});

  // What --summary keeps: the header, one line per transaction, the counts and
  // the two verdicts, and the datastore of every replica.
  for (const char* kept : {"live=[n1 n2 n3 n4 n5]", "transactions: 10, replied: ",
                           "money conserved on every live replica: ", "\nn7    "}) {
    CAPTURE(kept);
    CHECK_MESSAGE(brief.find(kept) != std::string::npos, "--summary dropped ", kept);
  }
  // The per-transaction result lines, whatever the transactions did.
  CHECK(brief.find("\n  (A, B, 1)      A        ") != std::string::npos);
  CHECK_MESSAGE(brief.find("PrintStatus(1):") == std::string::npos, "--summary printed a PrintStatus line");
}

// --summary is a selection out of the one rendering rather than a second
// rendering: the sections it keeps are the first two of the block, and the
// bytes are the same bytes, not merely the same shape.
TEST_CASE("--summary is the block's first two sections, byte for byte") {
  const auto sets = demo_sets();
  driver::Config cfg = report_config();
  cfg.auto_run = true;
  Deployment dep(cfg);

  auto ok = dep.d.run(sets, nullptr);
  CHECK_MESSAGE(ok.has_value(), "running set 1 of demo.csv");
  const std::string block = block_of(dep.out);
  REQUIRE(dep.d.last_report() != nullptr);

  dep.out.clear();
  dep.d.emit(*dep.d.last_report(), driver::Sections::brief());
  const std::string brief = dep.out;

  CHECK_MESSAGE(block.starts_with(brief), "the --summary sections are not the opening bytes of the --auto block");
  CHECK(brief.size() < block.size());
  CHECK(block.substr(brief.size()).starts_with("\n-- PrintStatus (all sequence numbers) --\n"));
}

}  // TEST_SUITE
