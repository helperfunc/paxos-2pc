// The per-set report: the block --auto prints after every set, and the prompt's
// 'printall', which prints that same block on demand.
//
// Both go through Driver::report, and this suite is what holds them together: a
// section added to one of them has to appear in the other, in the same place,
// or the comparison below fails.
#include "doctest.h"

#include <cstdlib>
#include <sstream>
#include <string>
#include <vector>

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

// demo_sets loads demo.csv. Set 1 -- five transfers and five balance reads on
// five live, honest replicas -- is the set these tests run: nothing fails in it,
// so it finishes in a second or two, and its report still carries every section.
std::vector<testcase::Set> demo_sets() {
  auto sets = testcase::load(std::string(PBFT_PROJECT_DIR) + "/tests/demo.csv");
  REQUIRE(sets.has_value());
  return *sets;
}

}  // namespace

// 'printall' is the --auto block itself, not a second rendering of it: what it
// prints is the summary the driver had already printed for the set, followed by
// exactly the print functions --auto runs, in the --auto order, with nothing
// between them.
TEST_CASE("printall prints the block --auto prints for the set") {
  const auto sets = demo_sets();
  driver::Config cfg = report_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));

  // The prompt reads its commands from a stream, which is what it does when
  // they are piped in on standard input.
  std::istringstream in("printall\nquit\n");
  auto ok = d.run(sets, &in);
  CHECK_MESSAGE(ok.has_value(), "running set 1 of demo.csv");
  const std::string session = out;

  // The prompt left the replicas quiesced, so asking them again renders the
  // same bytes the printall did.
  out.clear();
  d.print_db();
  d.print_all_status();
  d.print_view();
  d.print_all_logs();
  const std::string sections = out;
  hub.stop();
  cluster.close();

  // The summary block, as the driver printed it before it prompted: from the
  // header to the line the prompt banner follows.
  const auto start = session.find("\n=== Set 1 ===\n");
  REQUIRE(start != std::string::npos);
  const auto end = session.find("\nSet 1 finished.", start);
  REQUIRE(end != std::string::npos);
  const std::string summary = session.substr(start, end - start);

  CHECK_MESSAGE(session.find(summary + sections, end) != std::string::npos,
                "printall did not print the summary followed by the --auto sections");
  // The whole block, not just its beginning: every section header is in there.
  const std::string block = session.substr(end);
  for (const char* header : {"=== Set 1 ===", "-- PrintDB --", "-- PrintStatus (all sequence numbers) --",
                             "-- PrintView --", "-- PrintLog(n1) --", "-- PrintLog(n7) --"}) {
    CAPTURE(header);
    CHECK_MESSAGE(block.find(header) != std::string::npos, "printall printed no ", header);
  }
}

// Before a set has finished there is nothing to report, and printall says so
// rather than printing an empty block.
TEST_CASE("printall says so when no set has completed") {
  driver::Config cfg = report_config();
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  d.print_all();
  hub.stop();
  cluster.close();

  CHECK(out == "no set has completed yet\n");
}

}  // TEST_SUITE
