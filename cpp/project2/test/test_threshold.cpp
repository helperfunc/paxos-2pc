// The end-to-end side of threshold signatures. The tsig suite pins the scheme
// itself; these run whole test sets with the votes carrying signature shares
// and the certificates carrying one combined signature, and check that the
// protocol comes out the same.
//
// The rest of the suite runs on ed25519 votes, because three modular
// exponentiations per vote would multiply its cost by an order of magnitude
// everywhere for no extra coverage. These are the cases that pay it.
#include "doctest.h"

#include <cstdlib>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "driver/driver.hpp"
#include "msg/msg.hpp"
#include "testcase/testcase.hpp"
#include "tsig/tsig.hpp"

TEST_SUITE("threshold") {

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

// threshold_config is the ordinary test tuning with the scheme switched on and
// the timers widened. A share plus its correctness proof is three
// exponentiations over a 2048-bit modulus, so a squeezed timer would depose
// leaders that are merely doing the arithmetic.
driver::Config threshold_config() {
  driver::Config c = driver::default_config();
  c.replica_timeout = scaled(700) * 4;
  c.client_timeout = scaled(1200) * 4;
  c.delay = scaled(80);
  c.min_attempts = 3;
  c.stagger = scaled(15);
  c.set_deadline = scaled(120000);
  c.threshold_signatures = true;
  return c;
}

std::string tests_dir() { return std::string(PBFT_PROJECT_DIR) + "/tests/"; }

testcase::Set load_set(const std::string& path, int number) {
  auto sets = testcase::load(path);
  REQUIRE(sets.has_value());
  for (const auto& s : *sets)
    if (s.number == number) return s;
  FAIL("no such set in ", path);
  return testcase::Set{};
}

// Run holds one finished set together with the replicas' final logs, which is
// where the threshold counters live.
struct Run {
  driver::SetResult res;
  std::map<std::string, msg::ControlResp> logs;
};

Run run_set(const testcase::Set& set, const driver::Config& cfg) {
  driver::MemCluster cluster(false);
  client::Hub hub(cluster.client_transport(), cfg.client_timeout, cfg.min_attempts);
  hub.start();
  std::string out;
  driver::Driver d(cfg, &cluster, &hub, driver::string_sink(&out));
  auto res = d.run_set(set);
  REQUIRE(res.has_value());
  Run r;
  r.res = *res;
  for (const auto& id : msg::node_ids()) {
    msg::ControlReq q;
    q.op = msg::kOpPrintLog;
    auto got = cluster.control(id, q);
    if (got) r.logs[id] = *got;
  }
  hub.stop();
  cluster.close();
  return r;
}

std::string joined(const std::vector<std::string>& lines) {
  std::string s;
  for (const auto& l : lines) s += l + "\n";
  return s;
}

}  // namespace

// The basic claim: with the vote messages carrying shares and the certificates
// carrying one combined signature, a set produces exactly the balances it
// produces without them.
TEST_CASE("a set runs on threshold signatures") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  const Run r = run_set(set, threshold_config());

  const std::vector<int> want{9, 9, 9, 9, 14, 10, 10, 10, 10, 10};
  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK(r.res.balances.at(id) == want);
  }
  CHECK(r.res.no_reply == 0);
  CHECK(r.res.conserved);
  CHECK(r.res.consistent);
  CHECK_MESSAGE(r.res.installed == 0, "view changes in a set of seven honest replicas");

  // Every certificate the collector issued carried a combined signature, and
  // none of the shares had to be dropped.
  const auto& n1 = r.logs.at("n1");
  CHECK_MESSAGE(n1.stats.thresh_certs > 0, "the collector issued no threshold-signed certificate");
  CHECK_MESSAGE(n1.stats.bad_shares == 0, n1.stats.bad_shares,
                " share(s) were dropped in a set with no faulty replica");
  CHECK_MESSAGE(joined(n1.lines).find("authentication=\"threshold signature\"") != std::string::npos,
                "PrintLog does not report which authentication scheme the certificates used");
}

// The choice made for the fast path: it combines under a separate n-of-n key
// rather than reusing the 2f+1 one, so that a full certificate cannot be
// manufactured from a plain quorum.
TEST_CASE("the fast path uses the n-of-n key") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  auto cfg = threshold_config();
  cfg.fast_path_wait = scaled(100) * 4;
  const Run r = run_set(set, cfg);

  for (const auto& id : msg::node_ids()) {
    CAPTURE(id);
    CHECK_MESSAGE(r.logs.at(id).stats.fast_path_commits > 0, id,
                  " committed nothing on the fast path, so the n-of-n key was never used");
    CHECK_MESSAGE(r.logs.at(id).stats.slow_path_commits == 0, id, " fell back in a set of seven honest replicas");
  }
}

// The separation the fast path rests on, stated where it actually lives. Both
// keys are dealt over the same modulus, so verification alone cannot tell a
// 2f+1 signature from an n-of-n one; what makes a quorum signature useless as a
// full certificate is that the two keys sign *different statements*. A
// collector holding only a quorum of shares can produce a signature over the
// prepare statement and nothing else, and that is not what a
// FULL-PREPARE-CERTIFICATE is checked against.
//
// The other half of the separation -- that a fast-path commit's n-of-n
// signature is still accepted as evidence a quorum prepared, because it says
// more -- is in test/test_fastpath.cpp, where the view-change machinery is.
TEST_CASE("a quorum signature is not a full certificate") {
  auto q = tsig::quorum_key();
  auto f = tsig::full_key();
  REQUIRE(q.has_value());
  REQUIRE(f.has_value());

  const auto prepared = msg::prepared_statement(1, 1, 3, "digest");
  const auto all_prepared = msg::all_prepared_statement(1, 1, 3, "digest");
  CHECK_MESSAGE(prepared != all_prepared, "the two keys sign the same statement, so a quorum signature would pass "
                                          "as a full certificate");

  std::vector<tsig::Share> quorum_shares;
  for (int i = 1; i <= msg::kQuorum; ++i) {
    auto sh = tsig::sign(**q, i, prepared);
    REQUIRE(sh.has_value());
    quorum_shares.push_back(std::move(*sh));
  }
  const auto quorum_sig = (*q)->combine(prepared, quorum_shares);
  REQUIRE(quorum_sig.has_value());
  CHECK((*q)->verify(prepared, *quorum_sig));
  CHECK_MESSAGE(!(*f)->verify(all_prepared, *quorum_sig),
                "a 2f+1 signature passed as the n-of-n signature a full certificate is checked against");
}

namespace {

// sign_attacker_config makes the collector's dropped share a certainty rather
// than a likelihood.
//
// The collector is optimistic: it combines every share it holds and falls back
// to checking the proofs one by one only when the combined signature does not
// verify (src/node/threshold.cpp). So it can only report dropping the
// attacker's share if it *held* it -- and it starts combining as soon as 2f+1
// prepares have arrived. Whether n5's was among them was a race with the other
// five, and a race this test lost 9 times in 150 runs with two other suites
// running beside it: the certificate came out of five good shares, the set was
// correct in every other respect, and the drop counter this case is about
// stayed at zero.
//
// The stall hook (README 9.1.1) removes the race instead of widening its
// window. With n6 and n7 holding everything they send, the leader cannot reach
// a quorum of prepares without n2, n3, n4 *and* n5, so the attacker's share is
// in the first combination it attempts and in every one after it. Four good
// shares are one short of the threshold, so that first attempt yields no
// certificate and the leader waits -- and the sixth share, the one that lets it
// finish and report the drop, is what n6 and n7 deliver when their stall ends.
// The stall is long enough that no plausible scheduling delay reorders it and
// far short of the 2800ms view-change timer these settings run.
driver::Config sign_attacker_config() {
  driver::Config c = threshold_config();
  c.stall_nodes = {"n6", "n7"};
  c.stall_for = scaled(800);
  c.stall_cycles = 1;
  return c;
}

}  // namespace

// What the Chaum-Pedersen proof is carried for: one replica corrupts all of its
// own shares and the other six still make certificates.
TEST_CASE("a sign attacker loses only its own share") {
  testcase::Set set;
  set.number = 100;
  set.live = msg::node_ids();
  set.byzantine = {"n5"};
  set.attacks.sign = true;
  set.attack_raw = "[sign]";
  set.txns.push_back(testcase::Txn{msg::ReqType::kTransfer, "A", "B", 1});
  set.txns.push_back(testcase::Txn{msg::ReqType::kTransfer, "C", "D", 2});

  const Run r = run_set(set, sign_attacker_config());

  // Six honest replicas is still a quorum, so both transfers must go through.
  CHECK_MESSAGE(r.res.no_reply == 0, r.res.no_reply,
                " of 2 transfers went unanswered although six honest replicas remain");
  const std::vector<int> want{9, 11, 8, 12, 10, 10, 10, 10, 10, 10};
  for (const auto& id : {"n1", "n2", "n3", "n4", "n6", "n7"}) {
    CAPTURE(id);
    CHECK(r.res.balances.at(id) == want);
  }

  // The premise the drop below is certain under: n6 and n7 really did hold
  // their prepares back, so the leader's quorum had to contain n5's.
  for (const auto& id : {"n6", "n7"}) {
    CAPTURE(id);
    CHECK_MESSAGE(joined(r.logs.at(id).lines).find("stall hook: holding everything this replica sends") !=
                      std::string::npos,
                  id, " never stalled, so which shares the collector held was a race after all");
  }

  // And the collector says it dropped the attacker's shares rather than failing
  // to build a certificate.
  const auto& n1 = r.logs.at("n1");
  CHECK_MESSAGE(n1.stats.bad_shares > 0, "the collector dropped no shares although one replica corrupts all of its "
                                         "own");
  CHECK_MESSAGE(n1.stats.thresh_certs > 0, "the collector issued no certificate at all");
}

// The size claim the specification makes: the collector's message stops
// carrying a quorum of signatures and carries one instead.
TEST_CASE("certificates shrink with threshold signatures") {
  const auto set = load_set(tests_dir() + "testcases.csv", 1);
  auto mean = [&set](bool threshold, bool fast_path) {
    auto cfg = threshold_config();
    cfg.threshold_signatures = threshold;
    if (fast_path) cfg.fast_path_wait = scaled(100) * 4;
    const Run r = run_set(set, cfg);
    const auto& n1 = r.logs.at("n1");
    REQUIRE(n1.stats.cert_count > 0);
    return n1.stats.cert_bytes_sum / n1.stats.cert_count;
  };
  const int with_thresh = mean(true, false);
  const int with_votes = mean(false, false);
  MESSAGE("mean encoded 2f+1 certificate: ", with_thresh, " bytes with a threshold signature, ", with_votes,
          " with ", msg::kQuorum, " ed25519 votes");
  CHECK_MESSAGE(with_thresh < with_votes, "a threshold-signed certificate is ", with_thresh,
                " bytes and one carrying the votes is ", with_votes,
                "; replacing the quorum with one signature is supposed to make it smaller");

  // The fast path's full certificate is the same claim over a larger quorum, so
  // the saving is larger: the signature part is a constant 256 bytes however
  // many replicas voted, and what is left is the embedded request.
  const int full_thresh = mean(true, true);
  const int full_votes = mean(false, true);
  MESSAGE("mean encoded full certificate: ", full_thresh, " bytes with an n-of-n signature, ", full_votes, " with ",
          msg::kN, " ed25519 votes");
  CHECK_MESSAGE(full_thresh < full_votes, "a threshold-signed full certificate is ", full_thresh,
                " bytes and one carrying every vote is ", full_votes);
}

}  // TEST_SUITE
