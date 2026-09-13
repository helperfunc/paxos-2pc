// Runs the CSV test files: configures the replicas for each set, drives the
// ten clients, checks the invariants, and implements the PrintLog / PrintDB /
// PrintStatus / PrintView inspection commands.
#pragma once

#include <chrono>
#include <expected>
#include <functional>
#include <iosfwd>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "bench/bench.hpp"
#include "client/client.hpp"
#include "driver/cluster.hpp"
#include "node/node.hpp"
#include "testcase/testcase.hpp"

namespace driver {

using Millis = std::chrono::milliseconds;

// Config holds the tunables of one driver run.
struct Config {
  bool auto_run = false;
  // summary_only shortens each set's --auto report to what the set did and the
  // datastore it left behind: the summary block and PrintDB, without the
  // per-replica detail. It is read only in auto mode, because the prompt prints
  // the sections one command at a time anyway and its 'printall' is defined as
  // the whole --auto block.
  bool summary_only = false;
  bool verbose = false;
  std::vector<int> sets;
  Millis stagger{10};
  Millis client_timeout{3000};
  Millis replica_timeout{1200};
  Millis delay{150};
  // The client retry rule. min_attempts is the floor below which no request is
  // abandoned; client_stall_window is how long the hub must go without a reply
  // for *any* client before it may abandon one; max_attempts is the hard cap. A
  // zero client_stall_window means four client timer periods and a zero
  // max_attempts means the hub's default of 20.
  int min_attempts = 4;
  Millis client_stall_window{0};
  int max_attempts = client::kDefaultMaxAttempts;
  Millis set_deadline{90000};
  // The bonus features, off unless their own flag is given.
  //
  // checkpoint_period is how many executed requests separate two checkpoints at
  // every replica; zero disables checkpointing altogether. A bonus feature may
  // not change the output of a plain run, so it waits for --checkpoint-period
  // and for nothing else.
  // fast_path_wait is how long the collector waits for all 3f+1 prepares
  // before falling back to the commit phase; zero turns the optimistic fast
  // path off and runs the original two-phase protocol, which is the default.
  int checkpoint_period = node::kDefaultCheckpointPeriod;
  Millis fast_path_wait{0};
  // threshold_signatures makes the vote messages carry Shoup threshold
  // signature shares and the certificates one combined signature instead of a
  // quorum of ed25519 votes.
  bool threshold_signatures = false;
  // The SmallBank account population a flush seeds. run_bench sets these for
  // the duration of a benchmark; a CSV set leaves them at zero.
  int bench_accounts = 0;
  int bench_checking = 0;
  int bench_savings = 0;
  // first_epoch, when positive, makes this driver number its own flushes from
  // it rather than drawing from the process-wide counter. The flush epoch is
  // inside every signed body and therefore inside every request digest, so a
  // run that has to reproduce the digests of a standalone run — the baseline
  // test — needs the epochs a standalone run would have assigned. Everything
  // else leaves it at zero, which keeps epochs unique across every driver in
  // the process.
  int first_epoch = 0;
  // The stall hook: each replica in stall_nodes alternates between holding
  // everything it sends for stall_for and sending freely for stall_run_for,
  // starting once it has sent stall_after messages in the set and lasting
  // stall_cycles stalls (zero means the rest of the set). It reproduces
  // replicas that an oversubscribed machine keeps taking off the CPU. Nothing
  // on the command line sets these; the view-change regression tests do. See
  // README §9.1.1.
  std::vector<std::string> stall_nodes;
  Millis stall_for{0};
  Millis stall_run_for{0};
  int stall_after = 0;
  int stall_cycles = 0;
};

Config default_config();

// SetResult records what happened during one test set.
struct SetResult {
  testcase::Set set;
  std::vector<client::Outcome> outcomes;
  std::chrono::nanoseconds elapsed{0};
  int executed = 0;
  int no_reply = 0;
  int skipped = 0;  // subset of no_reply: rows that were never transmitted
  int installed = 0;  // views installed by at least a quorum of replicas
  int rounds = 0;     // view-change rounds any honest live replica went through
  int final_view = 0;
  std::map<std::string, std::vector<int>> balances;
  bool consistent = true;
  bool conserved = true;
  // One line per replica that did not answer the inspection calls at the end
  // of the set. A replica that dies is a result to report, not a reason to
  // abandon the remaining sets.
  std::vector<std::string> unreachable;
};

// Section names one part of a set's report, in the order the report has them.
enum class Section {
  kSummary,      // the === Set N === block and the per-transaction results
  kDb,           // PrintDB
  kStatus,       // PrintStatus for every sequence number
  kView,         // PrintView
  kCheckpoints,  // PrintCheckpoints, and only when checkpointing is on
  kLogs,         // PrintLog for every replica
};

// Part is one section of a report: which section it is, and the bytes it
// produced when it was rendered.
struct Part {
  Section id;
  std::string text;
};

// Report is one completed set's whole report, rendered once, when the set
// finished, into an ordered list of sections. Everything printed afterwards --
// the --auto block, the shorter --auto --summary block, the summary the prompt
// shows when a set ends, and the prompt's 'printall' -- is a selection out of
// this list, so no two of them can disagree and none of them re-measures a
// deployment that has moved on since.
using Report = std::vector<Part>;

// Sections says which parts of a rendered Report get printed. It is a filter on
// the one report, not a second report: --summary leaves sections out rather
// than formatting anything differently, so a line that appears in both reports
// is the same line -- the same bytes, from the one rendering.
struct Sections {
  bool summary = true;
  bool db = true;
  bool status = true;
  bool view = true;
  bool checkpoints = true;
  bool logs = true;

  bool has(Section s) const {
    switch (s) {
      case Section::kSummary:
        return summary;
      case Section::kDb:
        return db;
      case Section::kStatus:
        return status;
      case Section::kView:
        return view;
      case Section::kCheckpoints:
        return checkpoints;
      case Section::kLogs:
        return logs;
    }
    return false;
  }

  // all is the --auto block, which is also what the prompt's 'printall' prints.
  static Sections all() { return Sections{}; }
  // brief is what --auto --summary leaves: what the set did, and the datastore
  // every replica ended it with.
  static Sections brief() { return Sections{true, true, false, false, false, false}; }
  // at_prompt is what the interactive run prints when a set finishes: the
  // summary alone, because the prompt's own commands print the rest on demand.
  static Sections at_prompt() { return Sections{true, false, false, false, false, false}; }
};

// Sink is where the driver writes its report.
using Sink = std::function<void(std::string_view)>;

Sink stdout_sink();
Sink string_sink(std::string* out);

class Driver {
 public:
  Driver(Config cfg, Cluster* cluster, client::Hub* hub, Sink out);

  // flush resets every replica and every client and installs the set's live and
  // Byzantine configuration.
  std::expected<void, std::string> flush(const testcase::Set& s);

  // run_set executes the transactions of one set and returns the result.
  std::expected<SetResult, std::string> run_set(const testcase::Set& s);

  // run processes the selected sets, prompting between them unless auto_run.
  // in supplies the interactive commands; it may be null in auto mode.
  std::expected<void, std::string> run(const std::vector<testcase::Set>& sets, std::istream* in);

  // render builds one completed set's whole report -- the summary, then the
  // print functions, in the order --auto has always printed them -- into a
  // buffer, asking the replicas once. Every mode calls it, at the moment the
  // set finishes, which is the moment --auto has always rendered at.
  Report render(const SetResult& res);
  // emit prints a selection of an already rendered report. Nothing is
  // formatted here and nothing is asked of the replicas: a section is the bytes
  // render produced for it.
  void emit(const Report& rep, Sections sections = Sections::all());
  // print_all is the prompt's 'printall': the report of the last completed set,
  // exactly as --auto printed it, replayed from the buffer -- or a line saying
  // that no set has completed.
  void print_all();
  // last_report is the buffer 'printall' replays, empty until a set has run.
  const Report* last_report() const { return last_ ? &*last_ : nullptr; }

  void summary(const SetResult& res);
  void print_db();
  void print_status(int seq);
  void print_all_status();
  void print_log(const std::string& id);
  void print_all_logs();
  void print_view();
  // print_checkpoints reports every replica's checkpointing state: the period
  // it is running, how far it has executed, the checkpoints it holds and how
  // many replicas agreed on each, which of them are stable, and any state it
  // fetched from a peer.
  void print_checkpoints();
  std::vector<int> all_seqs();

  // run_bench funds the accounts, runs the SmallBank workload through the
  // ordinary client hub and returns the measurement (driver/bench.cpp).
  std::expected<bench::Result, std::string> run_bench(bench::Config cfg);
  // bench_totals sums the checking and savings balances of every benchmark
  // account at one replica.
  std::expected<std::pair<int, int>, std::string> bench_totals(const std::string& id);
  void print_bench(const bench::Result& res);

  // segments splits the transaction list into maximal runs of the same kind so
  // that a read-only row is issued only after the transfers listed before it.
  static std::vector<std::vector<std::size_t>> segments(const std::vector<testcase::Txn>& txns);

 private:
  template <class... A>
  void printf_(std::format_string<A...> fmt, A&&... a) {
    out_(std::format(fmt, std::forward<A>(a)...));
  }
  // capture runs one print function with the sink diverted into a string, so
  // that a section can be rendered now and printed later, unchanged.
  std::string capture(const std::function<void()>& fn);
  int next_flush_epoch();
  // await_quiescence waits until no replica has executed anything for a short
  // while, so that the datastores compared afterwards are the ones the set
  // finished with.
  void await_quiescence();
  std::pair<int, int> view_stats();
  std::pair<bool, bool> invariants(const testcase::Set& s, const SetResult& res);
  bool prompt(std::istream& in, const testcase::Set& s);

  Config cfg_;
  Cluster* cluster_;
  client::Hub* hub_;
  Sink out_;
  // The flushes this driver has performed, used only when cfg_.first_epoch is
  // set.
  int flushes_ = 0;
  // The report of the set that finished last, rendered when it finished. It is
  // what 'printall' replays and it is empty until a set has run.
  std::optional<Report> last_;
};

}  // namespace driver
