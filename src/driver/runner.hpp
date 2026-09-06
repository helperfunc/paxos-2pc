// Runner orchestrates a run: it applies each set's live-node list, feeds the
// transactions to the client hub (failing the leader where the file says LF),
// waits for the replicas to settle, and implements PrintDB / PrintLog /
// PrintStatus / PrintView plus the interactive prompt.
#pragma once

#include <iosfwd>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "driver/bench.hpp"
#include "driver/cluster.hpp"
#include "testcase/testcase.hpp"

namespace pb::driver {

struct Options {
    Cluster* cluster = nullptr;
    std::vector<std::string> clients;
    std::vector<testcase::Set> sets;
    std::set<int> only;  // if non-empty, only these set numbers are run
    bool automatic = false;
    // summary cuts an automatic run's report down to the transaction results
    // and PrintDB. It means nothing on its own: at the prompt a section is
    // printed because it was asked for.
    bool summary = false;
    bool verbose = false;
    std::ostream* out = nullptr;

    // checkpoint_period is what the replicas were started with. The driver only
    // needs to know whether it is positive: checkpointing is an optional
    // feature, so --auto dumps PrintCheckpoints only when it has been switched
    // on. The printcheckpoints command is available either way.
    int checkpoint_period = 0;

    Millis client_timeout{1000};
    int max_sends = 5;
    Millis settle_after_live{300};
    Millis converge_timeout{20000};
};

// Sections selects the parts of a set's report that follow the transaction
// results. The results themselves and the late outcomes are always printed, so
// Sections{} - nothing selected - is the report the interactive prompt makes,
// where printall is what asks for the rest.
struct Sections {
    bool db = false;
    bool checkpoints = false;
    bool view = false;
    bool status = false;
    bool logs = false;

    // full is everything --auto dumps after a set, which is also what printall
    // reprints.
    [[nodiscard]] static Sections full() {
        return {.db = true, .checkpoints = true, .view = true, .status = true, .logs = true};
    }

    // summary is what --auto --summary leaves of it: the datastore, which is
    // the one section that says what the set did.
    [[nodiscard]] static Sections summary() { return {.db = true}; }
};

class Runner {
public:
    explicit Runner(Options opts);
    Runner(const Runner&) = delete;
    Runner& operator=(const Runner&) = delete;
    ~Runner();

    // run executes the selected sets: back to back in --auto mode, otherwise
    // through the interactive prompt.
    void run(std::istream& in);
    void run_set(const testcase::Set& s);

    // bench runs the SmallBank benchmark against the cluster (spec bonus 2).
    BenchResult bench(BenchOptions o);
    void print_bench(const BenchResult& res);

    // print_db shows the ten clients A..J unless all is set, in which case it
    // shows every key, including the SmallBank accounts the benchmark writes.
    void print_db(bool all = false);
    void print_log(const std::string& id);
    void print_status(int seq);
    void print_status_all();
    void print_view();
    void print_checkpoints();
    void print_state();

    // print_all reprints the report of the most recently completed set: every
    // section --auto prints for a set, in the same order and format, because it
    // is the same report function that prints them. This is the printall
    // command.
    void print_all();

    // final_report closes the run: any late outcome that arrived after the last
    // set was reported, and then every request whose fate is still unknown.
    void final_report();

    [[nodiscard]] const std::vector<client::Outcome>& outcomes() const { return outcomes_; }
    [[nodiscard]] const std::vector<testcase::Set>& sets() const { return opts_.sets; }
    [[nodiscard]] client::Hub& clients() { return *hub_; }

private:
    [[nodiscard]] std::vector<testcase::Set> selected() const;
    void repl(std::istream& in, const std::vector<testcase::Set>& sets);
    void fail_leader();
    [[nodiscard]] std::string find_leader();
    void wait_converge(Millis limit);
    // snapshot_live returns a fingerprint of the connected replicas plus whether
    // they currently agree.
    std::pair<std::string, bool> snapshot_live();
    // report_sections is what a set's report shows when the set has just run.
    [[nodiscard]] Sections report_sections() const;
    void report_set(double elapsed_seconds, Sections secs, bool replay = false);
    void report_late(bool take);
    void print_view_record(const msg::ViewRecord& v);
    int run_bench_ops(const std::vector<std::string>& ids, const std::vector<msg::Txn>& ops,
                      const std::function<void(const client::Outcome&)>& each);

    void emit(const std::string& text);

    Options opts_;
    Cluster* cluster_;
    std::ostream* out_;
    std::unique_ptr<client::Hub> hub_;
    std::map<std::string, bool> live_;
    std::vector<client::Outcome> outcomes_;
    int last_set_ = 0;
    // What the last set's report was made of, kept so that printall can reprint
    // it. The late outcomes are kept rather than taken from the hub again: a
    // second take would report a different (usually empty) list.
    double last_elapsed_ = 0;
    std::vector<client::LateOutcome> last_late_;
    bool reported_ = false;
};

}  // namespace pb::driver
