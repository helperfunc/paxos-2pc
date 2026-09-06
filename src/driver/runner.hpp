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
    void report_set(const testcase::Set& s, double elapsed_seconds);
    void report_late();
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
};

}  // namespace pb::driver
