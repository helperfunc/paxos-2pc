// Runner orchestrates a run: it applies each set's live-node list, feeds the
// transactions to the client hub (failing the leader where the file says LF),
// waits for the replicas to settle, and implements PrintDB / PrintLog /
// PrintStatus / PrintView plus the interactive prompt.
//
// A set's report is rendered once, when the set completes, into an ordered list
// of sections (Section below). What a mode prints is a selection from that list
// (Sections), and printall reprints the whole of it: the report a set produced
// therefore cannot be contradicted by what the system does afterwards.
#pragma once

#include <functional>
#include <initializer_list>
#include <iosfwd>
#include <map>
#include <memory>
#include <optional>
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

// SectionID names the parts of a set's report, in the order they are rendered.
// PrintCheckpoints is rendered only when checkpointing was asked for, since the
// report is what --auto prints (README §8.6); every other section is always
// there.
enum class SectionID {
    Transactions,
    Db,
    Checkpoints,
    View,
    Status,
    Logs,
    Late,
};

// Section is one rendered part of a report: its id, so that a selection can
// pick it out, and the characters it printed.
struct Section {
    SectionID id;
    std::string text;
};

// Sections is a selection of a rendered report. A mode prints the sections it
// selects, in the order the report has them; nothing is rendered a second time,
// so a selection can leave a section out but can never change one.
class Sections {
public:
    constexpr Sections() = default;
    constexpr Sections(std::initializer_list<SectionID> ids) {
        for (const SectionID id : ids) mask_ |= bit(id);
    }

    [[nodiscard]] constexpr bool has(SectionID id) const { return (mask_ & bit(id)) != 0; }

    // full is the whole report: what --auto prints for a set, and what printall
    // reprints.
    [[nodiscard]] static constexpr Sections full() {
        return {SectionID::Transactions, SectionID::Db,     SectionID::Checkpoints,
                SectionID::View,         SectionID::Status, SectionID::Logs,
                SectionID::Late};
    }

    // summary is what --auto --summary keeps of it: what the set did - the
    // transaction results and the datastore - without the protocol dumps.
    [[nodiscard]] static constexpr Sections summary() {
        return {SectionID::Transactions, SectionID::Db, SectionID::Late};
    }

    // results is what the prompt prints when a set has just run: the answer to
    // "next". The rest of the report is rendered and kept all the same, and
    // printall is how it is asked for.
    [[nodiscard]] static constexpr Sections results() {
        return {SectionID::Transactions, SectionID::Late};
    }

private:
    static constexpr unsigned bit(SectionID id) { return 1U << static_cast<unsigned>(id); }

    unsigned mask_ = 0;
};

class Runner {
public:
    explicit Runner(Options opts);
    Runner(const Runner&) = delete;
    Runner& operator=(const Runner&) = delete;
    ~Runner();

    // run executes the selected sets: back to back in --auto mode, otherwise
    // through the interactive prompt. Failed control operations throw in auto
    // mode; the prompt reports the error and retains the current set for retry.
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

    // print_all reprints, verbatim, the report rendered when the last set
    // completed: the very characters --auto printed for that set. This is the
    // printall command. It is a replay and never a fresh query, so nothing that
    // happened since - a bench at the prompt, a late reply - can show up in it.
    void print_all();

    // final_report closes the run: any late outcome that arrived after the last
    // set was reported, and then every request whose fate is still unknown.
    void final_report();

    [[nodiscard]] const std::vector<client::Outcome>& outcomes() const { return outcomes_; }
    [[nodiscard]] const std::vector<testcase::Set>& sets() const { return opts_.sets; }
    [[nodiscard]] client::Hub& clients() { return *hub_; }

    // report is the rendered report of the last completed set - every section,
    // whatever the mode printed of it - and is empty until a set has completed.
    [[nodiscard]] const std::vector<Section>& report() const { return report_; }

private:
    [[nodiscard]] std::vector<testcase::Set> selected() const;
    void repl(std::istream& in, const std::vector<testcase::Set>& sets);
    void fail_leader();
    void set_live_checked(const std::string& id, bool live, const std::string& context);
    [[nodiscard]] std::string find_leader();
    void wait_converge(Millis limit);
    // snapshot_live returns a fingerprint of the connected replicas plus whether
    // they currently agree.
    std::pair<std::string, bool> snapshot_live();
    // report_sections is what a set's report shows when the set has just run.
    [[nodiscard]] Sections report_sections() const;
    // render_report renders the whole report of the set that has just finished
    // into report_; print_report prints the parts of it secs selects.
    void render_report(double elapsed_seconds);
    void print_report(Sections secs);
    void render_results(double elapsed_seconds);
    void render_late(const std::vector<client::LateOutcome>& late);
    void print_view_record(const msg::ViewRecord& v);
    int run_bench_ops(const std::vector<std::string>& ids, const std::vector<msg::Txn>& ops,
                      const std::function<void(const client::Outcome&)>& each);

    void emit(const std::string& text);
    // capture runs one print function with its output diverted into a string,
    // which is how a section is rendered rather than printed.
    std::string capture(const std::function<void()>& print_it);

    Options opts_;
    Cluster* cluster_;
    std::ostream* out_;
    std::unique_ptr<client::Hub> hub_;
    std::vector<client::Outcome> outcomes_;
    int last_set_ = 0;
    // A failed LF leaves the set at that row. Retrying must neither resubmit
    // earlier transactions nor fail a different leader after a lost reply.
    std::optional<int> active_set_;
    std::size_t next_step_ = 0;
    std::chrono::microseconds set_elapsed_{};
    std::string lf_target_;
    // report_ is the last completed set's report, rendered once when that set
    // completed - in every mode, whatever the mode went on to print of it. It
    // is what printall reprints, so a replay cannot contradict the block the
    // set printed, however far the deployment has moved on since.
    std::vector<Section> report_;
    // sink_ is the section currently being rendered, if one is: emit appends to
    // it instead of writing to the output stream.
    std::string* sink_ = nullptr;
};

}  // namespace pb::driver
