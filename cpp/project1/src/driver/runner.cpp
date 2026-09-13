#include "driver/runner.hpp"

#include <algorithm>
#include <chrono>
#include <format>
#include <future>
#include <istream>
#include <numeric>
#include <ostream>
#include <stdexcept>
#include <thread>

namespace pb::driver {
namespace {

std::string join(const std::vector<std::string>& parts, const std::string& sep) {
    std::string out;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        if (i > 0) out += sep;
        out += parts[i];
    }
    return out;
}

constexpr const char* kHelpText =
    "commands:\n"
    "  next              run the next set of transactions\n"
    "  skip              skip the next set without running it\n"
    "  printdb [--all]   print the datastore of every node (PrintDB); --all also\n"
    "                    shows the SmallBank keys\n"
    "  printlog <node>   print a node's log, e.g. \"printlog n1\" (PrintLog)\n"
    "  printstatus <s>   print the status of sequence number s at every node\n"
    "  printstatus all   print the status of every sequence number\n"
    "  printview         print the new-view messages exchanged (PrintView)\n"
    "  printcheckpoints  print the checkpoints every node holds (PrintCheckpoints)\n"
    "  printall          reprint the report of the last completed set, exactly as\n"
    "                    --auto printed it\n"
    "  bench [k=v ...]   run the SmallBank benchmark; keys: ops, accounts, hot,\n"
    "                    skew, concurrency, initial, seed\n"
    "  state             print a compact per-node status table\n"
    "  help              show this help\n"
    "  quit              stop the run and shut the nodes down";

std::vector<std::string> fields_of(const std::string& line) {
    std::vector<std::string> out;
    std::string cur;
    for (char ch : line) {
        if (std::isspace(static_cast<unsigned char>(ch)) != 0) {
            if (!cur.empty()) {
                out.push_back(cur);
                cur.clear();
            }
        } else {
            cur.push_back(ch);
        }
    }
    if (!cur.empty()) out.push_back(cur);
    return out;
}

std::string lower(std::string s) {
    std::ranges::transform(s, s.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

// SinkGuard points the runner's output at a string for as long as it is alive,
// and puts the previous destination back afterwards, however the render ends.
class SinkGuard {
public:
    SinkGuard(std::string*& slot, std::string* sink) : slot_(slot), prev_(slot) { slot = sink; }
    ~SinkGuard() { slot_ = prev_; }
    SinkGuard(const SinkGuard&) = delete;
    SinkGuard& operator=(const SinkGuard&) = delete;

private:
    std::string*& slot_;
    std::string* prev_;
};

}  // namespace

Runner::Runner(Options opts)
    : opts_(std::move(opts)), cluster_(opts_.cluster), out_(opts_.out) {
    if (opts_.client_timeout.count() == 0) opts_.client_timeout = Millis(1000);
    if (opts_.max_sends == 0) opts_.max_sends = 5;
    if (opts_.settle_after_live.count() == 0) opts_.settle_after_live = Millis(300);
    if (opts_.converge_timeout.count() == 0) opts_.converge_timeout = Millis(20000);

    client::Config cc;
    cc.clients = opts_.clients;
    cc.nodes = cluster_->nodes();
    cc.timeout = opts_.client_timeout;
    cc.max_sends = opts_.max_sends;
    Cluster* cl = cluster_;
    cc.send = [cl](const std::string& node, const msg::Envelope& e) { cl->send(node, e); };
    hub_ = std::make_unique<client::Hub>(std::move(cc));
    hub_->start();
    cluster_->set_inbox(hub_->inbox());
}

Runner::~Runner() {
    if (hub_) hub_->close();
}

// emit writes one piece of output. Every print function goes through it, which
// is what lets the same function render a section of a report and answer a
// prompt command: while a section is being rendered the text goes into it
// instead of to the stream.
void Runner::emit(const std::string& text) {
    if (sink_ != nullptr) {
        *sink_ += text;
        return;
    }
    if (out_ != nullptr) (*out_) << text;
}

std::string Runner::capture(const std::function<void()>& print_it) {
    std::string text;
    const SinkGuard guard(sink_, &text);
    print_it();
    return text;
}

std::vector<testcase::Set> Runner::selected() const {
    if (opts_.only.empty()) return opts_.sets;
    std::vector<testcase::Set> out;
    for (const auto& s : opts_.sets) {
        if (opts_.only.contains(s.number)) out.push_back(s);
    }
    return out;
}

void Runner::run(std::istream& in) {
    const auto sets = selected();
    if (opts_.automatic) {
        for (const auto& s : sets) run_set(s);
        emit(std::format("\nAll {} sets complete.\n", sets.size()));
        final_report();
        return;
    }
    repl(in, sets);
    final_report();
}

// ---------------------------------------------------------------- set running

void Runner::run_set(const testcase::Set& s) {
    if (active_set_ && *active_set_ != s.number) {
        throw std::runtime_error(std::format("set {} is unfinished; resume it or explicitly skip it",
                                             *active_set_));
    }
    if (!active_set_) {
        const std::string context = std::format("set {} setup", s.number);
        for (const auto& id : cluster_->nodes()) {
            if (!cluster_->begin_set(id, s.number)) {
                throw std::runtime_error(std::format("{}: begin_set failed for {}; no transactions submitted",
                                                     context, id));
            }
        }
        const std::set<std::string> wanted(s.live_nodes.begin(), s.live_nodes.end());
        // Disconnect first, then reconnect, so a quorum is never briefly oversized.
        for (const auto& id : cluster_->nodes()) {
            if (!wanted.contains(id)) set_live_checked(id, false, context);
        }
        for (const auto& id : cluster_->nodes()) {
            if (wanted.contains(id)) set_live_checked(id, true, context);
        }
        hub_->begin_set(s.number);
        last_set_ = s.number;
        outcomes_.clear();
        active_set_ = s.number;
        next_step_ = 0;
        lf_target_.clear();
        emit(std::format("\n================ SET {} ================\n", s.number));
        emit(std::format("live nodes: {}\n", join(s.live_nodes, ", ")));
        std::this_thread::sleep_for(opts_.settle_after_live);
        set_elapsed_ = std::chrono::microseconds(0);
    } else {
        emit(std::format("resuming set {} at row {}\n", s.number, next_step_ + 1));
    }

    const auto start = Clock::now();
    std::vector<std::future<client::Outcome>> inflight;
    const auto drain = [&] {
        for (auto& f : inflight) outcomes_.push_back(f.get());
        inflight.clear();
    };
    try {
        for (; next_step_ < s.steps.size(); ++next_step_) {
            const auto& step = s.steps[next_step_];
            if (step.fail_leader) {
                drain();  // let everything issued so far finish first
                fail_leader();
                continue;
            }
            inflight.push_back(hub_->submit(step.txn));
        }
        drain();
    } catch (...) {
        set_elapsed_ += std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start);
        throw;
    }
    set_elapsed_ += std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start);

    wait_converge(opts_.converge_timeout);
    // The report is rendered once, here, in every mode, and only then is any of
    // it printed: what this mode shows of the set, and what printall reprints
    // later, are two selections from the same characters.
    render_report(static_cast<double>(set_elapsed_.count()) / 1e6);
    print_report(report_sections());
    active_set_.reset();
    next_step_ = 0;
}

void Runner::set_live_checked(const std::string& id, bool live, const std::string& context) {
    if (!cluster_->set_live(id, live)) {
        throw std::runtime_error(std::format("{}: set_live({}, {}) failed; node state is unconfirmed",
                                             context, id, live));
    }
}

void Runner::fail_leader() {
    const bool retry = !lf_target_.empty();
    if (lf_target_.empty()) lf_target_ = find_leader();
    const std::string leader = lf_target_;
    if (leader.empty()) {
        emit("LF: no leader is currently known; nothing to fail\n");
        return;
    }
    set_live_checked(leader, false, "LF");
    emit(retry ? std::format("LF: confirmed disconnection of target {}\n", leader)
               : std::format("LF: failed the current leader {}\n", leader));
    lf_target_.clear();
}

// find_leader asks every connected replica whether it is the leader, and falls
// back to the node the clients believe in.
std::string Runner::find_leader() {
    std::string best;
    msg::Ballot bb;
    std::set<std::string> connected;
    for (const auto& id : cluster_->nodes()) {
        auto st = cluster_->status(id);
        if (!st) throw std::runtime_error(std::format("LF: status unavailable for {}", id));
        if (!st->live) continue;
        connected.insert(id);
        if (!st->is_leader) continue;
        if (best.empty() || st->ballot.cmp(bb) > 0) {
            best = id;
            bb = st->ballot;
        }
    }
    if (!best.empty()) return best;
    const std::string cl = hub_->leader();
    if (!cl.empty() && connected.contains(cl)) return cl;
    return {};
}

// wait_converge waits until every connected replica reports the same execution
// point and the same datastore, and that has held still for a few polls.
void Runner::wait_converge(Millis limit) {
    const auto deadline = Clock::now() + limit;
    int stable = 0;
    std::string prev;
    bool first = true;
    while (Clock::now() < deadline) {
        auto [cur, ok] = snapshot_live();
        if (ok && !first && cur == prev) {
            ++stable;
            if (stable >= 3) return;
        } else {
            stable = 0;
        }
        prev = cur;
        first = false;
        std::this_thread::sleep_for(Millis(150));
    }
    emit(std::format("note: replicas did not fully converge within {} ms\n", limit.count()));
}

std::pair<std::string, bool> Runner::snapshot_live() {
    std::vector<std::string> parts;
    bool agree = true;
    std::string first;
    bool seen = false;
    for (const auto& id : cluster_->nodes()) {
        auto st = cluster_->status(id);
        if (!st) return {std::string{}, false};
        if (!st->live) continue;
        const std::string f = std::format("{}|{}", st->last_exec, msg::format_db(st->balances));
        if (!seen) {
            first = f;
            seen = true;
        } else if (f != first) {
            agree = false;
        }
        parts.push_back(id + ":" + f);
    }
    return {join(parts, ";"), agree};
}

// report_sections is what a set's report shows once the set has run: everything
// --auto dumps, the results and the datastore under --auto --summary, and the
// results alone at the interactive prompt, where they are the answer to "next"
// and printall is how the rest is asked for.
Sections Runner::report_sections() const {
    if (!opts_.automatic) return Sections::results();
    return opts_.summary ? Sections::summary() : Sections::full();
}

// render_report renders the whole report of the set that has just finished -
// every section --auto prints, in that order - into report_, replacing the
// previous set's. It runs once per set, in every mode, at the point --auto
// prints, and it is the only place any of these sections is produced: whatever
// a mode prints of a set, and whatever printall reprints afterwards, is a
// selection from these characters. Nothing that happens later - a bench at the
// prompt, a reply that arrives late - can change what the set reported.
void Runner::render_report(double elapsed_seconds) {
    report_.clear();
    const auto section = [this](SectionID id, const std::function<void()>& print_it) {
        report_.push_back(Section{id, capture(print_it)});
    };
    section(SectionID::Transactions, [&] { render_results(elapsed_seconds); });
    section(SectionID::Db, [this] { print_db(); });
    // PrintCheckpoints is part of the report only when checkpointing was asked
    // for (README §8.6): the report is exactly what --auto prints.
    if (opts_.checkpoint_period > 0) {
        section(SectionID::Checkpoints, [this] { print_checkpoints(); });
    }
    section(SectionID::View, [this] { print_view(); });
    section(SectionID::Status, [this] { print_status_all(); });
    section(SectionID::Logs, [this] {
        for (const auto& id : cluster_->nodes()) print_log(id);
    });
    // Last, and only if there are any: the late outcomes are an addition to
    // this report, so they are appended after every section the set has always
    // printed rather than displacing one of them. They are taken from the hub
    // once, here - a second take would return a different, usually empty list -
    // so a reply arriving while the report is being rendered belongs to the
    // next set's report, or to the final one.
    section(SectionID::Late, [this] { render_late(hub_->take_late()); });
}

// print_report prints the sections secs selects, in the order the report has
// them.
void Runner::print_report(Sections secs) {
    for (const auto& s : report_) {
        if (secs.has(s.id)) emit(s.text);
    }
}

// render_results is the head of a set's report: one line per transaction, the
// reply count with the latency and throughput, and a warning if the connected
// replicas did not end up with the same datastore.
void Runner::render_results(double elapsed_seconds) {
    emit("\n-- transactions --\n");
    double lat_us = 0;
    int done = 0;
    for (const auto& o : outcomes_) {
        emit(std::format("  {:<12} ts={:<3} {:<9} {:6.0f} ms (sends={})\n", o.txn.str(), o.ts,
                         o.result, static_cast<double>(o.latency.count()) / 1000.0, o.sends));
        if (o.result != client::kNoReply) {
            lat_us += static_cast<double>(o.latency.count());
            ++done;
        }
    }
    if (done > 0) {
        emit(std::format("  {}/{} replied, avg latency {:.0f} ms, throughput {:.1f} txn/s (wall {:.2f}s)\n",
                         done, outcomes_.size(), lat_us / 1000.0 / done,
                         static_cast<double>(done) / elapsed_seconds, elapsed_seconds));
    } else if (!outcomes_.empty()) {
        emit(std::format("  0/{} replied (wall {:.2f}s)\n", outcomes_.size(), elapsed_seconds));
    }
    if (!snapshot_live().second) {
        emit("  WARNING: connected replicas do not agree on the datastore\n");
    }
}

// render_late lists the replies that arrived for requests whose client had
// already given up - including requests issued in an earlier set, which is the
// normal case: an abandoned request completes once a quorum comes back (sets
// 5 -> 6 of testcases.csv), or is reported superseded once a newer request from
// the same client has committed ahead of it.
void Runner::render_late(const std::vector<client::LateOutcome>& late) {
    if (late.empty()) return;
    emit("\n-- late outcomes (replies for requests their client had given up on) --\n");
    for (const auto& l : late) {
        emit(std::format(
            "  {} {:<12} ts={:<3} {:<10} (issued in set {}, {:.0f} ms after giving up)\n",
            l.req.client, l.req.txn.str(), l.req.ts, l.result, l.req.set,
            static_cast<double>(l.after.count()) / 1000.0));
    }
}

// final_report closes the run: it reports any late outcome that arrived after
// the last set was reported, and then every request whose fate is still
// unknown. Together with the per-set late outcomes this accounts for every
// request the clients ever issued.
void Runner::final_report() {
    emit("\n================ FINAL REPORT ================\n");
    render_late(hub_->take_late());
    const auto left = hub_->unresolved();
    if (left.empty()) {
        emit("every request issued in this run ended in a reported state\n");
        return;
    }
    emit(std::format("requests whose outcome is still unknown ({}):\n", left.size()));
    for (const auto& a : left) emit(std::format("  {}\n", a.str()));
}

// ------------------------------------------------------------ print functions

// ---------------------------------------------------------------- benchmark

// bench reconnects every replica, funds the accounts through consensus, and then
// drives o.ops operations through the leader from o.concurrency closed-loop
// clients.
BenchResult Runner::bench(BenchOptions o) {
    if (active_set_) {
        throw std::runtime_error(std::format("set {} is unfinished; complete it or skip it before running a benchmark",
                                             *active_set_));
    }
    o.defaults();
    BenchResult res;
    res.opts = o;

    for (const auto& id : cluster_->nodes()) {
        set_live_checked(id, true, "benchmark setup");
    }
    std::this_thread::sleep_for(opts_.settle_after_live);

    std::vector<std::string> ids = opts_.clients;
    if (o.concurrency < static_cast<int>(ids.size())) {
        ids.resize(static_cast<std::size_t>(o.concurrency));
    }
    if (ids.empty()) return res;

    // Fund the accounts. This goes through the log like everything else, so that
    // the benchmark measures a system holding real state; it is not part of the
    // measurement.
    emit(std::format("\nbenchmark: funding {} accounts with {} in checking and in savings\n",
                     o.accounts, o.initial));
    std::vector<msg::Txn> warmup;
    warmup.reserve(static_cast<std::size_t>(2 * o.accounts));
    for (int i = 0; i < o.accounts; ++i) {
        warmup.push_back(msg::Txn{acct_name(i), {}, o.initial, msg::kOpDepositChecking});
        warmup.push_back(msg::Txn{acct_name(i), {}, o.initial, msg::kOpTransactSavings});
    }
    res.warmup_fail = run_bench_ops(ids, warmup, nullptr);

    BenchGen gen(o);
    std::vector<msg::Txn> ops;
    ops.reserve(static_cast<std::size_t>(o.ops));
    for (int i = 0; i < o.ops; ++i) {
        auto t = gen.next();
        ++res.by_type[t.op];
        ops.push_back(std::move(t));
    }
    res.hot_fraction = gen.hot_fraction();
    res.ops = static_cast<int>(ops.size());

    std::vector<std::chrono::microseconds> lat;
    lat.reserve(ops.size());
    // steady_clock, which MinGW backs with QueryPerformanceCounter: in process
    // the whole measured phase can finish inside one tick of the Windows system
    // timer, which a coarser clock reads as zero (SS10).
    const auto start = Clock::now();
    run_bench_ops(ids, ops, [&](const client::Outcome& out) {
        if (out.result == msg::kResultSuccess) {
            ++res.committed;
            lat.push_back(out.latency);
        } else if (out.result == client::kNoReply) {
            ++res.no_reply;
        } else {
            ++res.aborted;
            lat.push_back(out.latency);
        }
    });
    res.elapsed = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start);

    // The measurement stops at the last reply; let the backups catch up before
    // anyone prints the datastore, exactly as a test set does.
    wait_converge(opts_.converge_timeout);

    if (res.elapsed.count() > 0) {
        res.throughput = static_cast<double>(res.committed) /
                         (static_cast<double>(res.elapsed.count()) / 1e6);
    }
    std::ranges::sort(lat);
    if (!lat.empty()) {
        const auto sum = std::accumulate(lat.begin(), lat.end(), std::chrono::microseconds(0));
        res.mean = sum / static_cast<long long>(lat.size());
        res.median = lat[lat.size() / 2];
        // floor(99n/100) is always a valid index for n >= 1.
        res.p99 = lat[(lat.size() * 99) / 100];
    }
    return res;
}

// run_bench_ops submits ops from ids.size() closed-loop clients and returns how
// many did not commit. The operations are dealt round robin, and the hub only
// starts a client's next request once its previous one has been answered, so
// exactly ids.size() requests are in flight at a time, which is what keeps the
// leader busy.
int Runner::run_bench_ops(const std::vector<std::string>& ids, const std::vector<msg::Txn>& ops,
                          const std::function<void(const client::Outcome&)>& each) {
    std::vector<std::future<client::Outcome>> inflight;
    inflight.reserve(ops.size());
    for (std::size_t i = 0; i < ops.size(); ++i) {
        inflight.push_back(hub_->submit_as(ids[i % ids.size()], ops[i]));
    }
    int failed = 0;
    for (auto& f : inflight) {
        const client::Outcome out = f.get();
        if (out.result != msg::kResultSuccess) ++failed;
        if (each) each(out);
    }
    return failed;
}

void Runner::print_bench(const BenchResult& res) {
    const auto& o = res.opts;
    const auto ms = [](std::chrono::microseconds d) {
        return static_cast<double>(d.count()) / 1000.0;
    };
    emit("\n-- SmallBank benchmark --\n");
    emit(std::format("  {} accounts ({} hot), skew {:.2f}, {} operations, {} client threads\n",
                     o.accounts, o.hot, o.skew, res.ops, o.concurrency));
    if (res.warmup_fail > 0) {
        emit(std::format("  WARNING: {} of the {} funding operations did not commit\n",
                         res.warmup_fail, 2 * o.accounts));
    }
    emit("  mix:");
    for (const auto& [k, v] : res.by_type) emit(std::format(" {}={}", k, v));
    emit(std::format("\n  hot-set share of operations: {:.1f}% (asked for {:.1f}%)\n",
                     100 * res.hot_fraction, 100 * o.skew));
    emit(std::format("  wall {:.2f}s, throughput {:.1f} committed ops/s\n",
                     static_cast<double>(res.elapsed.count()) / 1e6, res.throughput));
    emit(std::format("  latency mean {:.2f} ms, median {:.2f} ms, p99 {:.2f} ms\n",
                     ms(res.mean), ms(res.median), ms(res.p99)));
    emit(std::format("  committed {}, aborted {}, no reply {}, abort rate {:.1f}%\n",
                     res.committed, res.aborted, res.no_reply, 100 * res.abort_rate()));
}

// ------------------------------------------------------------ print functions

void Runner::print_db(bool all) {
    const std::vector<std::string> keys = all ? std::vector<std::string>{} : opts_.clients;
    emit("\n-- PrintDB --\n");
    for (const auto& id : cluster_->nodes()) {
        auto st = cluster_->status(id);
        if (!st) {
            emit(std::format("  {}: error: control call failed\n", id));
            continue;
        }
        const char* mark = st->live ? " " : "*";
        emit(std::format("  {}{} {}\n", id, mark, msg::format_db_keys(st->balances, keys)));
    }
    emit("  (* = disconnected)\n");
}

void Runner::print_log(const std::string& id) {
    auto lines = cluster_->log_lines(id);
    if (!lines) {
        emit(std::format("\n-- PrintLog {} -- error: control call failed\n", id));
        return;
    }
    auto st = cluster_->status(id);
    if (st) {
        emit(std::format("\n-- PrintLog {} -- (live={} leader={} view={} lastExec={} pending={})\n", id,
                         st->live, st->is_leader, st->ballot.str(), st->last_exec, st->pending));
    } else {
        emit(std::format("\n-- PrintLog {} -- (status unavailable: control call failed)\n", id));
    }
    if (st && st->checkpoint > 0) {
        emit(std::format("  checkpointed through {} (every entry at or below it is discarded)\n",
                         st->checkpoint));
    }
    if (lines->empty()) {
        if (st && st->checkpoint > 0) {
            emit("  (nothing above the checkpoint)\n");
            return;
        }
        emit("  (empty)\n");
        return;
    }
    for (const auto& l : *lines) emit(std::format("  {}\n", l.str()));
}

void Runner::print_status(int seq) {
    emit(std::format("\n-- PrintStatus seq={} --\n", seq));
    std::vector<std::string> parts;
    bool unavailable = false;
    for (const auto& id : cluster_->nodes()) {
        auto s = cluster_->seq_status(id, seq);
        unavailable = unavailable || !s;
        parts.push_back(std::format("{}:{}", id, s.value_or("?")));
    }
    emit(std::format("  {}\n", join(parts, "  ")));
    if (unavailable) emit("  (? = unavailable: control call failed)\n");
}

void Runner::print_status_all() {
    int high = 0;
    std::vector<std::string> unavailable;
    for (const auto& id : cluster_->nodes()) {
        auto st = cluster_->status(id);
        if (!st) unavailable.push_back(id);
        if (st && st->max_seq > high) high = st->max_seq;
    }
    emit("\n-- PrintStatus (all sequence numbers) --\n");
    if (!unavailable.empty()) {
        emit(std::format("  status unavailable for {}: control call failed\n", join(unavailable, ", ")));
    }
    if (high == 0) {
        emit(unavailable.empty() ? "  (no instances yet)\n"
                                 : "  (no sequence numbers available from the responding nodes)\n");
        return;
    }
    emit(std::format("  seq  {}\n", join(cluster_->nodes(), "  ")));
    for (int s = 1; s <= high; ++s) {
        std::vector<std::string> parts;
        for (const auto& id : cluster_->nodes()) {
            auto v = cluster_->seq_status(id, s);
            parts.push_back(std::format("{:<2}", v.value_or("?")));
        }
        emit(std::format("  {:<4} {}\n", s, join(parts, "  ")));
    }
}

// print_view collects the new-view records from all replicas and merges them by
// ballot, so a new-view is shown even if the leader that sent it is now
// disconnected.
void Runner::print_view() {
    std::map<msg::Ballot, msg::ViewRecord> merged;
    for (const auto& id : cluster_->nodes()) {
        auto vs = cluster_->views(id);
        if (!vs) continue;
        for (const auto& v : *vs) {
            auto it = merged.find(v.ballot);
            if (it == merged.end() || v.entries.size() > it->second.entries.size()) {
                merged[v.ballot] = v;
            }
        }
    }
    std::vector<msg::ViewRecord> all;
    all.reserve(merged.size());
    for (const auto& [b, v] : merged) all.push_back(v);  // std::map is in ballot order

    emit("\n-- PrintView --\n");
    std::size_t cur = 0;
    for (const auto& v : all) {
        if (v.set == last_set_) ++cur;
    }
    emit(std::format("  new-view messages in set {}: {}\n", last_set_, cur));
    for (const auto& v : all) {
        if (v.set == last_set_) print_view_record(v);
    }
    if (all.size() > cur) {
        emit(std::format("  --- earlier sets ({} more new-view messages) ---\n", all.size() - cur));
        for (const auto& v : all) {
            if (v.set != last_set_) print_view_record(v);
        }
    }
    emit(std::format("  total new-view messages since startup: {}\n", all.size()));
}

// print_checkpoints lists the checkpoints every replica holds. Only the last
// one of each is protocol state - the spec has a node discard every earlier
// checkpoint once a new one is installed - but the whole history is kept so that
// a run can be followed.
void Runner::print_checkpoints() {
    emit("\n-- PrintCheckpoints --\n");
    for (const auto& id : cluster_->nodes()) {
        auto cps = cluster_->checkpoints(id);
        if (!cps) {
            emit(std::format("  {}: error: control call failed\n", id));
            continue;
        }
        if (cps->empty()) {
            emit(std::format("  {}: no checkpoint yet\n", id));
            continue;
        }
        emit(std::format("  {}: in force {}\n", id, cps->back().str()));
        for (std::size_t i = cps->size() - 1; i-- > 0;) {
            emit(std::format("      discarded {}\n", (*cps)[i].str()));
        }
    }
}

void Runner::print_view_record(const msg::ViewRecord& v) {
    const std::string above =
        v.chk_seq > 0 ? std::format(", above checkpoint {}", v.chk_seq) : std::string{};
    emit(std::format("  <NEW-VIEW, {}, AcceptLog> (set {}, {} entries{})\n", v.ballot.str(),
                     v.set, v.entries.size(), above));
    for (const auto& e : v.entries) emit(std::format("      {}\n", e.str()));
}

void Runner::print_state() {
    emit("\n-- node state --\n");
    for (const auto& id : cluster_->nodes()) {
        auto st = cluster_->status(id);
        if (!st) {
            emit(std::format("  {}: error: control call failed\n", id));
            continue;
        }
        const char* role = st->is_leader ? "LEADER" : "backup";
        emit(std::format(
            "  {} live={:<5} {:<6} view={:<8} promised={:<8} lastExec={:<3} maxSeq={:<3} pending={}\n",
            id, st->live, role, st->ballot.str(), st->promised.str(), st->last_exec, st->max_seq,
            st->pending));
    }
    const auto hints = hub_->hints();
    std::vector<std::string> parts;
    for (const auto& [c, h] : hints) parts.push_back(c + "=" + h);
    emit(std::format("  believed leader per client: {}\n", join(parts, " ")));
}

// print_all reprints the report of the most recently completed set: the
// characters rendered when that set finished, every section of them, in order.
// Nothing is queried again, so the replay is the very block --auto printed for
// the set - the same numbers, the same log entries, the same late outcomes -
// however far the deployment has moved on since. The individual print commands
// are what show the system as it is now.
void Runner::print_all() {
    if (report_.empty()) {
        emit("no set has completed yet\n");
        return;
    }
    for (const auto& s : report_) emit(s.text);
}

// -------------------------------------------------------------- interactive

void Runner::repl(std::istream& in, const std::vector<testcase::Set>& sets) {
    std::size_t idx = 0;
    emit(std::format("\n{}\n", kHelpText));
    for (;;) {
        if (idx < sets.size()) {
            const auto& s = sets[idx];
            emit(std::format("\nnext: set {} ({} rows, live {})\n", s.number, s.steps.size(),
                             join(s.live_nodes, ",")));
        } else {
            emit("\nno sets left\n");
        }
        emit("paxos> ");
        if (out_ != nullptr) out_->flush();
        std::string line;
        if (!std::getline(in, line)) return;
        const auto f = fields_of(line);
        if (f.empty()) continue;
        const std::string cmd = lower(f[0]);
        if (cmd == "next" || cmd == "n" || cmd == "run") {
            if (idx >= sets.size()) {
                emit("no sets left\n");
                continue;
            }
            try {
                run_set(sets[idx]);
                ++idx;
            } catch (const std::exception& e) {
                emit(std::format("error: {}; set {} is incomplete. Inspect the nodes, then use next to retry or skip.\n",
                                 e.what(), sets[idx].number));
            }
        } else if (cmd == "skip") {
            if (idx >= sets.size()) {
                emit("no sets left\n");
                continue;
            }
            emit(std::format("skipping set {}\n", sets[idx].number));
            active_set_.reset();
            next_step_ = 0;
            lf_target_.clear();
            ++idx;
        } else if (cmd == "printdb" || cmd == "db") {
            const bool all = f.size() > 1 && (lower(f[1]) == "--all" || lower(f[1]) == "all");
            print_db(all);
        } else if (cmd == "bench") {
            auto o = parse_bench_args(std::vector<std::string>(f.begin() + 1, f.end()));
            if (!o) {
                emit(std::format("bench: {}\n", o.error()));
                continue;
            }
            try {
                print_bench(bench(*o));
            } catch (const std::exception& e) {
                emit(std::format("error: {}\n", e.what()));
            }
        } else if (cmd == "printlog" || cmd == "log") {
            if (f.size() < 2) {
                emit("usage: printlog <node>\n");
                continue;
            }
            print_log(f[1]);
        } else if (cmd == "printstatus" || cmd == "status") {
            if (f.size() < 2) {
                emit("usage: printstatus <seq|all>\n");
                continue;
            }
            if (lower(f[1]) == "all") {
                print_status_all();
                continue;
            }
            try {
                print_status(std::stoi(f[1]));
            } catch (...) {
                emit("usage: printstatus <seq|all>\n");
            }
        } else if (cmd == "printview" || cmd == "view") {
            print_view();
        } else if (cmd == "printcheckpoints" || cmd == "checkpoints" || cmd == "cp") {
            print_checkpoints();
        } else if (cmd == "printall" || cmd == "all") {
            print_all();
        } else if (cmd == "state") {
            print_state();
        } else if (cmd == "help" || cmd == "?" || cmd == "h") {
            emit(std::format("{}\n", kHelpText));
        } else if (cmd == "quit" || cmd == "q" || cmd == "exit") {
            return;
        } else {
            emit(std::format("unknown command {:?}; try \"help\"\n", f[0]));
        }
    }
}

}  // namespace pb::driver
