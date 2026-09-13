#include "driver/driver.hpp"

#include <algorithm>
#include <format>
#include <set>
#include <sstream>
#include <thread>

#include "bench/bench.hpp"
#include "common/pool.hpp"

namespace driver {
namespace {

double ms(client::Duration d)
{
    return std::chrono::duration_cast<std::chrono::duration<double, std::milli>>(d).count();
}

double seconds(client::Duration d)
{
    return std::chrono::duration_cast<std::chrono::duration<double>>(d).count();
}

std::string or_dash(const std::string& s) { return s.empty() ? "-" : s; }

// tally_final summarises the eventual writes of a set by their final outcome.
std::string tally_final(const std::map<std::string, std::string>& final)
{
    if (final.empty()) {
        return "no outcome recorded";
    }
    std::map<std::string, int> counts;
    for (const auto& [id, st] : final) {
        (void)id;
        counts[st]++;
    }
    std::string out;
    for (const auto& [st, n] : counts) {
        if (!out.empty()) {
            out += ", ";
        }
        out += std::to_string(n) + " " + st;
    }
    return out;
}

// final_text names, next to an "accepted" reply, the outcome the leader ended
// up recording for it -- the answer a later read would give.
std::string final_text(const std::map<std::string, std::string>& final, const client::Result& res)
{
    if (!res.accepted()) {
        return "";
    }
    auto it = final.find(res.txn.id);
    return it == final.end() ? "" : " -> " + it->second;
}

// counted_as names what the throughput figure counts.  Only an eventual write
// is ever counted before it commits, so a run without one says "committed"
// exactly as it did before the levels existed.
const char* counted_as(const client::Stats& s) { return s.accepted > 0 ? "completed" : "committed"; }

// retry_text names the re-submissions a transfer needed to get past a lock.
std::string retry_text(int n)
{
    if (n == 0) {
        return "";
    }
    if (n == 1) {
        return ", 1 retry";
    }
    return std::format(", {} retries", n);
}

std::vector<std::string> sorted_live(const std::map<std::string, bool>& live)
{
    std::vector<std::string> out;
    for (const auto& [n, up] : live) {
        if (up) {
            out.push_back(n);
        }
    }
    std::sort(out.begin(), out.end(),
              [](const std::string& a, const std::string& b) { return msg::node_index(a) < msg::node_index(b); });
    return out;
}

std::string join(const std::vector<std::string>& parts, const std::string& sep)
{
    std::string out;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        if (i > 0) {
            out += sep;
        }
        out += parts[i];
    }
    return out;
}

std::string int_list(const std::vector<int>& v)
{
    std::string out = "[";
    for (std::size_t i = 0; i < v.size(); ++i) {
        if (i > 0) {
            out += " ";
        }
        out += std::to_string(v[i]);
    }
    return out + "]";
}

} // namespace

std::map<std::string, std::string> addrs(int nodes)
{
    std::map<std::string, std::string> m;
    for (int i = 1; i <= nodes; ++i) {
        m[msg::node_id(i)] = std::format("{}:{}", kHost, kBasePort + i - 1);
    }
    m[client::kEndpoint] = std::format("{}:{}", kHost, kClientPort);
    return m;
}

Driver::Driver(Options o) : cl_(o.cl), out_(o.out), verbose_(o.verbose), summary_(o.summary)
{
    win_ = o.window;
    if (o.serial || win_ <= 0) {
        win_ = 1;
    }
    lvl_ = msg::norm_level(o.consistency);
    cfg_ = cl_->config();
}

std::string Driver::level_of(const testcase::Cmd& c) const
{
    return c.level.empty() ? lvl_ : c.level;
}

void Driver::print(const std::string& s)
{
    if (cap_ != nullptr) {
        *cap_ += s; // a section is being rendered into the report buffer
        return;
    }
    if (out_ != nullptr) {
        (*out_) << s;
        out_->flush();
    }
}

// capture diverts print() into a string for the duration of one call.  It is
// what lets a section of the report be rendered by exactly the same function
// that prints it at the prompt -- print_db, print_view, print_performance and
// verify are written once and used both ways.
std::string Driver::capture(const std::function<void()>& f)
{
    std::string buf;
    std::string* prev = cap_;
    cap_ = &buf;
    try {
        f();
    } catch (...) {
        cap_ = prev; // never leave print() writing into a string that is gone
        throw;
    }
    cap_ = prev;
    return buf;
}

std::vector<std::string> Driver::nodes() const { return cl_->all_nodes(); }

std::expected<void, std::string> Driver::wait_ready(client::Duration timeout)
{
    const auto deadline = client::Clock::now() + timeout;
    for (;;) {
        auto reps = cl_->admin_all(nodes(), [](const std::string&) {
            msg::Message m;
            m.kind = msg::Kind::AdminStatus;
            return m;
        });
        for (const auto& [id, reply] : reps) {
            if (reply.status == "storage_error") {
                return std::unexpected("driver: storage error on " + id + ": " + reply.text);
            }
        }
        if (reps.size() == nodes().size()) {
            return {};
        }
        if (client::Clock::now() > deadline) {
            return std::unexpected(std::format("driver: only {}/{} nodes responded", reps.size(), nodes().size()));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

// flush resets the entire system state: every node recreates its database and
// drops its log, locks, WAL, views and leadership, and the client forgets its
// leaders, statistics and history.  Nodes outside live start the set
// disconnected.
std::expected<void, std::string> Driver::flush(const std::map<std::string, bool>& live)
{
    msg::Config cfg = cfg_;
    cfg.overrides.clear();
    cfg.live = live;
    cfg.epoch = ++epoch_; // voids every message still in flight from the last set
    cfg_.epoch = cfg.epoch;
    cl_->set_config(cfg);
    cl_->set_live(live);
    cl_->reset_stats();
    cl_->clear_history();
    auto reps = cl_->admin_all(nodes(), [&cfg](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminFlush;
        m.config = cfg;
        return m;
    });
    if (reps.size() != nodes().size()) {
        return std::unexpected(
            std::format("driver: flush acknowledged by {}/{} nodes", reps.size(), nodes().size()));
    }
    for (const auto& [id, reply] : reps) {
        if (!reply.ok) { return std::unexpected("driver: flush failed on " + id + ": " + reply.text); }
    }
    return {};
}

// header_text is the heading a set is announced by: the line the report is
// divided at, and the nodes the set starts with.  It goes out before the set
// runs, and the very same text opens the report of the set.
std::string Driver::header_text(const testcase::Set& s) const
{
    const int total = cfg_.clusters * cfg_.per_cluster;
    return std::format("\n=== set {} ===\nlive nodes: {}\n", s.number,
                       join(sorted_live(s.live_set(total)), ", "));
}

std::expected<SetResult, std::string> Driver::run_set(const testcase::Set& s)
{
    const int total = cfg_.clusters * cfg_.per_cluster;
    const auto live = s.live_set(total);
    if (auto ok = flush(live); !ok) {
        return std::unexpected(ok.error());
    }
    const std::string header = header_text(s);
    print(header);

    SetResult res;
    res.set = s;
    const auto start = client::Clock::now();
    for (const auto& seg : s.segments()) {
        auto out = run_segment(seg.txns);
        res.results.insert(res.results.end(), out.begin(), out.end());
        for (const auto& c : seg.after) {
            res.events.push_back(apply_control(c));
        }
    }
    res.wall = client::Clock::now() - start;
    res.stats = cl_->snapshot(res.wall);
    res.note = settle(std::chrono::seconds(4));
    // The outcomes the leaders recorded for the writes the client was only
    // told "accepted" for are collected once, here, as part of rendering the
    // report -- not again later, when they would be a different answer.
    res.final = final_outcomes(res.results);
    last_ = std::make_shared<SetResult>(res);
    // Render the whole report of the set exactly once, at the point --auto has
    // always printed it, and keep it.  What a mode prints is a selection from
    // this buffer -- everything for --auto, the summary sections for --auto
    // --summary, the transactions at the prompt -- and `printall` replays it
    // verbatim, so no two of them can differ by so much as a byte.
    auto rep = std::make_shared<const Report>(render_report(res, header));
    last_report_ = rep;
    Sections sec = sec_;
    sec.header = false; // the heading has already gone out, before the set ran
    print_report(*rep, sec);
    return res;
}

// settle waits for the replicas to finish resolving transactions the client
// has already given up on.  A client that exhausts its retry budget while a
// two-phase commit is still in flight would otherwise observe a shard in which
// the coordinator has debited the sender but has not yet run its abort round.
// It also verifies the "no lock is left held" property, and returns the line
// the report prints when a lock outlived the set.
std::string Driver::settle(client::Duration timeout)
{
    const auto deadline = client::Clock::now() + timeout;
    const auto cfg = cl_->config();
    for (;;) {
        auto reps = cl_->admin_all(nodes(), [](const std::string&) {
            msg::Message m;
            m.kind = msg::Kind::AdminStatus;
            return m;
        });
        std::size_t held = 0;
        std::map<int, int> executed;
        for (const auto& [n, r] : reps) {
            if (r.status == "storage_error") {
                return "  note: set could not settle due to storage error on " + n + ": " + r.text;
            }
            held += r.items.size();
            if (r.status != "failed") {
                const int cluster = msg::cluster_of_node(msg::node_index(n), cfg.per_cluster);
                executed[cluster] = std::max(executed[cluster], r.seq);
            }
        }
        std::vector<std::string> lagging;
        for (const auto& [n, r] : reps) {
            const int cluster = msg::cluster_of_node(msg::node_index(n), cfg.per_cluster);
            if (r.status != "failed" && r.seq < executed[cluster]) {
                lagging.push_back(std::format("{}({}/{})", n, r.seq, executed[cluster]));
            }
        }
        if (held == 0 && lagging.empty()) {
            return "";
        }
        if (client::Clock::now() > deadline) {
            std::vector<std::string> stuck;
            for (const auto& [n, r] : reps) {
                if (!r.items.empty()) {
                    stuck.push_back(n + int_list(r.items));
                }
            }
            std::sort(stuck.begin(), stuck.end());
            std::string note;
            if (!stuck.empty()) {
                note = std::format("  note: locks still held after the set: {}", join(stuck, " "));
            }
            if (!lagging.empty()) {
                if (!note.empty()) {
                    note += "\n";
                }
                note += std::format("  note: active replicas still behind after the set: {}", join(lagging, " "));
            }
            return note;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

// final_outcomes asks the replicas what became of the writes the client was
// only told "accepted" for.  It runs after settle, so every transaction of the
// set has reached a decision by the time the question is asked.  Any replica of
// the sender's cluster can answer -- the outcome is in the exactly-once reply
// cache every replica keeps -- so the first definite answer wins.
std::map<std::string, std::string> Driver::final_outcomes(const std::vector<client::Result>& res)
{
    std::vector<std::string> ids;
    for (const auto& r : res) {
        if (r.accepted()) {
            ids.push_back(r.txn.id);
        }
    }
    if (ids.empty()) {
        return {};
    }
    auto reps = cl_->admin_all(nodes(), [&ids](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminOutcome;
        m.txn_ids = ids;
        return m;
    });
    std::map<std::string, std::string> out;
    for (const auto& id : ids) {
        out[id] = "unknown";
    }
    for (const auto& [who, r] : reps) {
        (void)who;
        for (std::size_t i = 0; i < r.txn_ids.size() && i < r.statuses.size(); ++i) {
            if (r.statuses[i] == "pending") {
                continue;
            }
            if (auto it = out.find(r.txn_ids[i]); it != out.end() && it->second == "unknown") {
                it->second = r.statuses[i];
            }
        }
    }
    return out;
}

// run_segment submits a batch of transactions with at most win_ in flight.  A
// read-only request acts as a barrier: everything submitted before it is
// allowed to finish first, so a balance query never observes a transfer the
// client has not yet been told about.
std::vector<client::Result> Driver::run_segment(const std::vector<testcase::Cmd>& cmds)
{
    std::vector<client::Result> out(cmds.size());
    if (cmds.empty()) {
        return out;
    }
    common::Pool pool(win_);
    for (std::size_t i = 0; i < cmds.size(); ++i) {
        const testcase::Cmd c = cmds[i];
        if (c.op == testcase::Op::Read) {
            pool.wait();
        }
        pool.submit([this, &out, i, c] {
            out[i] = cl_->submit_at(c.sender, c.receiver, c.amount, c.op == testcase::Op::Read,
                                    level_of(c));
        });
    }
    pool.wait();
    return out;
}

// apply_control fails or recovers one node between two segments and returns
// the line the set report prints for it.
std::string Driver::apply_control(const testcase::Cmd& c)
{
    const bool recover = c.op == testcase::Op::Recover;
    msg::Message m;
    m.kind = recover ? msg::Kind::AdminRecover : msg::Kind::AdminFail;
    const std::string verb = recover ? "recover" : "fail";
    auto rep = cl_->admin(c.node, m);
    if (!rep) {
        return std::format("  {}({}): no acknowledgment ({})", recover ? "R" : "F", c.node, rep.error());
    }
    if (!rep->ok) {
        return std::format("  {}({}): failed ({})", recover ? "R" : "F", c.node, rep->text);
    }
    // Give the cluster a moment to notice the change before the next segment.
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    return std::format("  -- {} {} --", verb, c.node);
}

// render_report renders the full report of one set -- every section, in the
// order they are printed in -- into the buffer that is the single source of
// every report of that set.  It runs once, when the set completes, in every
// mode, so the deployment is asked its questions at one instant and one
// instant only: what --auto prints, what --auto --summary prints and what
// `printall` replays later are then all the same bytes.
//
// The blank line that separates two sections belongs to the section below it,
// so that dropping a section drops its separator with it.
Report Driver::render_report(const SetResult& r, const std::string& header)
{
    Report rep;
    rep.push_back({Section::Header, header});
    rep.push_back({Section::Results, capture([&] { report_results(r); })});
    rep.push_back({Section::DB, "\n" + capture([&] { print_db(); })});
    rep.push_back({Section::View, "\n" + capture([&] { print_view(); })});
    rep.push_back({Section::Perf, "\n" + capture([&] { print_performance(r); })});
    rep.push_back({Section::Invariant, "\n" + capture([&] {
                       if (verify()) {
                           print("  invariant: total balance preserved\n");
                       }
                   })});
    return rep;
}

// print_report prints the sections of a rendered report that sec selects, in
// the order the report holds them.  It is a selection and nothing more: no
// section is ever rendered a second time.
void Driver::print_report(const Report& rep, Sections sec)
{
    for (const auto& p : rep) {
        if (sec.wants(p.id)) {
            print(p.text);
        }
    }
}

// report_results prints one line per row of the test set, in the order the CSV
// lists them, so an F or R appears between the transactions it separates.
void Driver::report_results(const SetResult& r)
{
    if (!r.note.empty()) {
        print(r.note + "\n");
    }
    std::size_t idx = 0;
    std::size_t ev = 0;
    for (const auto& c : r.set.cmds) {
        if (c.op == testcase::Op::Fail || c.op == testcase::Op::Recover) {
            if (ev < r.events.size()) {
                print(r.events[ev] + "\n");
                ++ev;
            }
            continue;
        }
        if (idx >= r.results.size()) {
            break;
        }
        const client::Result& res = r.results[idx];
        ++idx;
        if (c.op == testcase::Op::Read) {
            if (res.status != msg::kStatusReadOK) {
                print(std::format("  {:<22} -> {}\n", c.text(), res.status));
            } else if (res.txn.stale()) {
                // A sequential or eventual read is answered by whichever
                // replica the client happened to pick, so naming it is part of
                // the answer.  Under the specification's own level the leader
                // always answers, and the line stays as it was.
                print(std::format("  {:<22} -> {} ({})\n", c.text(), res.balance, or_dash(res.from)));
            } else {
                print(std::format("  {:<22} -> {}\n", c.text(), res.balance));
            }
            continue;
        }
        print(std::format("  {:<22} -> {} ({:.0f}ms, {}{}){}\n", c.text(), res.status,
                          ms(res.latency), or_dash(res.from), retry_text(res.retries),
                          final_text(r.final, res)));
    }
    print(std::format("  set wall time {:.3f}s, {}/{} committed", seconds(r.wall), r.stats.commits,
                      r.stats.total));
    if (r.stats.accepted > 0) {
        print(std::format(", {} accepted ({})", r.stats.accepted, tally_final(r.final)));
    }
    print("\n");
}

// --------------------------------------------------------- print functions

// print_balance reports the balance of one item on every node of its cluster,
// in the format the project requires: "n4: 8, n5: 8, n6: 10".
void Driver::print_balance(int id)
{
    const msg::Config cfg = cl_->config();
    const int cl = cfg.cluster_of(id);
    const auto ns = msg::nodes_of(cl, cfg.per_cluster);
    auto reps = cl_->admin_all(ns, [id](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminPrintBalance;
        m.items = {id};
        return m;
    });
    std::vector<std::string> parts;
    for (const auto& n : ns) {
        auto it = reps.find(n);
        if (it == reps.end()) {
            parts.push_back(n + ": ?");
        } else if (!it->second.ok) {
            parts.push_back(it->second.status == "storage_error"
                ? n + ": storage error (" + it->second.text + ")" : n + ": -");
        } else {
            parts.push_back(std::format("{}: {}", n, it->second.balance));
        }
    }
    print(join(parts, ", ") + "\n");
}

// print_db queries every node in parallel and prints the balance of every item
// modified during the current test set.
void Driver::print_db()
{
    const auto ns = nodes();
    auto reps = cl_->admin_all(ns, [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminPrintDB;
        return m;
    });
    std::set<int> union_ids;
    bool read_error = false;
    for (const auto& [n, r] : reps) {
        if (!r.ok) {
            print(std::format("PrintDB: {}: {}\n", n, r.text));
            read_error = true;
            continue;
        }
        union_ids.insert(r.items.begin(), r.items.end());
    }
    if (union_ids.empty()) {
        if (!read_error) { print("PrintDB: no data items were modified in this set\n"); }
        return;
    }
    print(std::format("PrintDB: {} modified item(s)\n", union_ids.size()));
    const msg::Config cfg = cl_->config();
    for (const auto& n : ns) {
        auto it = reps.find(n);
        if (it == reps.end()) {
            print(std::format("  {}: no reply\n", n));
            continue;
        }
        if (!it->second.ok) {
            continue; // the failed database read was reported above
        }
        std::map<int, std::int64_t> vals;
        for (std::size_t i = 0; i < it->second.items.size(); ++i) {
            if (i < it->second.values.size()) {
                vals[it->second.items[i]] = it->second.values[i];
            }
        }
        std::string b;
        for (int id : union_ids) {
            if (cfg.cluster_of(id) != msg::cluster_of_node(msg::node_index(n), cfg.per_cluster)) {
                continue;
            }
            if (!b.empty()) {
                b += ", ";
            }
            auto v = vals.find(id);
            b += v != vals.end() ? std::format("{}: {}", id, v->second)
                                 : std::format("{}: unchanged", id);
        }
        if (b.empty()) {
            b = "(no items of this shard were modified)";
        }
        print(std::format("  {}: {}\n", n, b));
    }
    const auto totals = cluster_totals();
    if (!totals) {
        print("  shard totals unavailable: " + totals.error() + "\n");
        return;
    }
    const auto& [sum, per] = *totals;
    std::vector<std::string> parts;
    for (int cl = 1; cl <= cfg.clusters; ++cl) {
        auto it = per.find(cl);
        parts.push_back(std::format("c{}={}", cl, it == per.end() ? 0 : it->second));
    }
    print(std::format("  shard totals from the most up-to-date replica of each cluster: {}\n",
                      join(parts, " ")));
    print(std::format("  system total: {} (expected {})\n", sum,
                      static_cast<std::int64_t>(cfg.items) * cfg.start));
}

// cluster_totals asks every node for its shard total and keeps, per cluster,
// the answer of the replica that has executed the most log entries.  A
// disconnected replica is stale by construction, so it must not be used to
// check the global balance invariant.
std::expected<std::pair<std::int64_t, std::map<int, std::int64_t>>, std::string> Driver::cluster_totals()
{
    const msg::Config cfg = cl_->config();
    auto reps = cl_->admin_all(nodes(), [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        return m;
    });
    std::map<int, std::int64_t> per;
    std::map<int, int> best;
    std::set<int> seen;
    for (const auto& [n, r] : reps) {
        if (r.status == "storage_error") { return std::unexpected(n + ": " + r.text); }
        const int cl = msg::cluster_of_node(msg::node_index(n), cfg.per_cluster);
        if (!seen.contains(cl) || r.seq > best[cl] || (r.seq == best[cl] && r.ok)) {
            seen.insert(cl);
            best[cl] = r.seq;
            per[cl] = r.balance;
        }
    }
    std::int64_t sum = 0;
    for (int cl = 1; cl <= cfg.clusters; ++cl) {
        auto it = per.find(cl);
        sum += it == per.end() ? 0 : it->second;
    }
    return std::pair{sum, per};
}

// print_view prints every NEW-VIEW message exchanged since the start of the
// test set, with its parameters.
void Driver::print_view()
{
    auto reps = cl_->admin_all(nodes(), [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminPrintView;
        return m;
    });
    struct Rec {
        msg::NewViewRecord v;
        std::vector<std::string> received;
    };
    std::map<std::string, Rec> by_view;
    std::vector<std::string> order;
    for (const auto& [n, r] : reps) {
        (void)n;
        for (const auto& v : r.views) {
            const std::string k = std::format("{}/{}.{}", v.cluster, v.ballot.round, v.ballot.node);
            auto it = by_view.find(k);
            if (it == by_view.end()) {
                it = by_view.emplace(k, Rec{v, {}}).first;
                order.push_back(k);
            }
            if (v.node == v.leader) {
                it->second.v = v; // the leader's copy is the message that was sent
            } else {
                it->second.received.push_back(v.node);
            }
        }
    }
    if (order.empty()) {
        print("PrintView: no view change happened in this set\n");
        return;
    }
    std::sort(order.begin(), order.end(), [&](const std::string& a, const std::string& b) {
        const auto& x = by_view[a].v;
        const auto& y = by_view[b].v;
        if (x.cluster != y.cluster) {
            return x.cluster < y.cluster;
        }
        if (x.ballot.round != y.ballot.round) {
            return x.ballot.round < y.ballot.round;
        }
        return x.ballot.node < y.ballot.node;
    });
    print(std::format("PrintView: {} new-view message(s)\n", order.size()));
    for (const auto& k : order) {
        auto& e = by_view[k];
        const auto& v = e.v;
        std::sort(e.received.begin(), e.received.end(),
                  [](const std::string& a, const std::string& b) { return msg::node_index(a) < msg::node_index(b); });
        std::string noops;
        if (!v.noops.empty()) {
            noops = ", no-ops=" + int_list(v.noops);
        }
        std::string received;
        if (!e.received.empty()) {
            received = " received by " + join(e.received, ",");
        }
        print(std::format("  <NEW-VIEW, ballot=({},{}), cluster=c{}, leader={}, entries={}{}>{}\n",
                          v.ballot.round, v.ballot.node, v.cluster, v.leader, v.entries, noops, received));
        if (!v.seqs.empty()) {
            std::string log;
            for (std::size_t i = 0; i < v.seqs.size(); ++i) {
                if (i > 0) {
                    log += " ";
                }
                log += std::format("{}:{}", v.seqs[i], i < v.phases.size() ? v.phases[i] : "?");
            }
            print(std::format("      log: {}\n", log));
        }
        print(std::format("      commit-upto={}\n", v.commit_upto));
        for (const auto& entry : v.payload) {
            const auto& t = entry.txn;
            print(std::format("      ACCEPT ballot=({},{}) seq={} phase={} second={} committed={} abort-vote={} req={} client={} ts={} txn=({},{},{}) read-only={} level={}\n",
                              entry.ballot.round, entry.ballot.node, entry.seq, msg::phase_name(entry.phase),
                              entry.second, entry.committed, entry.abort_vote, t.id, t.client, t.ts,
                              t.sender, t.receiver, t.amount, t.read_only, t.level));
        }
    }
}

// performance prints throughput and latency measured at the client, for the
// last run of any kind: a test set, or a benchmark.
void Driver::performance()
{
    if (!last_) {
        print("Performance: nothing has been run yet\n");
        return;
    }
    print_performance(*last_);
}

// print_performance writes the Performance block of one recorded run.
void Driver::print_performance(const SetResult& r)
{
    const client::Stats& s = r.stats;
    print("Performance (measured at the client, send -> reply)\n");
    print(std::format("  transactions submitted : {}\n", s.total));
    print(std::format("  replies received       : {}\n", s.replied));
    print(std::format("  committed              : {}\n", s.commits));
    if (s.accepted > 0) {
        print(std::format("  accepted (eventual)    : {} ({})\n", s.accepted, tally_final(r.final)));
    }
    print(std::format("  wall time              : {:.3f} s\n", seconds(s.wall)));
    print(std::format("  throughput             : {:.1f} {} txn/s\n", s.throughput, counted_as(s)));
    print(std::format("  latency  mean/median   : {:.2f} ms / {:.2f} ms\n", ms(s.mean), ms(s.median)));
    print(std::format("  latency  p99/max       : {:.2f} ms / {:.2f} ms\n", ms(s.p99), ms(s.max)));
}

// print_all replays the report of the most recently completed set out of the
// buffer rendered when that set completed: every section, verbatim, the same
// bytes --auto printed for it.  Nothing is asked of the deployment here, so
// nothing that has happened since -- a benchmark, a reshard, a node coming
// back -- can make the two halves of the report contradict each other.  The
// individual commands (printdb, printview, ...) are the ones that ask the
// live system.
void Driver::print_all()
{
    if (!last_report_) {
        print("no set has completed yet\n");
        return;
    }
    print_report(*last_report_, Sections::all());
}

// --------------------------------------------------------------- resharding

// print_reshard runs the resharding function over the recorded transaction
// history, prints the relocated records as (item, cSrc, cDst) triplets and
// then carries the movement out.
void Driver::print_reshard(int last)
{
    const msg::Config cfg = cl_->config();
    auto hist = cl_->history();
    if (last > 0 && static_cast<int>(hist.size()) > last) {
        hist.erase(hist.begin(), hist.end() - last);
    }
    std::vector<std::vector<int>> edges;
    std::map<int, int> cur;
    for (const auto& t : hist) {
        if (t.read_only) {
            continue; // a single-vertex hyperedge carries no locality information
        }
        edges.push_back({t.sender, t.receiver});
        cur[t.sender] = cfg.cluster_of(t.sender);
        cur[t.receiver] = cfg.cluster_of(t.receiver);
    }
    if (edges.empty()) {
        print("PrintReshard: no transfer history to analyse\n");
        return;
    }
    reshard::Hypergraph h = reshard::build(edges, cur, cfg.clusters);
    h.sizes.assign(static_cast<std::size_t>(cfg.clusters), 0);
    for (int id = 1; id <= cfg.items; ++id) {
        const int cl = cfg.cluster_of(id);
        if (cl >= 1 && cl <= cfg.clusters) {
            h.sizes[static_cast<std::size_t>(cl) - 1]++;
        }
    }
    const int before = reshard::cut(h, h.part);
    const auto next = reshard::partition(h);
    const int after = reshard::cut(h, next);
    const auto moves = reshard::diff(h.part, next);
    print(std::format("PrintReshard: {} transactions, {} touched items, cross-shard {} -> {}\n",
                      edges.size(), h.part.size(), before, after));
    if (moves.empty()) {
        print("  no records need to be moved\n");
        return;
    }
    std::vector<std::string> parts;
    for (const auto& m : moves) {
        parts.push_back(std::format("({}, c{}, c{})", m.item, m.from, m.to));
    }
    print("  " + join(parts, ", ") + "\n");
    if (auto ok = move(moves); !ok) {
        print(std::format("  data movement failed: {}\n", ok.error()));
        return;
    }
    print(std::format("  {} record(s) relocated and the shard mapping updated on every node\n", moves.size()));
}

// ---------------------------------------------------------------- benchmark

void Driver::benchmark(BenchParams p)
{
    msg::Config cfg = cl_->config();
    if (p.n <= 0) {
        p.n = 3000;
    }
    if (p.window <= 0) {
        p.window = 64;
    }
    if (p.seed == 0) {
        p.seed = static_cast<std::int64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(client::Clock::now().time_since_epoch()).count());
    }
    bench::Params bp;
    bp.n = p.n;
    bp.read_pct = p.read_pct;
    bp.cross_pct = p.cross_pct;
    bp.skew = p.skew;
    bp.items = cfg.items;
    bp.clusters = cfg.clusters;
    bp.amount = 1;
    bp.seed = p.seed;
    if (p.level.empty()) {
        p.level = lvl_;
    }
    p.level = msg::norm_level(p.level);
    bench::Generator g(bp);
    if (!g.error().empty()) {
        print(std::format("Benchmark failed: {}\n", g.error()));
        return;
    }
    const auto ops = g.all();
    // The benchmark flush restores the initial range mapping.
    cfg.overrides.clear();
    const auto mix = bench::describe(ops, cfg);
    print(std::format("Benchmark: n={} read={}% cross={}% skew={:.2f} window={} consistency={}\n",
                      p.n, p.read_pct, p.cross_pct, p.skew, p.window, p.level));
    print(std::format("  generated mix: {} read-only, {} intra-shard, {} cross-shard\n", mix.reads,
                      mix.intra, mix.cross));

    std::map<std::string, bool> live;
    for (const auto& n : nodes()) {
        live[n] = true;
    }
    if (auto ok = flush(live); !ok) {
        print(std::format("  flush failed: {}\n", ok.error()));
        return;
    }
    // Warm the leaders up exactly as a test set does: the first request of
    // each cluster goes to its first node.
    warm_leaders();

    std::vector<client::Result> res(ops.size());
    {
        common::Pool pool(p.window);
        const auto start = client::Clock::now();
        for (std::size_t i = 0; i < ops.size(); ++i) {
            const bench::Op o = ops[i];
            pool.submit([this, &res, i, o, &p] {
                res[i] = cl_->do_txn(
                    cl_->next_txn_at(o.sender, o.receiver, o.amount, o.read_only, p.level));
            });
        }
        pool.wait();
        const auto wall = client::Clock::now() - start;
        const auto stats = cl_->snapshot(wall);
        last_ = std::make_shared<SetResult>();
        last_->wall = wall;
        last_->stats = stats;
        last_->results = res;
        // An eventual run is only finished once the writes it answered early
        // have worked their way through consensus, so wait for the locks to go
        // before asking what became of them.
        if (stats.accepted > 0) {
            if (const std::string note = settle(std::chrono::seconds(10)); !note.empty()) {
                print(note + "\n");
            }
        }
        last_->final = final_outcomes(res);

        int aborted = 0;
        int failed = 0;
        int noreply = 0;
        for (const auto& r : res) {
            if (r.status == msg::kStatusAborted) {
                aborted++;
            } else if (r.status == msg::kStatusFailed) {
                failed++;
            } else if (r.status == msg::kStatusNoReply) {
                noreply++;
            }
        }
        print(std::format("  outcomes: {} committed, {} read, {} aborted, {} insufficient funds, {} no reply\n",
                          stats.commits, mix.reads, aborted, failed, noreply));
        if (stats.accepted > 0) {
            print(std::format("  accepted before consensus: {}, final outcome {}\n", stats.accepted,
                              tally_final(last_->final)));
        }
        print(std::format("  wall time {:.3f} s\n", seconds(wall)));
        print(std::format("  throughput {:.1f} {} txn/s ({:.1f} replies/s, {:.1f} per cluster)\n",
                          stats.throughput, counted_as(stats),
                          static_cast<double>(stats.replied) / seconds(wall),
                          stats.throughput / cfg.clusters));
        print(std::format("  latency mean {:.2f} ms, median {:.2f} ms, p99 {:.2f} ms, max {:.2f} ms\n",
                          ms(stats.mean), ms(stats.median), ms(stats.p99), ms(stats.max)));
    }
}

// warm_leaders sends one cheap read to the first node of every cluster so the
// elections happen before the measurement starts.
void Driver::warm_leaders()
{
    const msg::Config cfg = cl_->config();
    std::vector<std::thread> threads;
    for (int cl = 1; cl <= cfg.clusters; ++cl) {
        threads.emplace_back([this, cl, &cfg] {
            const int id = (cl - 1) * (cfg.items / cfg.clusters) + 1;
            cl_->do_txn(cl_->next_txn(id, 0, 0, true));
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    cl_->reset_stats();
}

// verify checks the global invariants after a set: the sum of all balances is
// unchanged, and every up-to-date replica of a cluster agrees on every item
// modified in the set.
bool Driver::verify()
{
    const msg::Config cfg = cl_->config();
    const auto totals = cluster_totals();
    const std::int64_t want = static_cast<std::int64_t>(cfg.items) * cfg.start;
    bool ok = true;
    if (!totals) {
        print("  verification failed: " + totals.error() + "\n");
        ok = false;
    } else if (totals->first != want) {
        print(std::format("  invariant VIOLATED: total balance {}, expected {}\n", totals->first, want));
        ok = false;
    }
    auto reps = cl_->admin_all(nodes(), [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        return m;
    });
    auto dbs = cl_->admin_all(nodes(), [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminPrintDB;
        return m;
    });
    for (const auto& [n, r] : reps) {
        if (r.status == "storage_error") {
            print(std::format("  verification failed: {}: {}\n", n, r.text));
            ok = false;
        }
    }
    for (const auto& [n, r] : dbs) {
        if (!r.ok) {
            print(std::format("  database inspection failed: {}: {}\n", n, r.text));
            ok = false;
        }
    }
    std::map<int, int> best;
    for (const auto& [n, r] : reps) {
        const int cl = msg::cluster_of_node(msg::node_index(n), cfg.per_cluster);
        if (r.seq > best[cl]) {
            best[cl] = r.seq;
        }
    }
    std::map<int, std::map<int, std::int64_t>> vals;
    for (const auto& [n, r] : reps) {
        const int cl = msg::cluster_of_node(msg::node_index(n), cfg.per_cluster);
        if (r.seq != best[cl]) {
            continue; // legitimately behind: disconnected or still catching up
        }
        auto db = dbs.find(n);
        if (db == dbs.end() || !db->second.ok) {
            continue;
        }
        for (std::size_t i = 0; i < db->second.items.size(); ++i) {
            if (i >= db->second.values.size()) {
                continue;
            }
            const int id = db->second.items[i];
            const std::int64_t v = db->second.values[i];
            auto& shard = vals[cl];
            if (auto prev = shard.find(id); prev != shard.end() && prev->second != v) {
                print(std::format("  invariant VIOLATED: replicas of c{} disagree on item {} ({} vs {} on {})\n",
                                  cl, id, prev->second, v, n));
                ok = false;
            }
            shard[id] = v;
        }
    }
    return ok;
}

void Driver::status()
{
    auto reps = cl_->admin_all(nodes(), [](const std::string&) {
        msg::Message m;
        m.kind = msg::Kind::AdminStatus;
        return m;
    });
    for (const auto& n : nodes()) {
        auto it = reps.find(n);
        if (it != reps.end()) {
            print(std::format("  {}: {}\n", n, it->second.text));
        } else {
            print(std::format("  {}: no reply\n", n));
        }
    }
}

} // namespace driver
