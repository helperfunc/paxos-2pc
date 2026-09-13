// The linear-PBFT replica: normal case operation, view change, the banking
// state machine, the Byzantine behaviours the project asks for, and the four
// print functions.
//
// Every replica runs on its own event loop and touches its state only from
// that loop, so nothing below needs a lock. Inbound envelopes are posted by the
// transport; timers are loop timers; the driver's control calls hop onto the
// loop and come back with a result.
#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/loop.hpp"
#include "msg/control.hpp"
#include "msg/msg.hpp"
#include "transport/transport.hpp"

namespace node {

// Status is the per-sequence-number progress label reported by PrintStatus.
enum class Status : int {
  kNone = 0,  // X
  kPP,        // pre-prepared
  kP,         // prepared
  kC,         // committed
  kE,         // executed
};

std::string status_label(Status s);

inline constexpr int kMaxEvents = 4000;
inline constexpr int kSequenceWindow = 200;
std::chrono::milliseconds backed_off_timeout(std::chrono::milliseconds base, int rounds);

// kDefaultCheckpointPeriod is zero, which disables checkpointing. It is a bonus
// feature and a bonus feature may not change the output of a plain run, so it
// runs only when --checkpoint-period is given: no CHECKPOINT is multicast, no
// VIEW-CHANGE carries a checkpoint certificate, min-s stays 0, and the
// PrintCheckpoints report is left out of --auto. PBFT's usual window is a
// checkpoint every hundredth executed request, which is what
// --checkpoint-period 100 asks for; the tests that exercise the mechanism lower
// it further, because the longest supplied set executes only fifty requests.
inline constexpr int kDefaultCheckpointPeriod = 0;

// kDefaultFastPathWait is how long the collector waits for the last prepares
// before giving up on the optimistic fast path, when --fast-path asks for it.
// It has to be well below the view-change timer, because a fallback spends it
// before the commit phase even starts; a twelfth of the 1200 ms replica timer
// leaves ample room.
inline constexpr std::chrono::milliseconds kDefaultFastPathWait{100};

// Instance is the replica's log entry for one sequence number.
struct Instance {
  int seq = 0;
  int view = 0;
  std::string digest;
  msg::RequestPtr req;
  msg::PrePreparePtr pre_prep;
  std::map<std::string, msg::PreparePtr> prepares;
  std::map<std::string, msg::CommitPtr> commits;
  std::vector<msg::PreparePtr> proof;  // the 2f+1 prepares that made us prepared
  msg::Sig proof_sig;                  // or the one combined signature that did
  Status status = Status::kNone;

  // The highest view in which this replica became prepared for this sequence
  // number, with the certificate that proves it. This is what the P set of a
  // view-change message is built from, and it is deliberately kept apart from
  // the fields above: a new view that re-proposes the slot puts view, digest
  // and status back to the new view's pre-prepare, but what a quorum already
  // prepared stays prepared and has to keep travelling in every later
  // VIEW-CHANGE until a checkpoint retires it. See README §5.1.
  int prepared_view = 0;
  std::string prepared_digest;
  msg::PrePreparePtr prepared_pre_prep;
  std::vector<msg::PreparePtr> prepared_proof;
  msg::Sig prepared_sig;
  msg::PreparePtr fast_vote;
  msg::PrePreparePtr fast_pre_prep;

  bool sent_prepare = false;
  bool sent_commit = false;
  bool cert_sent = false;
  bool ccert_sent = false;
  bool crash_noted = false;

  // The optimistic fast path. fast_armed says the collector is waiting for the
  // last prepares; fast_path says this instance was committed on a full
  // certificate, without a commit phase, which is what PrintLog reports.
  bool fast_armed = false;
  bool fast_path = false;
};

// path_of says which of the two ordering paths an instance took.
std::string path_of(const Instance& inst);

// StalledSend is one message the stall hook is holding back.
struct StalledSend {
  std::string to;
  msg::EnvelopePtr env;
};

// Snapshot is the state a replica checkpointed at one sequence number. Copies
// are kept for every checkpoint, not just the latest, because a peer that is
// catching up may ask for an older one -- and because nothing is discarded.
struct Snapshot {
  msg::State state;
  std::string dig;
};

// CheckpointState is the replica's whole checkpointing sub-state. A period of
// zero means checkpointing is off, which is what a replica flushed without
// --checkpoint-period gets.
struct StateTransfer {
  std::string digest;
  std::set<std::string> donors;
  common::Loop::TimerId timer = 0;
};

struct CheckpointState {
  int period = 0;
  // own[n] is this replica's own checkpoint at n, msgs[n][i] every CHECKPOINT
  // for n it has accepted, and snaps[n] the state behind its own.
  std::map<int, msg::CheckpointPtr> own;
  std::map<int, std::map<std::string, msg::CheckpointPtr>> msgs;
  std::map<int, Snapshot> snaps;
  // The latest stable checkpoint: 2f+1 matching CHECKPOINTs.
  int stable_seq = 0;
  std::string stable_dig;
  std::vector<msg::CheckpointPtr> stable_cert;
  // Each outstanding attempt can expire and reconsider the available donors.
  std::map<int, std::shared_ptr<StateTransfer>> fetching;
  std::vector<std::string> transfers;
};

struct ExecResult {
  std::string client;
  std::int64_t timestamp = 0;
  std::string result;
  int balance = 0;
};

// bench_account_name is the name of the i'th SmallBank account. It has to agree
// with bench::account_name; the test "the account names agree" pins them
// together.
std::string bench_account_name(int i);

class Node {
 public:
  Node(std::string id, transport::TransportPtr tr, bool verbose);
  ~Node();
  Node(const Node&) = delete;
  Node& operator=(const Node&) = delete;

  const std::string& id() const { return id_; }

  // start begins the event loop and attaches the transport.
  void start();
  // shutdown stops the loop. The transport must already be closed.
  void shutdown();

  // control handles one administrative request from the driver, on the loop.
  msg::ControlResp control(const msg::ControlReq& req);

  // deliver posts an inbound envelope. Exposed for the unit tests, which drive
  // a replica directly rather than through a transport.
  void deliver(msg::EnvelopePtr env);

  // run_on runs f on this replica's loop and returns its result. The unit tests
  // use it to inspect protocol state without reaching around the loop.
  template <class F>
  auto run_on(F&& f) -> decltype(f()) {
    return loop_.call(std::forward<F>(f));
  }

  // Accessors used by the unit tests, all of which must be called from run_on.
  // They are named so that no parameter called view, seq, log or stats can
  // shadow them (the build treats -Wshadow as noise it does not want).
  Status status_of(int seq) const;
  int balance_of(const std::string& client) const;
  int current_view() const { return view_; }
  int current_epoch() const { return set_epoch_; }
  int current_seq_counter() const { return seq_counter_; }
  const std::map<int, Instance>& log_entries() const { return log_; }
  const msg::NodeStats& counters() const { return stats_; }
  std::size_t applied_count() const { return applied_.size(); }
  std::size_t pending_count() const { return pending_.size(); }
  int consecutive_rounds() const { return consecutive_; }
  bool view_change_timer_armed() const { return timer_armed_; }
  int view_change_timer_generation() const { return timer_gen_; }
  int view_change_target() const { return vc_target_; }
  bool awaiting_view_progress() const { return awaiting_view_progress_; }

  // Signer produces the signature over a message body. A Byzantine replica
  // running the sign attack hands build_o one that corrupts what it signs.
  using Signer = std::function<msg::Sig(const std::vector<std::uint8_t>&)>;

  // build_o is exposed so the view-change unit test can check the O set
  // reconstruction directly.
  static std::vector<msg::PrePreparePtr> build_o(int epoch, int view, const std::vector<msg::ViewChangePtr>& v,
                                                 const std::string& from, const Signer& sign);

  // min_s_of is the new view's min-s: the highest stable checkpoint proved by
  // any view-change message in v.
  static int min_s_of(const std::vector<msg::ViewChangePtr>& v);

  // fast_path_of reports whether an instance committed on a full certificate.
  // Used by the fast-path unit tests.
  bool fast_path_of(int seq) const;
  // prepared_certificates is the P set a VIEW-CHANGE above min_s would carry.
  std::vector<msg::Prepared> prepared_certificates(int min_s) const { return prepared_set(min_s); }
  std::vector<msg::FastPrepared> fast_prepared_certificates(int min_s) const { return fast_prepared_set(min_s); }

  // Checkpointing accessors used by the tests, all from run_on.
  int last_executed() const { return last_exec_; }
  int stable_checkpoint() const { return chk_.stable_seq; }
  const std::vector<std::string>& state_transfers() const { return chk_.transfers; }

 private:
  // --- set lifecycle
  void reset();

  // --- sending
  msg::Sig sign_msg_bytes(const std::vector<std::uint8_t>& body) const;
  template <class M>
  void sign_into(M& m) const {
    m.sig = sign_msg_bytes(m.sign_bytes());
  }
  bool is_leader() const { return msg::leader_of(view_) == id_; }
  void send(const std::string& to, msg::EnvelopePtr env);
  void broadcast(const msg::EnvelopePtr& env);
  void event(std::string line);
  // The stall hook: hold_for_stall queues what this replica would have sent
  // while it is stalled, release_stall flushes the queue in order and opens the
  // window before the next stall. See README §9.1.1.
  bool hold_for_stall(const std::string& to, const msg::EnvelopePtr& env);
  void release_stall(int epoch);

  // --- delivery
  void handle(const msg::Envelope& env);
  // in_epoch reports whether env belongs to the set this replica is running.
  // A message from another set is dropped and counted; see README section 9.
  bool in_epoch(const msg::Envelope& env);
  void bad_sig(const char* what);

  // --- client requests
  void handle_request(const msg::RequestPtr& req);
  void handle_read_request(const msg::RequestPtr& req);
  void send_reply(const ExecResult& res, bool read_only);
  void add_pending(const msg::RequestPtr& req);
  void remove_pending(const std::string& digest);
  bool cached_result(const msg::Request& req, const std::string& digest, ExecResult& res) const;

  // --- normal case
  int next_seq();
  bool in_live_window(int seq) const;
  void assign_pending();
  msg::PrePreparePtr make_pre_prepare(int view, int seq, const msg::RequestPtr& req) const;
  void leader_assign(const msg::RequestPtr& req);
  void adopt_own_pre_prepare(const msg::PrePreparePtr& pp);
  Instance* instance_for(const msg::PrePreparePtr& pp);
  bool valid_pre_prepare(const msg::PrePrepare& pp);
  void handle_pre_prepare(const msg::PrePreparePtr& pp);
  void send_prepare(Instance& inst);
  void handle_prepare(const msg::PreparePtr& pr);
  void check_prepare_cert(Instance& inst);
  void send_prepare_cert(Instance& inst);
  void apply_prepared(Instance& inst, std::vector<msg::PreparePtr> proof, msg::Sig sig);
  void handle_prepare_cert(const msg::PrepareCertPtr& cert);
  bool valid_prepare_proof(int view, int seq, const std::string& digest,
                           const std::vector<msg::PreparePtr>& prepares, const msg::Sig& sig);
  void handle_commit(const msg::CommitPtr& cm);
  void check_commit_cert(Instance& inst);
  void handle_commit_cert(const msg::CommitCertPtr& cert);
  void apply_committed(Instance& inst);

  // --- execution
  void try_execute();
  void execute(Instance& inst);

  // --- the SmallBank state machine (node/smallbank.cpp)
  void seed_benchmark(int accounts, int checking, int savings);
  ExecResult execute_small_bank(const msg::Request& req);
  std::pair<std::vector<int>, std::vector<int>> bench_state() const;

  // --- threshold signatures (node/threshold.cpp)
  int party() const;
  std::pair<tsig::SharePtr, tsig::SharePtr> prepare_shares(int view, int seq, const std::string& digest);
  tsig::SharePtr commit_share(int view, int seq, const std::string& digest);
  msg::Sig combine(const tsig::Group& g, const std::vector<std::uint8_t>& stmt,
                   const std::vector<tsig::Share>& shares, int seq);
  msg::Sig combine_prepared(int view, int seq, const std::string& digest,
                            const std::vector<msg::PreparePtr>& prepares);
  msg::Sig combine_full(int view, int seq, const std::string& digest, const std::vector<msg::PreparePtr>& prepares);
  msg::Sig combine_committed(int view, int seq, const std::string& digest,
                             const std::vector<msg::CommitPtr>& commits);
  bool verify_prepared_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const;
  bool verify_full_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const;
  bool verify_committed_sig(int view, int seq, const std::string& digest, const msg::Sig& sig) const;
  bool valid_prepare_vote(const msg::Prepare& pr);
  bool valid_commit_vote(const msg::Commit& cm);
  template <class M>
  void measure_cert(const M& cert);

  // --- the optimistic fast path (node/fastpath.cpp)
  static std::vector<msg::PreparePtr> all_prepares_of(const std::map<std::string, msg::PreparePtr>& m);
  void send_full_prepare_cert(Instance& inst);
  void arm_fast_path(Instance& inst);
  void fast_path_expired(int epoch, int view, int seq);
  void apply_full_prepared(Instance& inst, std::vector<msg::PreparePtr> proof, msg::Sig sig);
  void handle_full_prepare_cert(const msg::FullPrepareCertPtr& cert);
  void retain_fast_vote(Instance& inst, const msg::PreparePtr& pr);
  std::vector<msg::FastPrepared> fast_prepared_set(int min_s) const;
  bool valid_fast_prepared_set(const msg::ViewChange& vc);
  static void merge_fast_candidates(const std::vector<msg::ViewChangePtr>& v, std::map<int, msg::Prepared>& best);

  // --- checkpointing (node/checkpoint.cpp)
  bool checkpointing() const;
  msg::State state_snapshot() const;
  void maybe_checkpoint();
  void handle_checkpoint(const msg::CheckpointPtr& cp);
  void record_checkpoint(const msg::CheckpointPtr& cp);
  std::pair<std::string, std::vector<msg::CheckpointPtr>> matching_checkpoints(int seq) const;
  void review_checkpoint(int seq);
  bool can_reach(int seq) const;
  void request_state(int seq, const std::string& dig, const std::vector<msg::CheckpointPtr>& cps);
  void retry_state_transfer(int epoch, int seq, const std::shared_ptr<StateTransfer>& attempt);
  void cancel_state_transfer(int seq);
  void stop_state_transfers();
  void handle_state_request(const msg::StateRequestPtr& req);
  void handle_state_response(const msg::StateResponsePtr& resp);
  void install_state(int seq, const std::string& dig, const msg::State& st, const std::string& from);
  bool valid_checkpoint_cert(int seq, const std::string& digest, const std::vector<msg::CheckpointPtr>& c);
  void adopt_cert(int seq, const std::vector<msg::CheckpointPtr>& c);
  msg::CheckpointReport checkpoint_report() const;

  // --- view change
  void arm_timer();
  void stop_timer();
  void on_timeout(int epoch, int gen);
  std::vector<msg::Prepared> prepared_set(int min_s) const;
  void begin_view_change(int target);
  void record_view_change(const msg::ViewChangePtr& vc);
  bool valid_view_change(const msg::ViewChange& vc);
  void handle_view_change(const msg::ViewChangePtr& vc);
  void maybe_send_new_view(int view);
  void handle_new_view(const msg::NewViewPtr& nv);
  void enter_new_view(const msg::NewViewPtr& nv);

  // --- print helpers (node/print.cpp)
  std::vector<std::string> log_lines() const;
  std::vector<msg::NewViewDump> new_view_dumps() const;
  std::vector<std::string> view_change_round_lines() const;

  std::string id_;
  std::vector<std::string> peers_;
  transport::TransportPtr tr_;
  bool verbose_ = false;
  common::Loop loop_;

  // Per-set configuration.
  int set_number_ = 0;
  bool alive_ = false;
  // live_in_set_ is the liveness the flush installed for this set, which is
  // what PrintLog reports. It is deliberately not the same field as alive_:
  // the driver quiesces every replica before it collects the logs, so alive_
  // is false by then for all seven and printing it said nothing about the set
  // that had just run.
  bool live_in_set_ = false;
  msg::AttackSpec byz_;
  std::chrono::milliseconds base_to_{1200};
  std::chrono::milliseconds delay_{150};
  // epoch_ counts the flushes this replica has seen; it discards the loop
  // timers and delayed sends of the set that has just ended. set_epoch_ is the
  // epoch the driver assigned to the set, which travels in every signed
  // message body and is checked on receipt.
  int epoch_ = 0;
  int set_epoch_ = 0;

  // Protocol state.
  int view_ = 1;
  // After NEW-VIEW, require a fresh ordered client execution before retiring
  // the watchdog. A stable primary has no ordinary pending-request timer.
  bool awaiting_view_progress_ = false;
  int seq_counter_ = 0;
  // Next low slot for the Byzantine overlapping split; zero initializes it
  // after the highest recovered/issued slot. seq_counter_ remains the high-water mark.
  int equiv_next_base_ = 0;
  std::map<std::string, int> assigned_;  // digest -> seq, current view, leader only
  std::map<int, Instance> log_;
  std::set<int> recovery_slots_;  // slots certified by the current installed NEW-VIEW
  int last_exec_ = 0;
  std::map<std::string, int> balances_;
  std::map<std::string, ExecResult> applied_;  // request digest -> execution result
  std::map<std::string, std::int64_t> last_ts_;
  // last_reply_ is the reply the replica last produced for each client. It is
  // part of the state a checkpoint covers, so that a replica which installs
  // somebody else's state can still answer a retransmission exactly once.
  std::map<std::string, ExecResult> last_reply_;

  // chk_ is the checkpointing sub-state; see node/checkpoint.cpp.
  CheckpointState chk_;

  // fast_wait_ is how long the collector waits for all 3f+1 prepares before
  // falling back to the commit phase. Zero turns the fast path off; see
  // node/fastpath.cpp.
  std::chrono::milliseconds fast_wait_{0};

  // threshold_ makes the vote messages carry Shoup threshold signature shares
  // and the certificates a single combined signature; see node/threshold.cpp.
  bool threshold_ = false;

  // bench_accounts_ is how many SmallBank accounts the flush seeded; see
  // node/smallbank.cpp. Zero for an ordinary CSV set.
  int bench_accounts_ = 0;

  std::map<std::string, msg::RequestPtr> pending_;
  std::vector<std::string> pending_order_;

  // View change state.
  bool view_changing_ = false;
  int vc_target_ = 0;
  std::map<int, std::map<std::string, msg::ViewChangePtr>> vc_msgs_;
  std::map<int, bool> new_view_sent_;
  std::vector<msg::NewViewPtr> new_views_;
  std::vector<int> vc_rounds_;
  int consecutive_ = 0;

  common::Loop::TimerId timer_id_ = 0;
  bool timer_armed_ = false;
  int timer_gen_ = 0;

  // The stall hook. It is not a Byzantine behaviour and no test file asks for
  // it: it is the fault injector that reproduces a replica the operating system
  // has taken off the CPU, by holding everything the replica sends for a while
  // and then releasing it in order. See README §9.1.1.
  std::chrono::milliseconds stall_for_{0};
  std::chrono::milliseconds stall_run_for_{0};
  int stall_after_ = 0;
  int stall_left_ = 0;
  int send_count_ = 0;
  bool stalling_ = false;
  common::Loop::Clock::time_point stall_resume_{};
  std::vector<StalledSend> stalled_;

  msg::NodeStats stats_;
  std::vector<std::string> events_;
};

}  // namespace node
