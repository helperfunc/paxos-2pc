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
#include <string>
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
inline constexpr std::chrono::milliseconds kMaxTimeout{8000};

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

  bool sent_prepare = false;
  bool sent_commit = false;
  bool cert_sent = false;
  bool ccert_sent = false;
  bool crash_noted = false;
};

// StalledSend is one message the stall hook is holding back.
struct StalledSend {
  std::string to;
  msg::EnvelopePtr env;
};

struct ExecResult {
  std::string client;
  std::int64_t timestamp = 0;
  std::string result;
  int balance = 0;
};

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

  // Signer produces the signature over a message body. A Byzantine replica
  // running the sign attack hands build_o one that corrupts what it signs.
  using Signer = std::function<msg::Sig(const std::vector<std::uint8_t>&)>;

  // build_o is exposed so the view-change unit test can check the O set
  // reconstruction directly.
  static std::vector<msg::PrePreparePtr> build_o(int epoch, int view, const std::vector<msg::ViewChangePtr>& v,
                                                 const std::string& from, const Signer& sign);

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

  // --- normal case
  int next_seq();
  msg::PrePreparePtr make_pre_prepare(int view, int seq, const msg::RequestPtr& req) const;
  void leader_assign(const msg::RequestPtr& req);
  void adopt_own_pre_prepare(const msg::PrePreparePtr& pp);
  Instance* instance_for(const msg::PrePreparePtr& pp);
  bool valid_pre_prepare(const msg::PrePrepare& pp);
  void handle_pre_prepare(const msg::PrePreparePtr& pp);
  void send_prepare(Instance& inst);
  void handle_prepare(const msg::PreparePtr& pr);
  void check_prepare_cert(Instance& inst);
  void apply_prepared(Instance& inst, std::vector<msg::PreparePtr> proof);
  void handle_prepare_cert(const msg::PrepareCertPtr& cert);
  bool valid_prepare_proof(int view, int seq, const std::string& digest,
                           const std::vector<msg::PreparePtr>& prepares);
  void handle_commit(const msg::CommitPtr& cm);
  void check_commit_cert(Instance& inst);
  void handle_commit_cert(const msg::CommitCertPtr& cert);
  void apply_committed(Instance& inst);

  // --- execution
  void try_execute();
  void execute(Instance& inst);

  // --- view change
  void arm_timer();
  void stop_timer();
  void on_timeout(int epoch, int gen);
  std::vector<msg::Prepared> prepared_set() const;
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
  int seq_counter_ = 0;
  std::map<std::string, int> assigned_;  // digest -> seq, current view, leader only
  std::map<int, Instance> log_;
  int last_exec_ = 0;
  std::map<std::string, int> balances_;
  std::map<std::string, ExecResult> applied_;  // request digest -> execution result
  std::map<std::string, std::int64_t> last_ts_;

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
