// The administrative messages the test driver uses to configure and inspect
// replicas. They travel over the same TCP framing as protocol messages, with
// their own frame tag, and are answered synchronously.
#pragma once

#include <string>
#include <vector>

#include "common/codec.hpp"

namespace msg {

// AttackSpec is the Byzantine configuration handed to a replica for one test
// set. A replica with a default AttackSpec behaves honestly.
struct AttackSpec {
  bool sign = false;                 // sign every outgoing message incorrectly
  bool crash = false;                // withhold the messages that advance the protocol
  bool time = false;                 // delay every outgoing message while leader
  std::vector<std::string> dark;     // replicas this node never sends anything to
  std::vector<std::string> equiv;    // replicas that get the low sequence number

  bool any() const;
  bool is_dark(const std::string& id) const;
  bool is_equiv_target(const std::string& id) const;
};

// SetConfig is the per-test-set configuration pushed to a replica by the driver
// as part of the flush operation.
struct SetConfig {
  int set_number = 0;
  // epoch is the flush epoch the driver assigns to this set. The replica
  // stamps it into every message it signs and drops every message that carries
  // a different one, so nothing left over from the previous set can be acted
  // on after the flush.
  int epoch = 0;
  bool alive = false;
  AttackSpec attacks;
  int replica_timeout_ms = 0;
  int delay_ms = 0;
  // These four drive the stall hook, the fault injector that stands in for a
  // replica the operating system has stopped scheduling: once the replica has
  // sent stall_after_sends messages in this set it holds everything it sends
  // for stall_ms, releases it in order, sends freely for stall_run_ms, and
  // stalls again, up to stall_cycles times (zero means for the rest of the
  // set). A stall_ms of zero means no stall at all, which is what every
  // supplied test file asks for; only the view-change regression tests turn it
  // on. See README §9.1.1.
  int stall_ms = 0;
  int stall_run_ms = 0;
  int stall_after_sends = 0;
  int stall_cycles = 0;
  bool verbose = false;
};

// Control operation names.
inline constexpr const char* kOpFlush = "flush";
inline constexpr const char* kOpPrintLog = "printlog";
inline constexpr const char* kOpPrintDB = "printdb";
inline constexpr const char* kOpPrintStatus = "printstatus";
inline constexpr const char* kOpPrintView = "printview";
inline constexpr const char* kOpQuiesce = "quiesce";
inline constexpr const char* kOpShutdown = "shutdown";

struct ControlReq {
  std::string op;
  SetConfig cfg;
  int seq = 0;
};

// PreparedDump is the printable form of one P-set entry.
struct PreparedDump {
  int seq = 0;
  int view = 0;
  std::string digest;
  std::string summary;
  int num_prepares = 0;
};

struct ViewChangeDump {
  std::string from;
  int new_view = 0;
  int min_s = 0;
  std::vector<PreparedDump> prepared;
};

// ODump is the printable form of one pre-prepare in a new-view's O set.
struct ODump {
  int seq = 0;
  std::string digest;
  std::string summary;
  bool no_op = false;
};

struct NewViewDump {
  int view = 0;
  std::string leader;
  std::vector<ViewChangeDump> view_changes;
  std::vector<ODump> o;
};

// NodeStats are the counters PrintLog reports.
struct NodeStats {
  int executed = 0;
  int pre_prepares_sent = 0;
  int view_changes_sent = 0;
  int new_views_sent = 0;
  int invalid_sigs = 0;
  int stale_epoch = 0;
  int dark_drops = 0;
  int rejected = 0;
};

struct ControlResp {
  std::string node;
  std::vector<std::string> lines;
  std::vector<int> balances;
  std::vector<std::string> clients;
  std::string status;
  int view = 0;
  bool alive = false;
  std::vector<NewViewDump> new_views;
  std::vector<int> seqs;
  NodeStats stats;
};

void encode(common::Writer& w, const ControlReq& m);
common::Result<ControlReq> decode_control_req(common::Reader& r);
void encode(common::Writer& w, const ControlResp& m);
common::Result<ControlResp> decode_control_resp(common::Reader& r);

}  // namespace msg
