// Checkpointing, PBFT style and decentralised: after executing every
// checkpoint-period'th request a replica multicasts a signed CHECKPOINT(n, d,
// i), where d digests its state — the datastore and the per-client last-reply
// table — at execution point n. No leader is involved and no replica asks
// anybody's permission.
//
// The mechanism does two jobs, and the project asks for the second one only.
//
//   - Garbage collection is *not* done. The specification is explicit that the
//     data of completed consensus instances must be kept, so PrintLog and
//     PrintStatus still answer for sequence numbers below the checkpoint. What
//     a stable checkpoint buys here is the *boundary*: min-s in a VIEW-CHANGE,
//     which is what lets the P set be truncated to the entries above it and the
//     new view's O set start above it rather than at 1.
//
//   - Restoring replicas that fell behind is the job that changes what the test
//     file produces. A replica that a Byzantine leader keeps in the dark, or
//     one that simply missed a run of pre-prepares, sees the others'
//     checkpoints and fetches the state behind one of them.
//
// Both stability and state recovery require the checkpoint proof described in
// PBFT sections 4.3-4.4: 2f+1 distinct, authenticated CHECKPOINTs for the same
// sequence number and digest. State requests start only with that proof, and
// the response handler checks it again before installation. A donor's signed
// response and matching state digest do not replace the checkpoint proof.
// A replica that can hear fewer than 2f+1 checkpoint signers waits for more
// evidence; it does not install a snapshot with a weaker certificate.
//
// The digest is SHA-256 in the Go original and the first 32 bytes of SHA-512
// here, for the reason common/hash.hpp gives: monocypher ships no SHA-256, both
// sides of every comparison are this code, and the substitution is invisible.
#include <algorithm>
#include <format>

#include "common/hash.hpp"
#include "keys/keys.hpp"
#include "node/node.hpp"

namespace node {

namespace {

// The wire representation must describe maps without losing or inventing
// entries when installed. Validate before signature checks as the historical
// encoder represents a missing balance as zero.
bool valid_state(const msg::State& st) {
  if (st.clients.size() != st.balances.size()) return false;
  for (std::size_t i = 0; i < st.clients.size(); ++i)
    if (st.clients[i].empty() || (i > 0 && st.clients[i - 1] >= st.clients[i])) return false;
  for (std::size_t i = 0; i < st.replies.size(); ++i)
    if (st.replies[i].client.empty() || (i > 0 && st.replies[i - 1].client >= st.replies[i].client))
      return false;
  return true;
}

msg::State state_from_tables(const std::map<std::string, int>& balances,
                             const std::map<std::string, std::int64_t>& last_ts,
                             const std::map<std::string, ExecResult>& last_reply) {
  msg::State st;
  st.clients.reserve(balances.size());
  st.balances.reserve(balances.size());
  for (const auto& [key, value] : balances) {
    st.clients.push_back(key);
    st.balances.push_back(value);
  }
  for (const auto& [client, timestamp] : last_ts) {
    msg::ClientState cs;
    cs.client = client;
    cs.timestamp = timestamp;
    const auto reply = last_reply.find(client);
    if (reply != last_reply.end()) {
      cs.result = reply->second.result;
      cs.balance = reply->second.balance;
    }
    st.replies.push_back(std::move(cs));
  }
  return st;
}

}  // namespace

// A restored replica need not recover every historical request digest to
// recognize the client's latest completed request.
bool Node::cached_result(const msg::Request& req, const std::string& digest, ExecResult& res) const {
  const auto applied = applied_.find(digest);
  if (applied != applied_.end()) {
    res = applied->second;
    return true;
  }
  const auto ts = last_ts_.find(req.client);
  const auto reply = last_reply_.find(req.client);
  if (ts != last_ts_.end() && req.timestamp == ts->second && reply != last_reply_.end()) {
    res = reply->second;
    return true;
  }
  return false;
}

// checkpointing reports whether checkpointing was switched on for this set. It
// is off unless --checkpoint-period installed a period, and the view-change
// events say nothing about min-s while it is: without checkpointing min-s is 0
// in every VIEW-CHANGE of every set, and a bonus feature must not add a column
// to the output of a plain run.
bool Node::checkpointing() const { return chk_.period > 0; }

// ---------------------------------------------------------------------------
// Producing checkpoints
// ---------------------------------------------------------------------------

// state_snapshot renders the replica's current state in the canonical form the
// checkpoint digest is taken over.
msg::State Node::state_snapshot() const {
  // Every key in the datastore, sorted, not just the ten CSV clients: a
  // SmallBank run puts its accounts in the same store, and a checkpoint has to
  // cover the whole state or a replica that installs one would silently lose
  // the accounts it did not mention. balances_ is a std::map, so iterating it
  // is already the sorted order.
  return state_from_tables(balances_, last_ts_, last_reply_);
}

// maybe_checkpoint emits a CHECKPOINT if the replica has just executed a
// sequence number on the period boundary. It is called from the execution loop,
// so a replica that catches up across several instances checkpoints at every
// boundary it crosses.
void Node::maybe_checkpoint() {
  if (chk_.period <= 0 || last_exec_ <= 0) return;
  if (last_exec_ % chk_.period != 0) return;
  if (chk_.own.count(last_exec_) != 0) return;

  auto st = state_snapshot();
  const std::string d = st.digest();
  chk_.snaps[last_exec_] = Snapshot{std::move(st), d};
  auto cp = std::make_shared<msg::Checkpoint>();
  cp->epoch = set_epoch_;
  cp->seq = last_exec_;
  cp->digest = d;
  cp->from = id_;
  cp->sig = sign_msg_bytes(cp->sign_bytes());
  chk_.own[last_exec_] = cp;
  ++stats_.checkpoints_sent;
  event(std::format("CHECKPOINT seq={} digest={}", cp->seq, common::short_digest(d)));
  // A replica's own checkpoint counts towards its own certificate.
  record_checkpoint(cp);
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kCheckpoint;
  env->from = id_;
  env->checkpoint = cp;
  broadcast(env);
  review_checkpoint(cp->seq);
}

// ---------------------------------------------------------------------------
// Consuming checkpoints
// ---------------------------------------------------------------------------

void Node::handle_checkpoint(const msg::CheckpointPtr& cp) {
  if (!cp || chk_.period <= 0) return;
  if (cp->seq <= 0 || cp->digest.empty() || !msg::is_replica(cp->from)) {
    ++stats_.rejected;
    return;
  }
  if (cp->epoch != set_epoch_) {
    ++stats_.stale_epoch;
    return;
  }
  if (!keys::check(*cp)) {
    bad_sig("CHECKPOINT");
    return;
  }
  record_checkpoint(cp);
  review_checkpoint(cp->seq);
}

void Node::record_checkpoint(const msg::CheckpointPtr& cp) {
  if (!cp || !msg::is_replica(cp->from) || cp->epoch != set_epoch_ || cp->seq <= 0 || cp->digest.empty())
    return;
  chk_.msgs[cp->seq][cp->from] = cp;
}

// matching_checkpoints returns the CHECKPOINTs for seq that carry the most
// popular digest, sorted by sender.
std::pair<std::string, std::vector<msg::CheckpointPtr>> Node::matching_checkpoints(int seq) const {
  const auto at = chk_.msgs.find(seq);
  if (at == chk_.msgs.end()) return {};
  std::map<std::string, std::vector<msg::CheckpointPtr>> by_digest;
  for (const auto& [from, cp] : at->second) by_digest[cp->digest].push_back(cp);
  std::size_t best = 0;
  std::string best_dig;
  for (const auto& [d, cps] : by_digest) {
    if (cps.size() > best || (cps.size() == best && d < best_dig)) {
      best = cps.size();
      best_dig = d;
    }
  }
  if (best_dig.empty()) return {};
  auto cps = by_digest[best_dig];
  std::sort(cps.begin(), cps.end(),
            [](const msg::CheckpointPtr& a, const msg::CheckpointPtr& b) { return a->from < b->from; });
  return {best_dig, std::move(cps)};
}

// review_checkpoint acts on whatever the replica now knows about seq: it
// records a newly stable checkpoint, and it starts a state transfer if its
// certificate proves a checkpoint ahead of this replica.
void Node::review_checkpoint(int seq) {
  const auto [dig, cps] = matching_checkpoints(seq);
  if (dig.empty()) return;
  if (static_cast<int>(cps.size()) >= msg::kQuorum && seq > chk_.stable_seq) {
    chk_.stable_seq = seq;
    chk_.stable_dig = dig;
    chk_.stable_cert.assign(cps.begin(), cps.begin() + msg::kQuorum);
    stats_.stable_checkpoint = seq;
    event(std::format("checkpoint seq={} digest={} is stable ({} matching)", seq, common::short_digest(dig),
                      cps.size()));
    if (!byz_.crash) assign_pending();
  }
  // A crashed replica records what it receives — the specification asks for
  // that — but does nothing that advances the protocol, and installing a state
  // it never executed would advance it further than any of the messages it is
  // withholding. Without this the crashed n2 of set 3 catches up from the
  // others' checkpoints and ends the set with the real balances instead of its
  // untouched ten units.
  if (byz_.crash) return;
  // A 2f+1 checkpoint proof above our execution point lets us fetch the state
  // and catch up — unless we
  // are merely a moment behind and already hold everything we need to get there
  // ourselves. Without that second test a replica whose commit certificate is
  // still in flight would fetch state it was about to compute, skip the
  // executions, and so never send the replies the clients are counting.
  if (static_cast<int>(cps.size()) >= msg::kQuorum && seq > last_exec_ && !can_reach(seq))
    request_state(seq, dig, cps);
}

// can_reach reports whether the replica already holds committed instances for
// every sequence number between its execution point and seq, so that it will
// get there on its own.
bool Node::can_reach(int seq) const {
  for (int s = last_exec_ + 1; s <= seq; ++s) {
    const auto it = log_.find(s);
    if (it == log_.end() || it->second.status < Status::kC) return false;
  }
  return true;
}

// request_state asks the replicas that vouched for (seq, dig) for the state
// behind it.
//
// The request goes to all of them rather than to one. A certificate names at
// most seven replicas, so the traffic is trivial, and asking only the first
// would stall the whole mechanism whenever that one replica is the Byzantine
// member of the certificate, has gone away, or — during a view change, where
// the certificate arrives second-hand inside a VIEW-CHANGE — is not even in
// this set. The first answer that digests to the certified value is installed
// and the rest are dropped as already satisfied.
void Node::request_state(int seq, const std::string& dig, const std::vector<msg::CheckpointPtr>& cps) {
  if (!checkpointing() || !alive_ || byz_.crash || seq <= last_exec_ || dig.empty()) return;
  auto found = chk_.fetching.find(seq);
  if (found != chk_.fetching.end() && found->second->digest != dig) {
    cancel_state_transfer(seq);
    found = chk_.fetching.end();
  }
  std::shared_ptr<StateTransfer> attempt;
  if (found == chk_.fetching.end()) {
    attempt = std::make_shared<StateTransfer>();
    attempt->digest = dig;
    chk_.fetching[seq] = attempt;
  } else {
    attempt = found->second;
  }
  auto req = std::make_shared<msg::StateRequest>();
  req->epoch = set_epoch_;
  req->seq = seq;
  req->digest = dig;
  req->from = id_;
  req->sig = sign_msg_bytes(req->sign_bytes());
  int asked = 0;
  for (const auto& cp : cps) {
    if (!cp || !msg::is_replica(cp->from) || cp->from == id_ || cp->seq != seq || cp->digest != dig ||
        cp->epoch != set_epoch_ || attempt->donors.count(cp->from) != 0)
      continue;
    attempt->donors.insert(cp->from);
    auto env = std::make_shared<msg::Envelope>();
    env->kind = msg::Kind::kStateRequest;
    env->from = id_;
    env->state_request = req;
    send(cp->from, std::move(env));
    ++asked;
  }
  if (attempt->timer == 0) {
    const auto delay = std::clamp(base_to_, std::chrono::milliseconds{100}, std::chrono::milliseconds{1000});
    const int epoch = epoch_;
    attempt->timer = loop_.after(delay, [this, epoch, seq, attempt] { retry_state_transfer(epoch, seq, attempt); });
  }
  if (asked > 0)
    event(std::format("behind at {}; asked {} replica(s) for the state of checkpoint seq={} digest={}", last_exec_,
                      asked, seq, common::short_digest(dig)));
}

void Node::retry_state_transfer(int epoch, int seq, const std::shared_ptr<StateTransfer>& attempt) {
  const auto current = chk_.fetching.find(seq);
  if (epoch_ != epoch || current == chk_.fetching.end() || current->second != attempt) return;
  chk_.fetching.erase(current);
  if (!alive_ || byz_.crash || seq <= last_exec_) return;
  // Reconsider both the current digest and all donors on every fresh attempt.
  review_checkpoint(seq);
}

void Node::cancel_state_transfer(int seq) {
  const auto attempt = chk_.fetching.find(seq);
  if (attempt == chk_.fetching.end()) return;
  if (attempt->second->timer != 0) loop_.cancel(attempt->second->timer);
  chk_.fetching.erase(attempt);
}

void Node::stop_state_transfers() {
  while (!chk_.fetching.empty()) cancel_state_transfer(chk_.fetching.begin()->first);
}

void Node::handle_state_request(const msg::StateRequestPtr& req) {
  if (!req) return;
  if (req->epoch != set_epoch_ || !msg::is_replica(req->from) || req->seq <= 0 || req->digest.empty()) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*req)) {
    bad_sig("STATE-REQUEST");
    return;
  }
  // A crashed replica does nothing that advances the protocol.
  if (byz_.crash) return;
  const auto snap = chk_.snaps.find(req->seq);
  if (snap == chk_.snaps.end() || snap->second.dig != req->digest) {
    event(std::format("cannot serve state for seq={} digest={}", req->seq, common::short_digest(req->digest)));
    return;
  }
  auto resp = std::make_shared<msg::StateResponse>();
  resp->epoch = set_epoch_;
  resp->seq = req->seq;
  resp->digest = snap->second.dig;
  resp->state = snap->second.state;
  resp->from = id_;
  resp->sig = sign_msg_bytes(resp->sign_bytes());
  ++stats_.states_served;
  event(std::format("serving state for checkpoint seq={} to {}", req->seq, req->from));
  auto env = std::make_shared<msg::Envelope>();
  env->kind = msg::Kind::kStateResponse;
  env->from = id_;
  env->state_response = resp;
  send(req->from, std::move(env));
}

void Node::handle_state_response(const msg::StateResponsePtr& resp) {
  if (!resp) return;
  if (resp->epoch != set_epoch_ || !msg::is_replica(resp->from) || resp->seq <= 0 || !valid_state(resp->state)) {
    ++stats_.rejected;
    return;
  }
  if (!keys::check(*resp)) {
    bad_sig("STATE-RESPONSE");
    return;
  }
  if (byz_.crash) return;
  if (resp->seq <= last_exec_) {
    cancel_state_transfer(resp->seq);
    return;  // somebody else's answer, or we caught up the ordinary way
  }
  // The state has to be the state the certificate vouched for. Verifying the
  // sender's signature says only who sent it.
  const auto [dig, cps] = matching_checkpoints(resp->seq);
  if (static_cast<int>(cps.size()) < msg::kQuorum || dig != resp->digest) {
    ++stats_.rejected;
    event(std::format("rejected STATE-RESPONSE seq={}: no certificate for digest {}", resp->seq,
                      common::short_digest(resp->digest)));
    return;
  }
  if (resp->state.digest() != resp->digest) {
    ++stats_.rejected;
    event(std::format("rejected STATE-RESPONSE seq={}: the state does not digest to {}", resp->seq,
                      common::short_digest(resp->digest)));
    return;
  }
  install_state(resp->seq, resp->digest, resp->state, resp->from);
}

// install_state adopts a checkpointed state wholesale and moves the execution
// point up to it.
void Node::install_state(int seq, const std::string& dig, const msg::State& st, const std::string& from) {
  // Prepare and re-digest the replacement before modifying any live tables.
  // State's vectors have value semantics, including all historical snapshots.
  if (!checkpointing() || seq <= last_exec_ || !valid_state(st) || st.digest() != dig) {
    ++stats_.rejected;
    return;
  }
  std::map<std::string, int> balances;
  for (std::size_t i = 0; i < st.clients.size(); ++i) {
    balances[st.clients[i]] = st.balances[i];
  }
  std::map<std::string, std::int64_t> last_ts;
  std::map<std::string, ExecResult> last_reply;
  for (const auto& r : st.replies) {
    last_ts[r.client] = r.timestamp;
    ExecResult res;
    res.client = r.client;
    res.timestamp = r.timestamp;
    res.result = r.result;
    res.balance = r.balance;
    last_reply[r.client] = res;
  }
  if (state_from_tables(balances, last_ts, last_reply).digest() != dig) {
    ++stats_.rejected;
    return;
  }
  balances_ = std::move(balances);
  last_ts_ = std::move(last_ts);
  last_reply_ = std::move(last_reply);
  applied_.clear();
  last_exec_ = seq;
  seq_counter_ = std::max(seq_counter_, seq);
  while (!chk_.fetching.empty() && chk_.fetching.begin()->first <= seq)
    cancel_state_transfer(chk_.fetching.begin()->first);
  // Everything at or below the new execution point is covered by the state,
  // whatever this replica's own log says about it. Instances it does hold are
  // marked executed; ones it never saw simply do not exist here, which is what
  // PrintStatus will show — the checkpoint moves the state, it cannot invent a
  // log the replica never received.
  for (auto& [s, inst] : log_) {
    if (s <= seq && inst.status < Status::kE) inst.status = Status::kE;
  }
  // A pending request the transferred state has already executed must leave the
  // pending set, or its view-change timer runs for a request that can never
  // complete here.
  const std::vector<std::string> order = pending_order_;
  for (const auto& d : order) {
    const auto p = pending_.find(d);
    if (p == pending_.end()) continue;
    const auto ts = last_ts_.find(p->second->client);
    if (ts != last_ts_.end() && p->second->timestamp <= ts->second) remove_pending(d);
  }
  // Remember the state we just installed as our own checkpoint at seq, so that
  // we can serve it on in turn and so that our own VIEW-CHANGE can carry it as
  // min-s.
  chk_.snaps[seq] = Snapshot{st, dig};
  auto cp = std::make_shared<msg::Checkpoint>();
  cp->epoch = set_epoch_;
  cp->seq = seq;
  cp->digest = dig;
  cp->from = id_;
  cp->sig = sign_msg_bytes(cp->sign_bytes());
  chk_.own[seq] = cp;
  record_checkpoint(cp);
  ++stats_.state_transfers;
  const std::string line =
      std::format("installed the state of checkpoint seq={} digest={} from {}", seq, common::short_digest(dig), from);
  chk_.transfers.push_back(line);
  event(line);
  review_checkpoint(seq);
  try_execute();
  stop_timer();
  arm_timer();
}

// ---------------------------------------------------------------------------
// The view-change side
// ---------------------------------------------------------------------------

// valid_checkpoint_cert checks that c really is 2f+1 distinct, correctly signed
// CHECKPOINTs for (seq, digest).
bool Node::valid_checkpoint_cert(int seq, const std::string& digest, const std::vector<msg::CheckpointPtr>& c) {
  if (seq == 0) return digest.empty() && c.empty();
  if (seq < 0 || digest.empty() || static_cast<int>(c.size()) < msg::kQuorum) {
    ++stats_.rejected;
    event(std::format("rejected checkpoint certificate for seq={}: only {} checkpoints", seq, c.size()));
    return false;
  }
  std::set<std::string> seen;
  for (const auto& cp : c) {
    if (!cp || cp->epoch != set_epoch_) {
      ++stats_.stale_epoch;
      return false;
    }
    if (cp->seq != seq || cp->digest != digest || !msg::is_replica(cp->from) || seen.count(cp->from) != 0) {
      ++stats_.rejected;
      return false;
    }
    if (!keys::check(*cp)) {
      bad_sig("CHECKPOINT inside a certificate");
      return false;
    }
    seen.insert(cp->from);
  }
  return true;
}

// adopt_cert records the checkpoints of a certificate that arrived inside a
// VIEW-CHANGE or a NEW-VIEW. This is how a replica that is behind learns,
// during a view change, that there is a state it should be fetching.
void Node::adopt_cert(int seq, const std::vector<msg::CheckpointPtr>& c) {
  if (chk_.period <= 0 || seq <= 0 || c.empty()) return;
  for (const auto& cp : c) record_checkpoint(cp);
  review_checkpoint(seq);
}

// min_s_of is a new view's min-s: the highest stable checkpoint proved by any
// view-change message in v.
int Node::min_s_of(const std::vector<msg::ViewChangePtr>& v) {
  int min_s = 0;
  for (const auto& vc : v)
    if (vc && vc->min_s > min_s) min_s = vc->min_s;
  return min_s;
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

msg::CheckpointReport Node::checkpoint_report() const {
  msg::CheckpointReport rep;
  rep.last_exec = last_exec_;
  rep.period = chk_.period;
  rep.stable_seq = chk_.stable_seq;
  rep.stable_digest = common::short_digest(chk_.stable_dig);
  rep.transfers = chk_.transfers;
  for (const auto& [s, held] : chk_.msgs) {
    const auto [dig, cps] = matching_checkpoints(s);
    msg::CheckpointDump d;
    d.seq = s;
    d.matching = static_cast<int>(cps.size());
    d.total = static_cast<int>(held.size());
    d.stable = static_cast<int>(cps.size()) >= msg::kQuorum;
    const auto own = chk_.own.find(s);
    if (own != chk_.own.end()) d.digest = common::short_digest(own->second->digest);
    for (const auto& cp : cps) d.signers.push_back(cp->from);
    rep.points.push_back(std::move(d));
  }
  return rep;
}

}  // namespace node
