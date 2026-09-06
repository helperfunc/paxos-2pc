// Every message that travels between replicas and clients, the canonical
// encoding used for signing, and the binary wire codec.
//
// Messages are immutable once built: they are handed around as
// shared_ptr<const T>, which lets the in-memory transport pass the very same
// object to seven replica loops without copying and without a data race.
#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "common/codec.hpp"

namespace msg {

// System parameters. f = 2 so n = 3f+1 = 7 and a quorum is 2f+1 = 5.
inline constexpr int kF = 2;
inline constexpr int kN = 3 * kF + 1;          // 7 replicas
inline constexpr int kQuorum = 2 * kF + 1;     // 5 matching messages
inline constexpr int kWeakQuorum = kF + 1;     // 3 matching replies
inline constexpr int kNumClients = 10;
inline constexpr int kStartingBalance = 10;

// node_ids returns n1..n7 in order.
const std::vector<std::string>& node_ids();
// client_ids returns A..J in order.
const std::vector<std::string>& client_ids();

// The transport address name of the single process that hosts all ten clients.
inline constexpr const char* kClientEndpoint = "client";

// leader_of returns the replica that leads view v: n((v-1) mod N + 1).
std::string leader_of(int view);

using Sig = std::vector<std::uint8_t>;

// ---------------------------------------------------------------------------
// Client request
// ---------------------------------------------------------------------------

enum class ReqType : std::int32_t {
  kTransfer = 1,  // move Amount units from sender to receiver
  kRead = 2,      // return the balance of sender
  kNoOp = 3,      // the null request a new leader uses to fill sequence gaps
};

struct Request {
  // epoch is the flush epoch of the test set this message belongs to. Every
  // signed body carries it and every receiver checks it, so a message that was
  // still in flight when the driver flushed cannot be acted on by the set that
  // is starting. See README section 9.
  int epoch = 0;
  std::string client;
  ReqType type = ReqType::kTransfer;
  std::string sender;
  std::string receiver;
  int amount = 0;
  std::int64_t timestamp = 0;
  Sig sig;

  // digest is derived, not transmitted: seal() recomputes it after every
  // construction and every decode. Caching it matters because it is the key of
  // several maps on the hot path.
  std::string digest;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return client; }
  // seal recomputes the digest from the current field values.
  void seal();
  // str renders the request the way the test file writes it.
  std::string str() const;
};
using RequestPtr = std::shared_ptr<const Request>;

// no_op_request builds the null request used to fill a gap at a sequence
// number. It carries no epoch: it is never signed by a client and never
// travels on its own, only inside a pre-prepare that carries one.
RequestPtr no_op_request();

// ---------------------------------------------------------------------------
// Ordering messages
// ---------------------------------------------------------------------------

struct PrePrepare {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  RequestPtr req;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using PrePreparePtr = std::shared_ptr<const PrePrepare>;

struct Prepare {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using PreparePtr = std::shared_ptr<const Prepare>;

// PrepareCert carries 2f+1 matching prepares back to every replica. The
// originating pre-prepare travels with it so a replica that missed the
// pre-prepare can still adopt the request.
struct PrepareCert {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  PrePreparePtr pre_prep;
  std::vector<PreparePtr> prepares;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using PrepareCertPtr = std::shared_ptr<const PrepareCert>;

// FullPrepareCert is the optimistic fast path's certificate: it carries the
// prepares of *all* 3f+1 replicas rather than a quorum's 2f+1. A replica that
// verifies one commits directly, without the commit phase, because a request
// every correct replica has prepared cannot be lost by any later view change.
// The count is in the signed body so that a collector cannot re-label a plain
// quorum certificate as a full one.
struct FullPrepareCert {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  PrePreparePtr pre_prep;
  std::vector<PreparePtr> prepares;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using FullPrepareCertPtr = std::shared_ptr<const FullPrepareCert>;

struct Commit {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using CommitPtr = std::shared_ptr<const Commit>;

struct CommitCert {
  int epoch = 0;
  int view = 0;
  int seq = 0;
  std::string digest;
  std::vector<CommitPtr> commits;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using CommitCertPtr = std::shared_ptr<const CommitCert>;

struct Reply {
  int epoch = 0;
  int view = 0;
  std::int64_t timestamp = 0;
  std::string client;
  std::string from;
  std::string result;
  int balance = 0;
  bool read_only = false;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
  // outcome is the part of a reply the client compares across replicas.
  std::string outcome() const;
};
using ReplyPtr = std::shared_ptr<const Reply>;

// ---------------------------------------------------------------------------
// Checkpointing
// ---------------------------------------------------------------------------

// ClientState is one client's entry in the checkpointed last-reply table: the
// highest timestamp the replica has executed for that client and the reply it
// produced. Carrying it in the checkpoint is what lets a replica that installs
// somebody else's state keep the exactly-once guarantee afterwards.
struct ClientState {
  std::string client;
  std::int64_t timestamp = 0;
  std::string result;
  int balance = 0;
};

// State is the part of a replica's state a checkpoint covers: the datastore and
// the per-client last-reply table. Both are in a canonical order, sorted by
// key, so two replicas that executed the same prefix of the same log produce
// the same bytes.
struct State {
  std::vector<std::string> clients;
  std::vector<int> balances;
  std::vector<ClientState> replies;

  // encode_into appends the canonical encoding. It is the input to the
  // checkpoint digest.
  void encode_into(common::SignEnc& e) const;
  // digest is the state digest d that a CHECKPOINT message carries.
  std::string digest() const;
};

// Checkpoint is the decentralised CHECKPOINT(n, d, i) message: replica i has
// executed every request up to sequence number n and its state then digested to
// d. No leader is involved.
struct Checkpoint {
  int epoch = 0;
  int seq = 0;
  std::string digest;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using CheckpointPtr = std::shared_ptr<const Checkpoint>;

// StateRequest asks a peer for the state it checkpointed at (seq, digest).
struct StateRequest {
  int epoch = 0;
  int seq = 0;
  std::string digest;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using StateRequestPtr = std::shared_ptr<const StateRequest>;

// StateResponse carries the checkpointed state back. The receiver re-digests
// state and compares it with the digest in the certificate it already holds, so
// a faulty peer cannot install anything: the signature says who sent it and the
// digest says whether it is the state a quorum agreed on.
struct StateResponse {
  int epoch = 0;
  int seq = 0;
  std::string digest;
  State state;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using StateResponsePtr = std::shared_ptr<const StateResponse>;

// ---------------------------------------------------------------------------
// View change messages
// ---------------------------------------------------------------------------

// Prepared is one entry of a view-change message's P set: a request the sending
// replica prepared, together with the proof.
struct Prepared {
  int seq = 0;
  int view = 0;
  std::string digest;
  PrePreparePtr pre_prep;
  std::vector<PreparePtr> prepares;
};

// ViewChange asks to move to new_view. min_s is the sequence number of the
// sender's latest stable checkpoint, c is the certificate that proves it (2f+1
// matching CHECKPOINT messages), and p holds only what the sender prepared
// *above* min_s -- everything at or below it is covered by the checkpoint.
// min_s is 0 and c empty when the sender has no stable checkpoint yet, which is
// every set of every supplied file unless --checkpoint-period switched
// checkpointing on.
struct ViewChange {
  int epoch = 0;
  int new_view = 0;
  int min_s = 0;
  std::string min_s_digest;
  std::vector<CheckpointPtr> c;
  std::vector<Prepared> p;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using ViewChangePtr = std::shared_ptr<const ViewChange>;

// NewView installs a view. v is the set of view-change messages that justify
// it and o the pre-prepares that must be re-proposed in the new view.
struct NewView {
  int epoch = 0;
  int view = 0;
  std::vector<ViewChangePtr> v;
  std::vector<PrePreparePtr> o;
  std::string from;
  Sig sig;

  std::vector<std::uint8_t> sign_bytes() const;
  const std::string& signer() const { return from; }
};
using NewViewPtr = std::shared_ptr<const NewView>;

// ---------------------------------------------------------------------------
// Envelope
// ---------------------------------------------------------------------------

enum class Kind : std::uint8_t {
  kNone = 0,
  kRequest = 1,
  kReadRequest,
  kPrePrepare,
  kPrepare,
  kPrepareCert,
  kCommit,
  kCommitCert,
  kReply,
  kViewChange,
  kNewView,
  kCheckpoint,
  kStateRequest,
  kStateResponse,
  kFullPrepareCert,
};

std::string kind_name(Kind k);

// Envelope is the single wire type. Exactly one payload pointer is set.
struct Envelope {
  Kind kind = Kind::kNone;
  std::string from;
  RequestPtr request;
  PrePreparePtr pre_prepare;
  PreparePtr prepare;
  PrepareCertPtr prepare_cert;
  CommitPtr commit;
  CommitCertPtr commit_cert;
  ReplyPtr reply;
  ViewChangePtr view_change;
  NewViewPtr new_view;
  CheckpointPtr checkpoint;
  StateRequestPtr state_request;
  StateResponsePtr state_response;
  FullPrepareCertPtr full_prepare_cert;
};
using EnvelopePtr = std::shared_ptr<const Envelope>;

// ---------------------------------------------------------------------------
// Wire codec
// ---------------------------------------------------------------------------

void encode(common::Writer& w, const Envelope& e);
common::Result<Envelope> decode_envelope(common::Reader& r);

// Encoders for the individual messages, exposed for the round-trip tests.
void encode(common::Writer& w, const Request& m);
void encode(common::Writer& w, const PrePrepare& m);
void encode(common::Writer& w, const Prepare& m);
void encode(common::Writer& w, const PrepareCert& m);
void encode(common::Writer& w, const Commit& m);
void encode(common::Writer& w, const CommitCert& m);
void encode(common::Writer& w, const Reply& m);
void encode(common::Writer& w, const ViewChange& m);
void encode(common::Writer& w, const NewView& m);
void encode(common::Writer& w, const Checkpoint& m);
void encode(common::Writer& w, const StateRequest& m);
void encode(common::Writer& w, const StateResponse& m);
void encode(common::Writer& w, const FullPrepareCert& m);

common::Result<Request> decode_request(common::Reader& r);
common::Result<PrePrepare> decode_pre_prepare(common::Reader& r);
common::Result<Prepare> decode_prepare(common::Reader& r);
common::Result<PrepareCert> decode_prepare_cert(common::Reader& r);
common::Result<Commit> decode_commit(common::Reader& r);
common::Result<CommitCert> decode_commit_cert(common::Reader& r);
common::Result<Reply> decode_reply(common::Reader& r);
common::Result<ViewChange> decode_view_change(common::Reader& r);
common::Result<NewView> decode_new_view(common::Reader& r);
common::Result<Checkpoint> decode_checkpoint(common::Reader& r);
common::Result<StateRequest> decode_state_request(common::Reader& r);
common::Result<StateResponse> decode_state_response(common::Reader& r);
common::Result<FullPrepareCert> decode_full_prepare_cert(common::Reader& r);

}  // namespace msg
