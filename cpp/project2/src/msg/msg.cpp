#include "msg/msg.hpp"

#include <format>

#include "common/hash.hpp"

namespace msg {

const std::vector<std::string>& node_ids() {
  static const std::vector<std::string> ids = [] {
    std::vector<std::string> v;
    v.reserve(static_cast<std::size_t>(kN));
    for (int i = 1; i <= kN; ++i) v.push_back(std::format("n{}", i));
    return v;
  }();
  return ids;
}

const std::vector<std::string>& client_ids() {
  static const std::vector<std::string> ids = [] {
    std::vector<std::string> v;
    v.reserve(static_cast<std::size_t>(kNumClients));
    for (int i = 0; i < kNumClients; ++i) v.push_back(std::string(1, static_cast<char>('A' + i)));
    return v;
  }();
  return ids;
}

int party_index(const std::string& id) {
  const auto& ids = node_ids();
  for (std::size_t i = 0; i < ids.size(); ++i)
    if (ids[i] == id) return static_cast<int>(i) + 1;
  return 0;
}

namespace {

std::vector<std::uint8_t> statement(const char* kind, int epoch, int view, int seq, const std::string& digest) {
  common::SignEnc e;
  e.s(kind);
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  const auto h = common::hash32(e.data());
  return std::vector<std::uint8_t>(h.begin(), h.end());
}

}  // namespace

std::vector<std::uint8_t> prepared_statement(int epoch, int view, int seq, const std::string& digest) {
  return statement("PREPARED", epoch, view, seq, digest);
}

std::vector<std::uint8_t> all_prepared_statement(int epoch, int view, int seq, const std::string& digest) {
  return statement("ALL-PREPARED", epoch, view, seq, digest);
}

std::vector<std::uint8_t> committed_statement(int epoch, int view, int seq, const std::string& digest) {
  return statement("COMMITTED", epoch, view, seq, digest);
}

std::string leader_of(int view) {
  if (view < 1) view = 1;
  return std::format("n{}", (view - 1) % kN + 1);
}

std::string kind_name(Kind k) {
  switch (k) {
    case Kind::kRequest: return "REQUEST";
    case Kind::kReadRequest: return "READ-REQUEST";
    case Kind::kPrePrepare: return "PRE-PREPARE";
    case Kind::kPrepare: return "PREPARE";
    case Kind::kPrepareCert: return "PREPARE-CERT";
    case Kind::kCommit: return "COMMIT";
    case Kind::kCommitCert: return "COMMIT-CERT";
    case Kind::kReply: return "REPLY";
    case Kind::kViewChange: return "VIEW-CHANGE";
    case Kind::kNewView: return "NEW-VIEW";
    case Kind::kCheckpoint: return "CHECKPOINT";
    case Kind::kStateRequest: return "STATE-REQUEST";
    case Kind::kStateResponse: return "STATE-RESPONSE";
    case Kind::kFullPrepareCert: return "FULL-PREPARE-CERT";
    case Kind::kNone: break;
  }
  return "UNKNOWN";
}

// ---------------------------------------------------------------------------
// Canonical encodings (what a signature covers)
// ---------------------------------------------------------------------------

std::vector<std::uint8_t> Request::sign_bytes() const {
  common::SignEnc e;
  e.s("REQUEST");
  e.i(epoch);
  e.s(client);
  e.i(static_cast<std::int64_t>(type));
  e.s(sender);
  e.s(receiver);
  e.i(static_cast<std::int64_t>(amount));
  e.i(timestamp);
  return e.take();
}

void Request::seal() { digest = common::digest_hex(sign_bytes()); }

std::string checking_key(const std::string& account) { return account + ":checking"; }
std::string savings_key(const std::string& account) { return account + ":savings"; }

bool is_read_only(ReqType t) { return t == ReqType::kRead || t == ReqType::kBalance; }

bool is_small_bank(ReqType t) { return t >= ReqType::kBalance && t <= ReqType::kWriteCheck; }

std::string Request::str() const {
  switch (type) {
    case ReqType::kTransfer: return std::format("({}, {}, {})", sender, receiver, amount);
    case ReqType::kRead: return std::format("({})", sender);
    case ReqType::kBalance: return std::format("Balance({})", sender);
    case ReqType::kDepositChecking: return std::format("DepositChecking({}, {})", sender, amount);
    case ReqType::kTransactSavings: return std::format("TransactSavings({}, {})", sender, amount);
    case ReqType::kAmalgamate: return std::format("Amalgamate({}, {})", sender, receiver);
    case ReqType::kSendPayment: return std::format("SendPayment({}, {}, {})", sender, receiver, amount);
    case ReqType::kWriteCheck: return std::format("WriteCheck({}, {})", sender, amount);
    case ReqType::kNoOp: break;
  }
  return "<no-op>";
}

RequestPtr no_op_request() {
  auto r = std::make_shared<Request>();
  r->type = ReqType::kNoOp;
  r->timestamp = 0;
  r->seal();
  return r;
}

std::vector<std::uint8_t> PrePrepare::sign_bytes() const {
  common::SignEnc e;
  e.s("PRE-PREPARE");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  return e.take();
}

std::vector<std::uint8_t> Prepare::sign_bytes() const {
  common::SignEnc e;
  e.s("PREPARE");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  return e.take();
}

std::vector<std::uint8_t> PrepareCert::sign_bytes() const {
  common::SignEnc e;
  e.s("PREPARE-CERT");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  e.i(static_cast<std::int64_t>(prepares.size()));
  return e.take();
}

std::vector<std::uint8_t> FullPrepareCert::sign_bytes() const {
  common::SignEnc e;
  e.s("FULL-PREPARE-CERT");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  e.i(static_cast<std::int64_t>(prepares.size()));
  return e.take();
}

std::vector<std::uint8_t> Commit::sign_bytes() const {
  common::SignEnc e;
  e.s("COMMIT");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  return e.take();
}

std::vector<std::uint8_t> CommitCert::sign_bytes() const {
  common::SignEnc e;
  e.s("COMMIT-CERT");
  e.i(epoch);
  e.i(view);
  e.i(seq);
  e.s(digest);
  e.s(from);
  e.i(static_cast<std::int64_t>(commits.size()));
  return e.take();
}

std::vector<std::uint8_t> Reply::sign_bytes() const {
  common::SignEnc e;
  e.s("REPLY");
  e.i(epoch);
  e.i(view);
  e.i(timestamp);
  e.s(client);
  e.s(from);
  e.s(result);
  e.i(static_cast<std::int64_t>(balance));
  e.i(read_only ? 1 : 0);
  return e.take();
}

std::string Reply::outcome() const { return std::format("{}|{}", result, balance); }

void State::encode_into(common::SignEnc& e) const {
  e.s("STATE");
  e.i(static_cast<std::int64_t>(clients.size()));
  for (std::size_t i = 0; i < clients.size(); ++i) {
    e.s(clients[i]);
    e.i(i < balances.size() ? balances[i] : 0);
  }
  e.i(static_cast<std::int64_t>(replies.size()));
  for (const auto& r : replies) {
    e.s(r.client);
    e.i(r.timestamp);
    e.s(r.result);
    e.i(r.balance);
  }
}

std::string State::digest() const {
  common::SignEnc e;
  encode_into(e);
  return common::digest_hex(e.data());
}

std::vector<std::uint8_t> Checkpoint::sign_bytes() const {
  common::SignEnc e;
  e.s("CHECKPOINT");
  e.i(epoch);
  e.i(seq);
  e.s(digest);
  e.s(from);
  return e.take();
}

std::vector<std::uint8_t> StateRequest::sign_bytes() const {
  common::SignEnc e;
  e.s("STATE-REQUEST");
  e.i(epoch);
  e.i(seq);
  e.s(digest);
  e.s(from);
  return e.take();
}

std::vector<std::uint8_t> StateResponse::sign_bytes() const {
  common::SignEnc e;
  e.s("STATE-RESPONSE");
  e.i(epoch);
  e.i(seq);
  e.s(digest);
  e.s(from);
  state.encode_into(e);
  return e.take();
}

std::vector<std::uint8_t> ViewChange::sign_bytes() const {
  common::SignEnc e;
  e.s("VIEW-CHANGE");
  e.i(epoch);
  e.i(new_view);
  e.i(min_s);
  e.s(min_s_digest);
  e.s(from);
  e.i(static_cast<std::int64_t>(c.size()));
  for (const auto& x : c) e.s(x ? x->from : std::string{});
  e.i(static_cast<std::int64_t>(p.size()));
  for (const auto& x : p) {
    e.i(x.seq);
    e.i(x.view);
    e.s(x.digest);
  }
  e.i(static_cast<std::int64_t>(fast_p.size()));
  for (const auto& x : fast_p) {
    if (!x.vote || !x.pre_prep) { e.i(0); continue; }
    e.i(1);
    e.b(x.vote->sign_bytes());
    e.b(x.pre_prep->sign_bytes());
  }
  return e.take();
}

std::vector<std::uint8_t> NewView::sign_bytes() const {
  common::SignEnc e;
  e.s("NEW-VIEW");
  e.i(epoch);
  e.i(view);
  e.s(from);
  e.i(static_cast<std::int64_t>(v.size()));
  for (const auto& x : v) {
    e.s(x ? x->from : std::string{});
    e.i(x ? x->new_view : 0);
  }
  e.i(static_cast<std::int64_t>(o.size()));
  for (const auto& x : o) {
    e.i(x ? x->view : 0);
    e.i(x ? x->seq : 0);
    e.s(x ? x->digest : std::string{});
  }
  return e.take();
}

// ---------------------------------------------------------------------------
// Wire codec
// ---------------------------------------------------------------------------

namespace {

template <class T>
void encode_ptr(common::Writer& w, const std::shared_ptr<const T>& p, void (*enc)(common::Writer&, const T&)) {
  if (!p) {
    w.boolean(false);
    return;
  }
  w.boolean(true);
  enc(w, *p);
}

template <class T, class F>
std::shared_ptr<const T> decode_ptr(common::Reader& r, F dec) {
  if (!r.boolean()) return nullptr;
  auto v = dec(r);
  if (!v) {
    r.fail();
    return nullptr;
  }
  return std::make_shared<const T>(std::move(*v));
}

template <class T, class F>
std::vector<std::shared_ptr<const T>> decode_vec(common::Reader& r, F dec) {
  const std::size_t n = r.count();
  std::vector<std::shared_ptr<const T>> out;
  out.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) {
    auto v = dec(r);
    if (!v) {
      r.fail();
      break;
    }
    out.push_back(std::make_shared<const T>(std::move(*v)));
  }
  return out;
}

}  // namespace

namespace {

// A threshold signature share on the wire: the three big integers as unsigned
// big-endian byte strings, behind a presence flag.
void encode_share(common::Writer& w, const tsig::SharePtr& sh) {
  if (!sh) {
    w.boolean(false);
    return;
  }
  w.boolean(true);
  w.i32(sh->index);
  w.bytes(sh->xi.bytes());
  w.bytes(sh->z.bytes());
  w.bytes(sh->c.bytes());
}

tsig::SharePtr decode_share(common::Reader& r) {
  if (!r.boolean()) return nullptr;
  auto sh = std::make_shared<tsig::Share>();
  sh->index = r.i32();
  sh->xi = tsig::Int::from_bytes(r.bytes());
  sh->z = tsig::Int::from_bytes(r.bytes());
  sh->c = tsig::Int::from_bytes(r.bytes());
  if (!r.ok()) return nullptr;
  return sh;
}

}  // namespace

void encode(common::Writer& w, const Request& m) {
  w.i32(m.epoch);
  w.str(m.client);
  w.i32(static_cast<std::int32_t>(m.type));
  w.str(m.sender);
  w.str(m.receiver);
  w.i32(m.amount);
  w.i64(m.timestamp);
  w.bytes(m.sig);
}

common::Result<Request> decode_request(common::Reader& r) {
  Request m;
  m.epoch = r.i32();
  m.client = r.str();
  m.type = static_cast<ReqType>(r.i32());
  m.sender = r.str();
  m.receiver = r.str();
  m.amount = r.i32();
  m.timestamp = r.i64();
  m.sig = r.bytes();
  if (r.ok()) m.seal();
  return common::finish(r, "REQUEST", std::move(m));
}

void encode(common::Writer& w, const PrePrepare& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  encode_ptr<Request>(w, m.req, &encode);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<PrePrepare> decode_pre_prepare(common::Reader& r) {
  PrePrepare m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.req = decode_ptr<Request>(r, &decode_request);
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "PRE-PREPARE", std::move(m));
}

void encode(common::Writer& w, const Prepare& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  w.str(m.from);
  w.bytes(m.sig);
  encode_share(w, m.q_share);
  encode_share(w, m.f_share);
}

common::Result<Prepare> decode_prepare(common::Reader& r) {
  Prepare m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.from = r.str();
  m.sig = r.bytes();
  m.q_share = decode_share(r);
  m.f_share = decode_share(r);
  return common::finish(r, "PREPARE", std::move(m));
}

void encode(common::Writer& w, const PrepareCert& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  w.count(m.prepares.size());
  for (const auto& p : m.prepares) encode(w, *p);
  w.bytes(m.thresh_sig);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<PrepareCert> decode_prepare_cert(common::Reader& r) {
  PrepareCert m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.prepares = decode_vec<Prepare>(r, &decode_prepare);
  m.thresh_sig = r.bytes();
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "PREPARE-CERT", std::move(m));
}

void encode(common::Writer& w, const FullPrepareCert& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  w.count(m.prepares.size());
  for (const auto& p : m.prepares) encode(w, *p);
  w.bytes(m.thresh_sig);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<FullPrepareCert> decode_full_prepare_cert(common::Reader& r) {
  FullPrepareCert m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.prepares = decode_vec<Prepare>(r, &decode_prepare);
  m.thresh_sig = r.bytes();
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "FULL-PREPARE-CERT", std::move(m));
}

void encode(common::Writer& w, const Commit& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  w.str(m.from);
  w.bytes(m.sig);
  encode_share(w, m.q_share);
}

common::Result<Commit> decode_commit(common::Reader& r) {
  Commit m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.from = r.str();
  m.sig = r.bytes();
  m.q_share = decode_share(r);
  return common::finish(r, "COMMIT", std::move(m));
}

void encode(common::Writer& w, const CommitCert& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i32(m.seq);
  w.str(m.digest);
  w.count(m.commits.size());
  for (const auto& c : m.commits) encode(w, *c);
  w.bytes(m.thresh_sig);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<CommitCert> decode_commit_cert(common::Reader& r) {
  CommitCert m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.commits = decode_vec<Commit>(r, &decode_commit);
  m.thresh_sig = r.bytes();
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "COMMIT-CERT", std::move(m));
}

void encode(common::Writer& w, const Reply& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.i64(m.timestamp);
  w.str(m.client);
  w.str(m.from);
  w.str(m.result);
  w.i32(m.balance);
  w.boolean(m.read_only);
  w.bytes(m.sig);
}

common::Result<Reply> decode_reply(common::Reader& r) {
  Reply m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.timestamp = r.i64();
  m.client = r.str();
  m.from = r.str();
  m.result = r.str();
  m.balance = r.i32();
  m.read_only = r.boolean();
  m.sig = r.bytes();
  return common::finish(r, "REPLY", std::move(m));
}

void encode(common::Writer& w, const Checkpoint& m) {
  w.i32(m.epoch);
  w.i32(m.seq);
  w.str(m.digest);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<Checkpoint> decode_checkpoint(common::Reader& r) {
  Checkpoint m;
  m.epoch = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "CHECKPOINT", std::move(m));
}

void encode(common::Writer& w, const StateRequest& m) {
  w.i32(m.epoch);
  w.i32(m.seq);
  w.str(m.digest);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<StateRequest> decode_state_request(common::Reader& r) {
  StateRequest m;
  m.epoch = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "STATE-REQUEST", std::move(m));
}

namespace {

void encode_state(common::Writer& w, const State& s) {
  w.count(s.clients.size());
  for (const auto& c : s.clients) w.str(c);
  w.count(s.balances.size());
  for (int b : s.balances) w.i32(b);
  w.count(s.replies.size());
  for (const auto& r : s.replies) {
    w.str(r.client);
    w.i64(r.timestamp);
    w.str(r.result);
    w.i32(r.balance);
  }
}

State decode_state(common::Reader& r) {
  State s;
  std::size_t n = r.count();
  s.clients.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) s.clients.push_back(r.str());
  n = r.count();
  s.balances.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) s.balances.push_back(r.i32());
  n = r.count();
  s.replies.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) {
    ClientState c;
    c.client = r.str();
    c.timestamp = r.i64();
    c.result = r.str();
    c.balance = r.i32();
    s.replies.push_back(std::move(c));
  }
  return s;
}

}  // namespace

void encode(common::Writer& w, const StateResponse& m) {
  w.i32(m.epoch);
  w.i32(m.seq);
  w.str(m.digest);
  encode_state(w, m.state);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<StateResponse> decode_state_response(common::Reader& r) {
  StateResponse m;
  m.epoch = r.i32();
  m.seq = r.i32();
  m.digest = r.str();
  m.state = decode_state(r);
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "STATE-RESPONSE", std::move(m));
}

void encode(common::Writer& w, const ViewChange& m) {
  w.i32(m.epoch);
  w.i32(m.new_view);
  w.i32(m.min_s);
  w.str(m.min_s_digest);
  w.count(m.c.size());
  for (const auto& x : m.c) encode(w, *x);
  w.count(m.p.size());
  for (const auto& p : m.p) {
    w.i32(p.seq);
    w.i32(p.view);
    w.str(p.digest);
    encode_ptr<PrePrepare>(w, p.pre_prep, &encode);
    w.count(p.prepares.size());
    for (const auto& q : p.prepares) encode(w, *q);
    w.bytes(p.thresh_sig);
  }
  w.count(m.fast_p.size());
  for (const auto& p : m.fast_p) {
    encode_ptr<PrePrepare>(w, p.pre_prep, &encode);
    encode_ptr<Prepare>(w, p.vote, &encode);
  }
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<ViewChange> decode_view_change(common::Reader& r) {
  ViewChange m;
  m.epoch = r.i32();
  m.new_view = r.i32();
  m.min_s = r.i32();
  m.min_s_digest = r.str();
  m.c = decode_vec<Checkpoint>(r, &decode_checkpoint);
  const std::size_t n = r.count();
  m.p.reserve(n);
  for (std::size_t k = 0; k < n && r.ok(); ++k) {
    Prepared p;
    p.seq = r.i32();
    p.view = r.i32();
    p.digest = r.str();
    p.pre_prep = decode_ptr<PrePrepare>(r, &decode_pre_prepare);
    p.prepares = decode_vec<Prepare>(r, &decode_prepare);
    p.thresh_sig = r.bytes();
    m.p.push_back(std::move(p));
  }
  const std::size_t nf = r.count();
  m.fast_p.reserve(nf);
  for (std::size_t k = 0; k < nf && r.ok(); ++k) {
    FastPrepared p;
    p.pre_prep = decode_ptr<PrePrepare>(r, &decode_pre_prepare);
    p.vote = decode_ptr<Prepare>(r, &decode_prepare);
    m.fast_p.push_back(std::move(p));
  }
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "VIEW-CHANGE", std::move(m));
}

void encode(common::Writer& w, const NewView& m) {
  w.i32(m.epoch);
  w.i32(m.view);
  w.count(m.v.size());
  for (const auto& x : m.v) encode(w, *x);
  w.count(m.o.size());
  for (const auto& x : m.o) encode(w, *x);
  w.str(m.from);
  w.bytes(m.sig);
}

common::Result<NewView> decode_new_view(common::Reader& r) {
  NewView m;
  m.epoch = r.i32();
  m.view = r.i32();
  m.v = decode_vec<ViewChange>(r, &decode_view_change);
  m.o = decode_vec<PrePrepare>(r, &decode_pre_prepare);
  m.from = r.str();
  m.sig = r.bytes();
  return common::finish(r, "NEW-VIEW", std::move(m));
}

void encode(common::Writer& w, const Envelope& e) {
  w.u8(static_cast<std::uint8_t>(e.kind));
  w.str(e.from);
  switch (e.kind) {
    case Kind::kRequest:
    case Kind::kReadRequest: encode_ptr<Request>(w, e.request, &encode); break;
    case Kind::kPrePrepare: encode_ptr<PrePrepare>(w, e.pre_prepare, &encode); break;
    case Kind::kPrepare: encode_ptr<Prepare>(w, e.prepare, &encode); break;
    case Kind::kPrepareCert: encode_ptr<PrepareCert>(w, e.prepare_cert, &encode); break;
    case Kind::kCommit: encode_ptr<Commit>(w, e.commit, &encode); break;
    case Kind::kCommitCert: encode_ptr<CommitCert>(w, e.commit_cert, &encode); break;
    case Kind::kReply: encode_ptr<Reply>(w, e.reply, &encode); break;
    case Kind::kViewChange: encode_ptr<ViewChange>(w, e.view_change, &encode); break;
    case Kind::kNewView: encode_ptr<NewView>(w, e.new_view, &encode); break;
    case Kind::kCheckpoint: encode_ptr<Checkpoint>(w, e.checkpoint, &encode); break;
    case Kind::kStateRequest: encode_ptr<StateRequest>(w, e.state_request, &encode); break;
    case Kind::kStateResponse: encode_ptr<StateResponse>(w, e.state_response, &encode); break;
    case Kind::kFullPrepareCert: encode_ptr<FullPrepareCert>(w, e.full_prepare_cert, &encode); break;
    case Kind::kNone: break;
  }
}

common::Result<Envelope> decode_envelope(common::Reader& r) {
  Envelope e;
  const std::uint8_t tag = r.u8();
  if (tag > static_cast<std::uint8_t>(Kind::kFullPrepareCert)) r.fail();
  e.kind = static_cast<Kind>(tag);
  e.from = r.str();
  switch (e.kind) {
    case Kind::kRequest:
    case Kind::kReadRequest: e.request = decode_ptr<Request>(r, &decode_request); break;
    case Kind::kPrePrepare: e.pre_prepare = decode_ptr<PrePrepare>(r, &decode_pre_prepare); break;
    case Kind::kPrepare: e.prepare = decode_ptr<Prepare>(r, &decode_prepare); break;
    case Kind::kPrepareCert: e.prepare_cert = decode_ptr<PrepareCert>(r, &decode_prepare_cert); break;
    case Kind::kCommit: e.commit = decode_ptr<Commit>(r, &decode_commit); break;
    case Kind::kCommitCert: e.commit_cert = decode_ptr<CommitCert>(r, &decode_commit_cert); break;
    case Kind::kReply: e.reply = decode_ptr<Reply>(r, &decode_reply); break;
    case Kind::kViewChange: e.view_change = decode_ptr<ViewChange>(r, &decode_view_change); break;
    case Kind::kNewView: e.new_view = decode_ptr<NewView>(r, &decode_new_view); break;
    case Kind::kCheckpoint: e.checkpoint = decode_ptr<Checkpoint>(r, &decode_checkpoint); break;
    case Kind::kStateRequest: e.state_request = decode_ptr<StateRequest>(r, &decode_state_request); break;
    case Kind::kStateResponse: e.state_response = decode_ptr<StateResponse>(r, &decode_state_response); break;
    case Kind::kFullPrepareCert:
      e.full_prepare_cert = decode_ptr<FullPrepareCert>(r, &decode_full_prepare_cert);
      break;
    case Kind::kNone: break;
  }
  return common::finish(r, "ENVELOPE", std::move(e));
}

}  // namespace msg
