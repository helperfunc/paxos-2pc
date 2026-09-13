// Package msg defines every message that travels between replicas and clients,
// the canonical (deterministic) encoding used for signing, and the control
// messages that the test driver uses to configure and inspect replicas.
package msg

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"

	"pbftbank/internal/tsig"
)

// The threshold-signature access structure has to be the one this protocol
// runs: 2f+1 of 3f+1. internal/tsig cannot import this package -- the wire
// messages below carry its Share type -- so it declares the two numbers itself
// and these two lines fail to compile if they ever drift apart.
const (
	_ = uint(tsig.Parties - N)
	_ = uint(N - tsig.Parties)
	_ = uint(tsig.Threshold - Quorum)
	_ = uint(Quorum - tsig.Threshold)
)

// PartyIndex is the 1-based threshold-signature party number of a replica: n1
// is party 1. It returns 0 for anything that is not a replica.
func PartyIndex(id string) int {
	for i, n := range NodeIDs() {
		if n == id {
			return i + 1
		}
	}
	return 0
}

// IsReplica reports whether id belongs to the configured consensus group.
// A valid signature alone does not grant a client or another identity a vote.
func IsReplica(id string) bool { return PartyIndex(id) != 0 }

// PreparedStatement is what a PREPARE asserts, as a digest for the threshold
// signature to sign: this replica is prepared for (seq, digest) in (epoch,
// view). It deliberately does not name the signer -- every replica signs the
// identical statement, which is what lets 2f+1 shares of it combine into one
// signature.
func PreparedStatement(epoch, view, seq int, digest string) []byte {
	return statement("PREPARED", epoch, view, seq, digest)
}

// AllPreparedStatement is the statement the *n-of-n* key signs, and it is
// deliberately a different statement from PreparedStatement.
//
// Both keys are dealt over the same modulus and the same public exponent, and
// an RSA signature is the unique e'th root of the message in Q_N, so a genuine
// 2f+1 signature over PreparedStatement would be bit for bit the n-of-n
// signature over that same statement: a faulty collector holding a plain quorum
// of shares could present its combined signature as a FULL-PREPARE-CERTIFICATE
// and every replica would skip the commit phase on the strength of 2f+1 votes.
// Signing a distinct statement under the full key closes that, and costs
// nothing -- the two keys never have to agree on anything.
func AllPreparedStatement(epoch, view, seq int, digest string) []byte {
	return statement("ALL-PREPARED", epoch, view, seq, digest)
}

// CommittedStatement is the same for a COMMIT.
func CommittedStatement(epoch, view, seq int, digest string) []byte {
	return statement("COMMITTED", epoch, view, seq, digest)
}

func statement(kind string, epoch, view, seq int, digest string) []byte {
	e := &Enc{}
	e.S(kind)
	e.I(int64(epoch))
	e.I(int64(view))
	e.I(int64(seq))
	e.S(digest)
	h := sha256.Sum256(e.Bytes())
	return h[:]
}

// System parameters. f = 2 so n = 3f+1 = 7 and a quorum is 2f+1 = 5.
const (
	F          = 2
	N          = 3*F + 1 // 7 replicas
	Quorum     = 2*F + 1 // 5 matching messages
	WeakQuorum = F + 1   // 3 matching replies for a read-write request
	NumClients = 10
)

// NodeIDs returns n1..n7 in order.
func NodeIDs() []string {
	ids := make([]string, 0, N)
	for i := 1; i <= N; i++ {
		ids = append(ids, fmt.Sprintf("n%d", i))
	}
	return ids
}

// ClientIDs returns A..J in order.
func ClientIDs() []string {
	ids := make([]string, 0, NumClients)
	for i := 0; i < NumClients; i++ {
		ids = append(ids, string(rune('A'+i)))
	}
	return ids
}

// ClientEndpoint is the transport address name used for the (single) process
// that hosts all ten clients.
const ClientEndpoint = "client"

// LeaderOf returns the replica that leads view v: n((v-1) mod N + 1).
// View 1 is led by n1.
func LeaderOf(view int) string {
	if view < 1 {
		view = 1
	}
	return fmt.Sprintf("n%d", (view-1)%N+1)
}

// ---------------------------------------------------------------------------
// Canonical encoding
// ---------------------------------------------------------------------------

// Enc builds a deterministic byte string. Every field is length prefixed so
// that no two distinct field sequences can produce the same bytes.
type Enc struct{ b []byte }

// S appends a length-prefixed string.
func (e *Enc) S(s string) { e.I(int64(len(s))); e.b = append(e.b, s...) }

// I appends a big-endian 64 bit integer.
func (e *Enc) I(v int64) {
	var t [8]byte
	binary.BigEndian.PutUint64(t[:], uint64(v))
	e.b = append(e.b, t[:]...)
}

// B appends a length-prefixed byte slice.
func (e *Enc) B(b []byte) { e.I(int64(len(b))); e.b = append(e.b, b...) }

// Bytes returns the accumulated encoding.
func (e *Enc) Bytes() []byte { return e.b }

// Signable is implemented by every message that carries a signature.
type Signable interface {
	// SignBytes returns the canonical encoding of the message body, excluding
	// the signature field itself.
	SignBytes() []byte
	// Signer returns the identity whose key signed the message.
	Signer() string
}

func digestOf(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// Short abbreviates a digest for human readable output.
func Short(d string) string {
	if len(d) > 8 {
		return d[:8]
	}
	return d
}

// ---------------------------------------------------------------------------
// Client request
// ---------------------------------------------------------------------------

// ReqType distinguishes the operations the banking state machine understands.
type ReqType int

const (
	// OpTransfer moves Amount units from Sender to Receiver.
	OpTransfer ReqType = 1
	// OpRead returns the balance of Sender.
	OpRead ReqType = 2
	// OpNoOp is the null request the new leader uses to fill sequence gaps.
	OpNoOp ReqType = 3

	// The six SmallBank transaction types. Sender and Receiver name benchmark
	// accounts rather than the ten CSV clients, and every account has a
	// checking and a savings balance in the same datastore under the keys
	// CheckingKey and SavingsKey. See internal/bench.
	//
	// OpBalance is the only read-only one and takes the read-only path.
	OpBalance ReqType = 4
	// OpDepositChecking adds Amount to Sender's checking balance.
	OpDepositChecking ReqType = 5
	// OpTransactSavings adds Amount to Sender's savings balance, refusing to
	// overdraw it.
	OpTransactSavings ReqType = 6
	// OpAmalgamate moves everything Sender holds into Receiver's checking
	// balance and leaves Sender at zero.
	OpAmalgamate ReqType = 7
	// OpSendPayment moves Amount from Sender's checking balance to Receiver's,
	// if it is there.
	OpSendPayment ReqType = 8
	// OpWriteCheck takes Amount out of Sender's checking balance, with a one
	// unit penalty when it exceeds Sender's total holdings.
	OpWriteCheck ReqType = 9
)

// CheckingKey and SavingsKey are the datastore keys of a SmallBank account's
// two balances. They are ordinary keys in the same key-value store as the ten
// clients' balances, which is what makes the benchmark run through exactly the
// same consensus and execution path.
func CheckingKey(account string) string { return account + ":checking" }

// SavingsKey is the savings half of the same account.
func SavingsKey(account string) string { return account + ":savings" }

// IsReadOnly reports whether a request type takes the read-only fast path.
func (t ReqType) IsReadOnly() bool { return t == OpRead || t == OpBalance }

// IsSmallBank reports whether a request type belongs to the benchmark.
func (t ReqType) IsSmallBank() bool { return t >= OpBalance && t <= OpWriteCheck }

// Request is a signed client request.
//
// Epoch names the test set this message belongs to. It is the first field of
// every canonical encoding below, so it is covered by the signature and cannot
// be rewritten in flight; the driver hands one epoch to all seven replicas and
// to the client hub as part of the per-set flush, and a recipient drops
// anything carrying a different one. Without it a message that was still in an
// outbound queue, in a TCP frame or inside a delayed send when the previous set
// ended would be indistinguishable from a message of the set now running: the
// view is back at 1 and the clients' timestamps restart at 1, so the ordinary
// view and timestamp checks let it through.
type Request struct {
	Epoch     int
	Client    string
	Type      ReqType
	Sender    string
	Receiver  string
	Amount    int
	Timestamp int64
	Sig       []byte
}

// SignBytes implements Signable.
func (r *Request) SignBytes() []byte {
	e := &Enc{}
	e.S("REQUEST")
	e.I(int64(r.Epoch))
	e.S(r.Client)
	e.I(int64(r.Type))
	e.S(r.Sender)
	e.S(r.Receiver)
	e.I(int64(r.Amount))
	e.I(r.Timestamp)
	return e.Bytes()
}

// Signer implements Signable.
func (r *Request) Signer() string { return r.Client }

// Digest is the request identity used throughout the protocol.
func (r *Request) Digest() string { return digestOf(r.SignBytes()) }

// String renders the request the way the test file writes it.
func (r *Request) String() string {
	switch r.Type {
	case OpTransfer:
		return fmt.Sprintf("(%s, %s, %d)", r.Sender, r.Receiver, r.Amount)
	case OpRead:
		return fmt.Sprintf("(%s)", r.Sender)
	case OpBalance:
		return fmt.Sprintf("Balance(%s)", r.Sender)
	case OpDepositChecking:
		return fmt.Sprintf("DepositChecking(%s, %d)", r.Sender, r.Amount)
	case OpTransactSavings:
		return fmt.Sprintf("TransactSavings(%s, %d)", r.Sender, r.Amount)
	case OpAmalgamate:
		return fmt.Sprintf("Amalgamate(%s, %s)", r.Sender, r.Receiver)
	case OpSendPayment:
		return fmt.Sprintf("SendPayment(%s, %s, %d)", r.Sender, r.Receiver, r.Amount)
	case OpWriteCheck:
		return fmt.Sprintf("WriteCheck(%s, %d)", r.Sender, r.Amount)
	default:
		return "<no-op>"
	}
}

// NoOpRequest builds the null request used to fill a gap at a sequence number.
// It carries the epoch so that every replica of a set derives the same no-op
// digest and no set can inherit another's.
func NoOpRequest(epoch int) *Request {
	return &Request{Epoch: epoch, Client: "", Type: OpNoOp, Timestamp: 0}
}

// ---------------------------------------------------------------------------
// Ordering messages
// ---------------------------------------------------------------------------

// PrePrepare assigns sequence number Seq in view View to the request.
type PrePrepare struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	Req    *Request
	From   string
	Sig    []byte
}

// SignBytes implements Signable.
func (m *PrePrepare) SignBytes() []byte {
	e := &Enc{}
	e.S("PRE-PREPARE")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	return e.Bytes()
}

// Signer implements Signable.
func (m *PrePrepare) Signer() string { return m.From }

// Prepare is a backup's vote on a pre-prepare. In linear PBFT it is sent to
// the collector (the leader) only.
type Prepare struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	From   string
	Sig    []byte
	// With threshold signatures on, the vote is carried by these two shares
	// instead of by Sig: QShare of the 2f+1 key over PreparedStatement, which
	// the collector combines into a PREPARE-CERTIFICATE, and FShare of the
	// n-of-n key over AllPreparedStatement, which it can only combine if every
	// replica voted and which is therefore what a FULL-PREPARE-CERTIFICATE is
	// made of. Sig is nil then; the share's own correctness proof is what binds
	// it to From.
	QShare *tsig.Share
	FShare *tsig.Share
}

// SignBytes implements Signable.
func (m *Prepare) SignBytes() []byte {
	e := &Enc{}
	e.S("PREPARE")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	return e.Bytes()
}

// Signer implements Signable.
func (m *Prepare) Signer() string { return m.From }

// PrepareCert carries 2f+1 matching prepares back to every replica. The
// votes apply only to an independently accepted matching pre-prepare.
type PrepareCert struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	// Exactly one of these carries the proof. With threshold signatures off,
	// Prepares holds the 2f+1 individual votes and the certificate is O(n)
	// bytes; with them on, ThreshSig is one combined RSA signature over
	// PreparedStatement and the certificate is constant size.
	Prepares  []*Prepare
	ThreshSig []byte
	From      string
	Sig       []byte
}

// SignBytes implements Signable.
func (m *PrepareCert) SignBytes() []byte {
	e := &Enc{}
	e.S("PREPARE-CERT")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	e.I(int64(len(m.Prepares)))
	return e.Bytes()
}

// Signer implements Signable.
func (m *PrepareCert) Signer() string { return m.From }

// FullPrepareCert is the optimistic fast path's certificate: it carries the
// prepares of *all* 3f+1 replicas rather than a quorum's 2f+1. A replica that
// verifies one commits directly, without the commit phase, because a request
// every correct replica has prepared cannot be lost by any later view change.
// The count is in the signed body so that a collector cannot re-label a plain
// quorum certificate as a full one.
type FullPrepareCert struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	// The individual prepares of all 3f+1 replicas, or one signature under the
	// n-of-n threshold key over AllPreparedStatement -- which cannot be
	// produced at all unless every replica contributed a share, and so proves
	// the same thing in 256 bytes.
	Prepares  []*Prepare
	ThreshSig []byte
	From      string
	Sig       []byte
}

// SignBytes implements Signable.
func (m *FullPrepareCert) SignBytes() []byte {
	e := &Enc{}
	e.S("FULL-PREPARE-CERT")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	e.I(int64(len(m.Prepares)))
	return e.Bytes()
}

// Signer implements Signable.
func (m *FullPrepareCert) Signer() string { return m.From }

// Commit is a replica's vote that it became prepared.
type Commit struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	From   string
	Sig    []byte
	// QShare carries the vote when threshold signatures are on; see Prepare.
	QShare *tsig.Share
}

// SignBytes implements Signable.
func (m *Commit) SignBytes() []byte {
	e := &Enc{}
	e.S("COMMIT")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	return e.Bytes()
}

// Signer implements Signable.
func (m *Commit) Signer() string { return m.From }

// CommitCert carries 2f+1 matching commits back to every replica.
type CommitCert struct {
	Epoch  int
	View   int
	Seq    int
	Digest string
	// As in PrepareCert: the individual commits, or one combined signature over
	// CommittedStatement.
	Commits   []*Commit
	ThreshSig []byte
	From      string
	Sig       []byte
}

// SignBytes implements Signable.
func (m *CommitCert) SignBytes() []byte {
	e := &Enc{}
	e.S("COMMIT-CERT")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	e.I(int64(len(m.Commits)))
	return e.Bytes()
}

// Signer implements Signable.
func (m *CommitCert) Signer() string { return m.From }

// Reply is the replica's answer to a client.
type Reply struct {
	Epoch     int
	View      int
	Timestamp int64
	Client    string
	From      string
	Result    string
	Balance   int
	ReadOnly  bool
	Sig       []byte
}

// SignBytes implements Signable.
func (m *Reply) SignBytes() []byte {
	e := &Enc{}
	e.S("REPLY")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.I(m.Timestamp)
	e.S(m.Client)
	e.S(m.From)
	e.S(m.Result)
	e.I(int64(m.Balance))
	if m.ReadOnly {
		e.I(1)
	} else {
		e.I(0)
	}
	return e.Bytes()
}

// Signer implements Signable.
func (m *Reply) Signer() string { return m.From }

// Outcome is the part of a reply the client compares across replicas.
func (m *Reply) Outcome() string { return fmt.Sprintf("%s|%d", m.Result, m.Balance) }

// ---------------------------------------------------------------------------
// Checkpointing
// ---------------------------------------------------------------------------

// ClientState is one client's entry in the checkpointed last-reply table: the
// highest timestamp the replica has executed for that client and the reply it
// produced. Carrying it in the checkpoint is what lets a replica that installs
// somebody else's state keep the exactly-once guarantee afterwards.
type ClientState struct {
	Client    string
	Timestamp int64
	Result    string
	Balance   int
}

// State is the part of a replica's state a checkpoint covers: the datastore and
// the per-client last-reply table. Both slices are sorted by client so the
// encoding is canonical.
type State struct {
	Clients  []string
	Balances []int
	Replies  []ClientState
}

// EncodeInto appends the canonical encoding of the state. It is the input to
// the checkpoint digest, so two replicas that executed the same prefix of the
// same log produce the same bytes.
func (s *State) EncodeInto(e *Enc) {
	e.S("STATE")
	e.I(int64(len(s.Clients)))
	for i, c := range s.Clients {
		e.S(c)
		b := 0
		if i < len(s.Balances) {
			b = s.Balances[i]
		}
		e.I(int64(b))
	}
	e.I(int64(len(s.Replies)))
	for _, r := range s.Replies {
		e.S(r.Client)
		e.I(r.Timestamp)
		e.S(r.Result)
		e.I(int64(r.Balance))
	}
}

// Digest is the state digest d that a CHECKPOINT message carries.
func (s *State) Digest() string {
	e := &Enc{}
	s.EncodeInto(e)
	return digestOf(e.Bytes())
}

// Checkpoint is the decentralised CHECKPOINT(n, d, i) message: replica i has
// executed every request up to sequence number n and its state then digested
// to d. No leader is involved.
type Checkpoint struct {
	Epoch  int
	Seq    int
	Digest string
	From   string
	Sig    []byte
}

// SignBytes implements Signable.
func (m *Checkpoint) SignBytes() []byte {
	e := &Enc{}
	e.S("CHECKPOINT")
	e.I(int64(m.Epoch))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	return e.Bytes()
}

// Signer implements Signable.
func (m *Checkpoint) Signer() string { return m.From }

// StateRequest asks a peer for the state it checkpointed at (Seq, Digest).
type StateRequest struct {
	Epoch  int
	Seq    int
	Digest string
	From   string
	Sig    []byte
}

// SignBytes implements Signable.
func (m *StateRequest) SignBytes() []byte {
	e := &Enc{}
	e.S("STATE-REQUEST")
	e.I(int64(m.Epoch))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	return e.Bytes()
}

// Signer implements Signable.
func (m *StateRequest) Signer() string { return m.From }

// StateResponse carries the checkpointed state back. The receiver re-digests
// State and compares it with the digest in the certificate it already holds, so
// a faulty peer cannot install anything: the signature says who sent it and the
// digest says whether it is the state a quorum agreed on.
type StateResponse struct {
	Epoch  int
	Seq    int
	Digest string
	State  State
	From   string
	Sig    []byte
}

// SignBytes implements Signable.
func (m *StateResponse) SignBytes() []byte {
	e := &Enc{}
	e.S("STATE-RESPONSE")
	e.I(int64(m.Epoch))
	e.I(int64(m.Seq))
	e.S(m.Digest)
	e.S(m.From)
	m.State.EncodeInto(e)
	return e.Bytes()
}

// Signer implements Signable.
func (m *StateResponse) Signer() string { return m.From }

// ---------------------------------------------------------------------------
// View change messages
// ---------------------------------------------------------------------------

// Prepared is one entry of a view-change message's P set: a request that the
// sending replica prepared, together with the proof.
type Prepared struct {
	Seq      int
	View     int
	Digest   string
	PrePrep  *PrePrepare
	Prepares []*Prepare
	// ThreshSig is the combined signature that made this replica prepared when
	// threshold signatures are on, and stands in for Prepares.
	ThreshSig []byte
}

// FastPrepared is the sender's own last fast-path vote for a slot. It is
// evidence for optimistic recovery, not an ordinary prepared certificate.
type FastPrepared struct {
	PrePrep *PrePrepare
	Vote    *Prepare
}

// ViewChange asks to move to view NewView. MinS is the sequence number of the
// sender's latest stable checkpoint, C is the certificate that proves it
// (2f+1 matching CHECKPOINT messages), and P holds only what the sender
// prepared *above* MinS -- everything at or below it is covered by the
// checkpoint. MinS is 0 and C empty when the sender has no stable checkpoint
// yet, which is the case the whole of the supplied test file runs in at the
// default checkpoint period.
type ViewChange struct {
	Epoch     int
	NewView   int
	MinS      int
	MinSDigst string
	C         []*Checkpoint
	P         []*Prepared
	FastP     []*FastPrepared
	From      string
	Sig       []byte
}

// SignBytes implements Signable.
func (m *ViewChange) SignBytes() []byte {
	e := &Enc{}
	e.S("VIEW-CHANGE")
	e.I(int64(m.Epoch))
	e.I(int64(m.NewView))
	e.I(int64(m.MinS))
	e.S(m.MinSDigst)
	e.S(m.From)
	e.I(int64(len(m.C)))
	for _, c := range m.C {
		if c == nil {
			e.I(0)
			continue
		}
		e.I(1)
		e.S(c.From)
	}
	e.I(int64(len(m.P)))
	for _, p := range m.P {
		if p == nil {
			e.I(0)
			continue
		}
		e.I(1)
		e.I(int64(p.Seq))
		e.I(int64(p.View))
		e.S(p.Digest)
	}
	e.I(int64(len(m.FastP)))
	for _, p := range m.FastP {
		if p == nil || p.Vote == nil || p.PrePrep == nil {
			e.I(0)
			continue
		}
		e.I(1)
		e.B(p.Vote.SignBytes())
		e.B(p.PrePrep.SignBytes())
	}
	return e.Bytes()
}

// Signer implements Signable.
func (m *ViewChange) Signer() string { return m.From }

// NewView installs view View. V is the set of view-change messages that
// justify it and O the pre-prepares that must be re-proposed in the new view.
type NewView struct {
	Epoch int
	View  int
	V     []*ViewChange
	O     []*PrePrepare
	From  string
	Sig   []byte
}

// SignBytes implements Signable.
func (m *NewView) SignBytes() []byte {
	e := &Enc{}
	e.S("NEW-VIEW")
	e.I(int64(m.Epoch))
	e.I(int64(m.View))
	e.S(m.From)
	e.I(int64(len(m.V)))
	for _, v := range m.V {
		if v == nil {
			e.I(0)
			continue
		}
		e.I(1)
		e.S(v.From)
		e.I(int64(v.NewView))
	}
	e.I(int64(len(m.O)))
	for _, o := range m.O {
		if o == nil {
			e.I(0)
			continue
		}
		e.I(1)
		e.I(int64(o.View))
		e.I(int64(o.Seq))
		e.S(o.Digest)
	}
	return e.Bytes()
}

// Signer implements Signable.
func (m *NewView) Signer() string { return m.From }

// ---------------------------------------------------------------------------
// Envelope
// ---------------------------------------------------------------------------

// Kind tags the payload carried by an Envelope.
type Kind int

// The message kinds understood by a replica or client endpoint.
const (
	KindRequest Kind = iota + 1
	KindReadRequest
	KindPrePrepare
	KindPrepare
	KindPrepareCert
	KindCommit
	KindCommitCert
	KindReply
	KindViewChange
	KindNewView
	KindCheckpoint
	KindStateRequest
	KindStateResponse
	KindFullPrepareCert
)

// String names the kind for logging.
func (k Kind) String() string {
	switch k {
	case KindRequest:
		return "REQUEST"
	case KindReadRequest:
		return "READ-REQUEST"
	case KindPrePrepare:
		return "PRE-PREPARE"
	case KindPrepare:
		return "PREPARE"
	case KindPrepareCert:
		return "PREPARE-CERT"
	case KindCommit:
		return "COMMIT"
	case KindCommitCert:
		return "COMMIT-CERT"
	case KindReply:
		return "REPLY"
	case KindViewChange:
		return "VIEW-CHANGE"
	case KindNewView:
		return "NEW-VIEW"
	case KindCheckpoint:
		return "CHECKPOINT"
	case KindStateRequest:
		return "STATE-REQUEST"
	case KindStateResponse:
		return "STATE-RESPONSE"
	case KindFullPrepareCert:
		return "FULL-PREPARE-CERT"
	}
	return "UNKNOWN"
}

// Envelope is the single wire type. Exactly one payload pointer is set; using
// concrete fields instead of an interface keeps gob encoding trivial.
type Envelope struct {
	Kind        Kind
	From        string
	Request     *Request
	PrePrepare  *PrePrepare
	Prepare     *Prepare
	PrepareCert *PrepareCert
	Commit      *Commit
	CommitCert  *CommitCert
	Reply       *Reply
	ViewChange  *ViewChange
	NewView     *NewView

	Checkpoint      *Checkpoint
	StateRequest    *StateRequest
	StateResponse   *StateResponse
	FullPrepareCert *FullPrepareCert
}

// PayloadEpoch returns the epoch of the payload this envelope carries, and
// false if it carries nothing. The envelope itself is unsigned, so the epoch is
// always read from the signed body.
func (e *Envelope) PayloadEpoch() (int, bool) {
	if e == nil {
		return 0, false
	}
	switch e.Kind {
	case KindRequest, KindReadRequest:
		if e.Request != nil {
			return e.Request.Epoch, true
		}
	case KindPrePrepare:
		if e.PrePrepare != nil {
			return e.PrePrepare.Epoch, true
		}
	case KindPrepare:
		if e.Prepare != nil {
			return e.Prepare.Epoch, true
		}
	case KindPrepareCert:
		if e.PrepareCert != nil {
			return e.PrepareCert.Epoch, true
		}
	case KindCommit:
		if e.Commit != nil {
			return e.Commit.Epoch, true
		}
	case KindCommitCert:
		if e.CommitCert != nil {
			return e.CommitCert.Epoch, true
		}
	case KindReply:
		if e.Reply != nil {
			return e.Reply.Epoch, true
		}
	case KindViewChange:
		if e.ViewChange != nil {
			return e.ViewChange.Epoch, true
		}
	case KindNewView:
		if e.NewView != nil {
			return e.NewView.Epoch, true
		}
	case KindCheckpoint:
		if e.Checkpoint != nil {
			return e.Checkpoint.Epoch, true
		}
	case KindStateRequest:
		if e.StateRequest != nil {
			return e.StateRequest.Epoch, true
		}
	case KindStateResponse:
		if e.StateResponse != nil {
			return e.StateResponse.Epoch, true
		}
	case KindFullPrepareCert:
		if e.FullPrepareCert != nil {
			return e.FullPrepareCert.Epoch, true
		}
	}
	return 0, false
}
