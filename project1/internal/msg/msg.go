// Package msg defines the wire types shared by the replicas, the clients and
// the driver. Everything that crosses a process boundary is one of the types
// declared here; a single flat Envelope struct carries every protocol message
// so that gob encoding stays free of interface registration.
package msg

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Ballot is a Multi-Paxos ballot number <round, nodeID>. Ballots are totally
// ordered: first by round, then by node id, so that ballots proposed by
// different nodes in the same round never tie.
type Ballot struct {
	Round int
	Node  int // 1..5, the numeric part of "n1".."n5"
}

// Cmp returns -1, 0 or +1 as b is less than, equal to, or greater than o.
func (b Ballot) Cmp(o Ballot) int {
	switch {
	case b.Round < o.Round:
		return -1
	case b.Round > o.Round:
		return 1
	case b.Node < o.Node:
		return -1
	case b.Node > o.Node:
		return 1
	}
	return 0
}

// IsZero reports whether b is the empty ballot (no leader yet).
func (b Ballot) IsZero() bool { return b.Round == 0 && b.Node == 0 }

func (b Ballot) String() string {
	if b.IsZero() {
		return "(-,-)"
	}
	return fmt.Sprintf("(%d,n%d)", b.Round, b.Node)
}

// LeaderID is the node name of the ballot's owner, e.g. "n3".
func (b Ballot) LeaderID() string {
	if b.IsZero() {
		return ""
	}
	return NodeName(b.Node)
}

// NodeName maps 3 -> "n3".
func NodeName(i int) string { return "n" + strconv.Itoa(i) }

// NodeIndex maps "n3" -> 3. It returns 0 for anything that is not a node name.
func NodeIndex(id string) int {
	if len(id) < 2 || id[0] != 'n' {
		return 0
	}
	v, err := strconv.Atoi(id[1:])
	if err != nil {
		return 0
	}
	return v
}

// Txn is one transaction. With no Op it is the transfer of Amt units from
// client From to client To that the CSV test files describe. With an Op it is
// one of the six SmallBank transactions of the benchmark (spec bonus 2), in
// which From and To name SmallBank accounts instead of clients.
type Txn struct {
	From string
	To   string
	Amt  int
	Op   string
}

// The transaction types. The empty Op is the transfer of the CSV test files;
// the rest are SmallBank's six.
const (
	OpTransfer        = ""
	OpAmalgamate      = "amalgamate"
	OpBalance         = "balance"
	OpDepositChecking = "deposit"
	OpSendPayment     = "payment"
	OpTransactSavings = "savings"
	OpWriteCheck      = "writecheck"
)

// SmallBank keeps its state in the same datastore as the ten clients, under
// its own keys: one checking and one savings balance per account, plus the
// reserve, which stands for the world outside the bank so that money moving in
// and out of an account still leaves the datastore's total alone.
const ReserveKey = "bank:reserve"

// Checking is the datastore key of a SmallBank account's checking balance.
func Checking(acct string) string { return acct + ":checking" }

// Savings is the datastore key of a SmallBank account's savings balance.
func Savings(acct string) string { return acct + ":savings" }

func (t Txn) String() string {
	switch t.Op {
	case OpTransfer:
		return fmt.Sprintf("(%s, %s, %d)", t.From, t.To, t.Amt)
	case OpBalance:
		return fmt.Sprintf("balance(%s)", t.From)
	case OpAmalgamate:
		return fmt.Sprintf("amalgamate(%s -> %s)", t.From, t.To)
	case OpSendPayment:
		return fmt.Sprintf("payment(%s -> %s, %d)", t.From, t.To, t.Amt)
	default:
		return fmt.Sprintf("%s(%s, %d)", t.Op, t.From, t.Amt)
	}
}

// Request is a client request message <REQUEST, t, tau, c>. NoOp marks the
// filler value a new leader inserts for a gap in the sequence space.
//
// Ack is the lowest timestamp of this client whose outcome the client does not
// know yet: every lower timestamp has been answered. Replicas keep the reply of
// every executed request at or above it, so that a client which gave up on a
// request can still ask for its outcome later, and drop the ones below it. It
// is not part of the request's identity (Key) and is not printed.
type Request struct {
	Client string
	TS     int64
	Txn    Txn
	NoOp   bool
	Ack    int64
}

// Key uniquely identifies a client request (client id plus its timestamp).
func (r Request) Key() string {
	if r.NoOp {
		return "no-op"
	}
	return r.Client + "#" + strconv.FormatInt(r.TS, 10)
}

func (r Request) String() string {
	if r.NoOp {
		return "no-op"
	}
	return fmt.Sprintf("%s ts=%d %s", r.Client, r.TS, r.Txn)
}

// LogEntry is one (AcceptNum, AcceptSeq, AcceptVal) triple: the unit of the
// AcceptLog carried by promise and new-view messages.
type LogEntry struct {
	Ballot Ballot
	Seq    int
	Req    Request
}

func (e LogEntry) String() string {
	return fmt.Sprintf("<ACCEPT, %s, %d, %s>", e.Ballot, e.Seq, e.Req)
}

// Kind enumerates the protocol messages.
type Kind int

// The protocol message kinds.
const (
	KRequest Kind = iota
	KPrepare
	KAck // promise
	KNewView
	KAccept
	KAccepted
	KNack
	KCommit
	KReply
	KSync
	KSyncResp
	KCheckpoint
	KStateReq
	KStateResp
)

var kindNames = map[Kind]string{
	KRequest:    "REQUEST",
	KPrepare:    "PREPARE",
	KAck:        "ACK",
	KNewView:    "NEW-VIEW",
	KAccept:     "ACCEPT",
	KAccepted:   "ACCEPTED",
	KNack:       "NACK",
	KCommit:     "COMMIT",
	KReply:      "REPLY",
	KSync:       "SYNC",
	KSyncResp:   "SYNC-RESP",
	KCheckpoint: "CHECKPOINT",
	KStateReq:   "STATE-REQUEST",
	KStateResp:  "STATE-RESPONSE",
}

func (k Kind) String() string {
	if s, ok := kindNames[k]; ok {
		return s
	}
	return "KIND?"
}

// ClientID is the transport address of the (single) client process that hosts
// all ten client threads.
const ClientID = "client"

// Envelope carries every protocol message. Only the fields relevant to the
// Kind are populated; the zero value of the others is ignored.
//
//	REQUEST   From, Req
//	PREPARE   From, Ballot
//	ACK       From, Ballot, Entries          (AcceptLog)
//	NEW-VIEW  From, Ballot, Entries
//	ACCEPT    From, Ballot, Seq, Req
//	ACCEPTED  From, Ballot, Seq, Req
//	NACK      From, Ballot, High
//	COMMIT    From, Ballot, Seq, Req
//	REPLY     From, Ballot, TS, Client, Result
//	SYNC      From, FromSeq
//	SYNC-RESP From, Ballot, Entries
//
// The checkpointing messages (spec bonus 1) are:
//
//	CHECKPOINT     From, Seq, Digest
//	STATE-REQUEST  From, Seq
//	STATE-RESPONSE From, Ballot, Seq, Digest, Balances, Replies, Floors
//
// and a promise (ACK) and a new-view additionally carry ChkSeq, the sequence
// number of the sender's latest checkpoint.
type Envelope struct {
	Kind    Kind
	From    string
	Ballot  Ballot
	Seq     int
	Req     Request
	Entries []LogEntry
	Result  string
	TS      int64
	Client  string
	High    Ballot
	FromSeq int

	// Value carries the balance a SmallBank read returns with its REPLY.
	Value int

	// Checkpointing.
	Digest   string           // CHECKPOINT, STATE-RESPONSE: SHA-256 of the state
	ChkSeq   int              // ACK, NEW-VIEW: the sender's latest checkpoint
	Balances map[string]int   // STATE-RESPONSE: the datastore
	Replies  []ReplyRecord    // STATE-RESPONSE: the reply table
	Floors   map[string]int64 // STATE-RESPONSE: each client's acknowledged floor
}

func (e Envelope) String() string {
	switch e.Kind {
	case KRequest:
		return fmt.Sprintf("<REQUEST %s from=%s>", e.Req, e.From)
	case KPrepare:
		return fmt.Sprintf("<PREPARE %s from=%s>", e.Ballot, e.From)
	case KAck:
		return fmt.Sprintf("<ACK %s |AcceptLog|=%d from=%s>", e.Ballot, len(e.Entries), e.From)
	case KNewView:
		return fmt.Sprintf("<NEW-VIEW %s |AcceptLog|=%d from=%s>", e.Ballot, len(e.Entries), e.From)
	case KAccept:
		return fmt.Sprintf("<ACCEPT %s %d %s>", e.Ballot, e.Seq, e.Req)
	case KAccepted:
		return fmt.Sprintf("<ACCEPTED %s %d %s from=%s>", e.Ballot, e.Seq, e.Req, e.From)
	case KNack:
		return fmt.Sprintf("<NACK %s high=%s from=%s>", e.Ballot, e.High, e.From)
	case KCommit:
		return fmt.Sprintf("<COMMIT %s %d %s>", e.Ballot, e.Seq, e.Req)
	case KReply:
		return fmt.Sprintf("<REPLY %s ts=%d %s %s>", e.Ballot, e.TS, e.Client, e.Result)
	case KSync:
		return fmt.Sprintf("<SYNC from=%s fromSeq=%d>", e.From, e.FromSeq)
	case KSyncResp:
		return fmt.Sprintf("<SYNC-RESP from=%s n=%d>", e.From, len(e.Entries))
	case KCheckpoint:
		return fmt.Sprintf("<CHECKPOINT %d %s from=%s>", e.Seq, ShortDigest(e.Digest), e.From)
	case KStateReq:
		return fmt.Sprintf("<STATE-REQUEST %d from=%s>", e.Seq, e.From)
	case KStateResp:
		return fmt.Sprintf("<STATE-RESPONSE %d %s from=%s>", e.Seq, ShortDigest(e.Digest), e.From)
	}
	return "<?>"
}

// Results of executing a transfer.
const (
	ResultSuccess = "success"
	ResultFailed  = "failed"
	ResultNoOp    = "no-op"
	// ResultSuperseded is the outcome of an instance that is executed as a
	// no-op because the client that issued it has already been answered for a
	// newer timestamp: the request can never take effect, and the client is
	// told so instead of being left without an outcome.
	ResultSuperseded = "superseded"
	// ResultDuplicate is the outcome of an instance holding a request whose
	// client has already been told its outcome: a second copy of a request
	// that was decided earlier, executed as a no-op.
	ResultDuplicate = "duplicate"
)

// Status codes reported by PrintStatus.
const (
	StatusAccepted  = "A"
	StatusCommitted = "C"
	StatusExecuted  = "E"
	StatusNone      = "X"
)

// ReplyRecord is one entry of a replica's reply table, as carried by a state
// transfer. A client can have several: its latest reply, plus the replies of
// older requests whose outcome the client has not acknowledged yet.
type ReplyRecord struct {
	Client string
	TS     int64
	Result string
	Ballot Ballot
}

// CheckpointRecord is one checkpoint a replica has taken part in. How says
// where it came from: "made" (the leader took it), "verified" (the digest
// matched the state this replica had executed), "adopted" (this replica was
// already past it, so the digest could not be recomputed) or "state transfer"
// (the replica was behind and fetched the state).
type CheckpointRecord struct {
	Seq    int
	Digest string
	Set    int
	How    string
}

func (c CheckpointRecord) String() string {
	return fmt.Sprintf("n=%-4d d=%s (%s, set %d)", c.Seq, ShortDigest(c.Digest), c.How, c.Set)
}

// ShortDigest abbreviates a hex digest for printing.
func ShortDigest(d string) string {
	if len(d) <= 12 {
		return d
	}
	return d[:12] + "..."
}

// ViewRecord is one new-view message observed by a node, tagged with the test
// set during which it was exchanged.
type ViewRecord struct {
	Set     int
	Ballot  Ballot
	Entries []LogEntry
	Origin  string // "sent" or "received"
	ChkSeq  int    // the checkpoint the new view was built above, 0 if none
}

// LogLine is one line of a node's PrintLog output.
type LogLine struct {
	Seq    int
	Ballot Ballot
	Req    Request
	Status string
	Result string
}

func (l LogLine) String() string {
	res := l.Result
	if res == "" {
		res = "-"
	}
	return fmt.Sprintf("seq=%-3d ballot=%-8s status=%s result=%-8s req=%s",
		l.Seq, l.Ballot, l.Status, res, l.Req)
}

// NodeStatus is the control-plane snapshot of a replica.
type NodeStatus struct {
	ID         string
	Live       bool
	IsLeader   bool
	Leader     string
	Ballot     Ballot
	Promised   Ballot
	LastExec   int
	MaxSeq     int
	Pending    int
	Checkpoint int // sequence number of the latest checkpoint held, 0 if none
	Balances   map[string]int
}

// FormatDB renders a balance map in a stable key order.
func FormatDB(db map[string]int) string {
	return FormatDBKeys(db, nil)
}

// FormatDBKeys renders only the given keys of a balance map, in the order they
// are given; with no keys it renders the whole map in sorted order. The
// datastore holds the SmallBank accounts as well as the ten clients, so
// PrintDB uses this to show A..J unless it is asked for everything.
func FormatDBKeys(db map[string]int, keys []string) string {
	if len(keys) > 0 {
		parts := make([]string, 0, len(keys))
		total := 0
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%d", k, db[k]))
			total += db[k]
		}
		return strings.Join(parts, " ") + fmt.Sprintf("  (total=%d)", total)
	}
	keys = make([]string, 0, len(db))
	for k := range db {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	total := 0
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, db[k]))
		total += db[k]
	}
	return strings.Join(parts, " ") + fmt.Sprintf("  (total=%d)", total)
}
