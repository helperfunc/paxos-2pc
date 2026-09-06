// Package msg defines the wire format shared by nodes, the client and the
// driver.  Every message on the wire is a single Message struct encoded with
// encoding/gob; using one union-style struct (instead of an interface with
// registered concrete types) keeps the transport trivial and allocation-free
// on the decode path.
package msg

// Kind enumerates the message types exchanged by the system.
type Kind uint8

const (
	Unknown Kind = iota

	// --- Multi-Paxos ---
	Prepare  // leader -> replicas, phase 1 of a view change
	Promise  // replica -> candidate, carries the replica's accept log
	NewView  // new leader -> replicas, the merged log for the new ballot
	Accept   // leader -> replicas, phase 2 for one (seq, phase) entry
	Accepted // replica -> leader
	Commit   // leader -> replicas, entry is decided
	Sync     // lagging replica -> leader, "send me everything"
	SyncRep  // leader -> lagging replica
	Heartbeat
	// HeartbeatAck is a follower's answer to a heartbeat.  It is what lets a
	// leader prove, before it answers a linearizable read, that a majority of
	// its cluster still recognises its ballot.
	HeartbeatAck

	// --- client protocol ---
	Request // client -> leader
	Reply   // leader -> client

	// --- two-phase commit across clusters ---
	TPCPrepare  // coordinator leader -> participant leader
	TPCPrepared // participant leader -> coordinator leader (vote yes)
	TPCAbortVote
	TPCCommit // coordinator leader -> participant leader (decision)
	TPCAbort  // coordinator leader -> participant leader (decision)
	TPCAck    // participant leader -> coordinator leader

	// The termination protocol an in-doubt participant runs.  TPCDecisionReq
	// is addressed to every node of the coordinator cluster; any node that
	// knows the outcome answers with TPCDecision.
	TPCDecisionReq
	TPCDecision

	// --- administration (driver <-> node); never dropped by failed nodes ---
	AdminFlush
	AdminFail
	AdminRecover
	AdminPrintBalance
	AdminPrintDB
	AdminPrintView
	AdminStatus
	AdminExport
	AdminImport
	AdminDelete
	AdminSetMapping
	AdminOutcome // final status of writes the client only saw "accepted" for
	AdminShutdown
	AdminReply
)

func (k Kind) String() string {
	switch k {
	case Prepare:
		return "PREPARE"
	case Promise:
		return "PROMISE"
	case NewView:
		return "NEW-VIEW"
	case Accept:
		return "ACCEPT"
	case Accepted:
		return "ACCEPTED"
	case Commit:
		return "COMMIT"
	case Sync:
		return "SYNC"
	case SyncRep:
		return "SYNC-REPLY"
	case Heartbeat:
		return "HEARTBEAT"
	case HeartbeatAck:
		return "HEARTBEAT-ACK"
	case Request:
		return "REQUEST"
	case Reply:
		return "REPLY"
	case TPCPrepare:
		return "2PC-PREPARE"
	case TPCPrepared:
		return "2PC-PREPARED"
	case TPCAbortVote:
		return "2PC-ABORT-VOTE"
	case TPCCommit:
		return "2PC-COMMIT"
	case TPCAbort:
		return "2PC-ABORT"
	case TPCAck:
		return "2PC-ACK"
	case TPCDecisionReq:
		return "2PC-DECISION-REQUEST"
	case TPCDecision:
		return "2PC-DECISION"
	}
	return "ADMIN"
}

// Ballot is the Multi-Paxos ballot number: a monotonically increasing round
// broken by the proposer's node index.
type Ballot struct {
	Round int
	Node  int
}

// Less reports whether b sorts before o.
func (b Ballot) Less(o Ballot) bool {
	if b.Round != o.Round {
		return b.Round < o.Round
	}
	return b.Node < o.Node
}

// Zero reports whether the ballot has never been set.
func (b Ballot) Zero() bool { return b.Round == 0 && b.Node == 0 }

// Phase tags a log entry.  Sequenced phases (Noop, Intra, Prep) execute in
// sequence-number order; Cmt and Abrt are the second consensus round of a
// cross-shard transaction and reuse the sequence number of their Prep entry.
type Phase uint8

const (
	Noop  Phase = iota // filler for a gap discovered during a view change
	Intra              // an intra-shard transfer
	Prep               // the prepare phase of a cross-shard transfer ('P')
	Cmt                // the commit phase of a cross-shard transfer ('C')
	Abrt               // the abort phase of a cross-shard transfer ('A')
)

func (p Phase) String() string {
	switch p {
	case Noop:
		return "NOOP"
	case Intra:
		return "I"
	case Prep:
		return "P"
	case Cmt:
		return "C"
	case Abrt:
		return "A"
	}
	return "?"
}

// Sequenced reports whether entries of this phase must be executed in
// sequence-number order.
func (p Phase) Sequenced() bool { return p == Noop || p == Intra || p == Prep }

// The three consistency levels a client may ask for, one per transaction, and
// the unnamed level a transaction that asks for nothing runs at.  Section 7 of
// the README spells out what each of them promises.
const (
	// Unspecified is what a transaction that named no level gets: the
	// behaviour the project specification asks for and the only one the
	// supplied test files ever exercise.  A read is answered by the leader of
	// the cluster out of its own committed state, with no consensus round and
	// no leadership check; a write replies once it has committed and executed.
	// It is never spelled in a test file -- leaving the field out is how a row
	// asks for it -- and it is the default of --default-consistency, so the
	// bonus levels below cannot change what a plain run prints.
	Unspecified = "unspecified"
	// Linearizable is Unspecified plus the part the specification leaves out:
	// the leader confirms that it still leads before it answers a read, and a
	// leader that cannot confirm it answers nothing at all.
	Linearizable = "linearizable"
	// Sequential lets any replica serve a read out of its own executed state.
	// That state is always a prefix of the one total order the cluster agrees
	// on, so the answer may be stale but never inconsistent.  Writes are as
	// under Linearizable.
	Sequential = "sequential"
	// Eventual is Sequential plus asynchronous writes: the leader answers
	// "accepted" as soon as it has appended the entry and broadcast ACCEPT,
	// and consensus and execution run behind the reply.
	Eventual = "eventual"
)

// NormLevel maps a level name -- possibly empty, possibly unknown -- onto one
// of the four.  Anything that is not one of the three opt-in levels, the empty
// string included, is Unspecified, which is why every test file that names no
// level at all is processed exactly as it was before the levels existed.
func NormLevel(s string) string {
	switch s {
	case Linearizable:
		return Linearizable
	case Sequential:
		return Sequential
	case Eventual:
		return Eventual
	}
	return Unspecified
}

// IsLevel reports whether s names one of the three opt-in consistency levels.
// Unspecified is deliberately not one of them: a command asks for it by naming
// no level, never by spelling it.
func IsLevel(s string) bool {
	return s == Linearizable || s == Sequential || s == Eventual
}

// Txn is a client transaction.  ReadOnly transactions carry only Sender.
type Txn struct {
	ID       string // "c:<clientID>:<ts>", stable across retries
	Sender   int
	Receiver int
	Amount   int64
	ReadOnly bool
	Client   string
	TS       int64 // client timestamp, unique per client

	// Level is the consistency level the client asked for.  Empty means
	// Unspecified; always read it through NormLevel.
	Level string
}

// Stale reports whether this transaction may be served by a replica that is
// not the leader, out of whatever it has executed so far.
func (t Txn) Stale() bool {
	l := NormLevel(t.Level)
	return t.ReadOnly && (l == Sequential || l == Eventual)
}

// Leased reports whether this read may only be answered while the leader can
// still prove it leads.  Only the explicit Linearizable level asks for that; a
// read that named no level gets the specification's leader-local answer.
func (t Txn) Leased() bool { return t.ReadOnly && NormLevel(t.Level) == Linearizable }

// Key identifies a log entry.  Second distinguishes the two consensus rounds
// of a cross-shard transaction, which share a sequence number.
type Key struct {
	Seq    int
	Phase  Phase
	Second bool
}

// Entry is one replicated log entry.
//
// Second marks the entry as the *second* consensus round of a cross-shard
// transaction (the C or A record).  Second entries reuse the sequence number
// of their P entry and are executed out of sequence order, so they are kept in
// a separate map and never create a gap in the sequenced log.
//
// AbortVote marks a participant's standalone abort record, replicated when the
// receiver is already locked.  It has no matching P entry, so it *is*
// sequenced.
type Entry struct {
	Seq       int
	Phase     Phase
	Ballot    Ballot // ballot under which the value was accepted
	Txn       Txn
	Committed bool
	Second    bool
	AbortVote bool
}

// NewViewRecord is what PrintView reports.
type NewViewRecord struct {
	Node    string
	Cluster int
	Ballot  Ballot
	Leader  string
	Entries int // number of entries carried in the new-view message
	Seqs    []int
	Phases  []string
	Noops   []int
	At      int64 // unix nanos
}

// Status codes carried in a Reply.
const (
	StatusSuccess   = "success"
	StatusFailed    = "failed"    // insufficient balance
	StatusAborted   = "aborted"   // 2PC abort / lock conflict skip
	StatusNotLeader = "notleader" // hint only, client retargets
	StatusReadOK    = "read"

	// StatusAccepted answers an eventual-consistency write: the leader has
	// appended the entry and broadcast ACCEPT, and the transfer will go on to
	// succeed or fail behind the reply.  A later read observes the outcome,
	// and the driver reports it at the end of the set.
	StatusAccepted = "accepted"
)

// Reasons refine an aborted Reply.  They tell the client whether the outcome
// is permanent or only reflects a lock another in-flight transaction happened
// to hold, in which case re-submitting the transfer is worth while.
const (
	ReasonLocked = "locked" // skipped, or aborted, because a record was locked
)

// Message is the single wire type.
type Message struct {
	Kind    Kind
	From    string
	To      string
	Cluster int

	// Epoch is the sender's flush epoch.  Every endpoint -- the replicas and
	// the client -- adopts the epoch the driver hands out in the flush that
	// starts a test set, and drops any protocol message that does not carry
	// it.  Without this a message still in flight when the flush happens (a
	// retransmitted ACCEPT or COMMIT, a 2PC round, a SYNC reply, a late client
	// reply) would be delivered into the next set and acted upon there.
	Epoch int64

	Ballot Ballot
	Seq    int
	Phase  Phase
	Second bool
	Txn    Txn

	Entries    []Entry // Promise / NewView / SyncRep payload
	CommitUpto int

	// client protocol
	Status  string
	Reason  string // refines an aborted Status, see ReasonLocked
	Balance int64
	Leader  string

	// administration
	ReqID   int64
	Config  Config
	Items   []int
	Values  []int64
	Text    string
	Views   []NewViewRecord
	OK      bool
	Outcome string

	// AdminOutcome names transactions in TxnIDs and answers with the final
	// status the replica recorded for each of them in Statuses.
	TxnIDs   []string
	Statuses []string
}

// Config is the cluster layout, sent to every node on flush.
type Config struct {
	Clusters   int
	PerCluster int
	Items      int
	Epoch      int64       // flush epoch every endpoint stamps its messages with
	Start      int64       // starting balance of every item
	Overrides  map[int]int // item -> cluster, resharding exceptions
	Addrs      map[string]string
	Live       map[string]bool
}

// ClusterOf returns the 1-based cluster that owns item id under c.
func (c Config) ClusterOf(id int) int {
	if cl, ok := c.Overrides[id]; ok {
		return cl
	}
	return RangeClusterOf(id, c.Items, c.Clusters)
}

// RangeClusterOf is the mandatory initial range mapping.
func RangeClusterOf(id, items, clusters int) int {
	if clusters <= 0 || id < 1 {
		return 1
	}
	per := items / clusters
	if per <= 0 {
		per = 1
	}
	cl := (id-1)/per + 1
	if cl > clusters {
		cl = clusters
	}
	return cl
}

// NodesOf returns the node ids of cluster cl (1-based).
func NodesOf(cl, perCluster int) []string {
	out := make([]string, 0, perCluster)
	for i := 0; i < perCluster; i++ {
		out = append(out, NodeID((cl-1)*perCluster+i+1))
	}
	return out
}

// NodeID renders the 1-based node index as "nK".
func NodeID(idx int) string { return "n" + itoa(idx) }

// NodeIndex parses "nK" back into K; it returns 0 when s is malformed.
func NodeIndex(s string) int {
	if len(s) < 2 || (s[0] != 'n' && s[0] != 'N') {
		return 0
	}
	v := 0
	for _, c := range s[1:] {
		if c < '0' || c > '9' {
			return 0
		}
		v = v*10 + int(c-'0')
	}
	return v
}

// ClusterOfNode returns the 1-based cluster holding node index idx.
func ClusterOfNode(idx, perCluster int) int {
	if perCluster <= 0 {
		return 1
	}
	return (idx-1)/perCluster + 1
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
