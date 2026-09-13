package msg

// AttackSpec is the Byzantine configuration handed to a replica for one test
// set. A replica with a zero AttackSpec behaves honestly.
type AttackSpec struct {
	// Sign makes the replica sign every outgoing message incorrectly.
	Sign bool
	// Crash makes the replica withhold the messages that advance the protocol.
	Crash bool
	// Time makes the replica delay every outgoing message while it is leader.
	Time bool
	// Dark lists replicas this node never sends anything to.
	Dark []string
	// Equiv lists the replicas that receive the low sequence number when the
	// node is leader and equivocates.
	Equiv []string
}

// Any reports whether the spec asks for any Byzantine behaviour at all.
func (a AttackSpec) Any() bool {
	return a.Sign || a.Crash || a.Time || len(a.Dark) > 0 || len(a.Equiv) > 0
}

// IsDark reports whether id is a target of the in-dark attack.
func (a AttackSpec) IsDark(id string) bool {
	for _, d := range a.Dark {
		if d == id {
			return true
		}
	}
	return false
}

// IsEquivTarget reports whether id belongs to the subset that receives the
// low sequence number during an equivocation attack.
func (a AttackSpec) IsEquivTarget(id string) bool {
	for _, d := range a.Equiv {
		if d == id {
			return true
		}
	}
	return false
}

// SetConfig is the per-test-set configuration pushed to a replica by the
// driver as part of the flush operation.
type SetConfig struct {
	SetNumber int
	// Epoch is the set's identity on the wire. The driver hands the same value
	// to all seven replicas and to the client hub, every message signs it, and
	// a recipient drops anything that carries a different one.
	Epoch            int
	Alive            bool
	Attacks          AttackSpec
	ReplicaTimeoutMs int
	DelayMs          int
	// These four drive the stall hook, the fault injector that stands in for a
	// replica the operating system has stopped scheduling: once the replica
	// has sent StallAfterSends messages in this set it holds everything it
	// sends for StallMs, releases it in order, sends freely for StallRunMs,
	// and stalls again, up to StallCycles times (zero means for the rest of
	// the set). StallMs of zero means no stall at all, which is what every
	// supplied test file asks for; only the view-change regression tests turn
	// it on.
	StallMs         int
	StallRunMs      int
	StallAfterSends int
	StallCycles     int
	// CheckpointPeriod is how many executed sequence numbers separate two
	// checkpoints. Zero or less disables checkpointing entirely, which is what
	// a replica flushed without one gets.
	CheckpointPeriod int
	// FastPathWaitMs is how long the collector waits for the last prepares
	// before falling back to the commit phase. Zero or less turns the
	// optimistic fast path off.
	FastPathWaitMs int
	// ThresholdSignatures makes PREPARE and COMMIT carry Shoup threshold
	// signature shares instead of ed25519 signatures, and certificates carry
	// one combined signature instead of 2f+1 votes.
	ThresholdSignatures bool
	// The SmallBank benchmark's account population. A flush seeds
	// BenchAccounts accounts, named acct0..acctN-1, with BenchChecking and
	// BenchSavings in their two balances; zero accounts means an ordinary CSV
	// set with no benchmark state at all.
	BenchAccounts int
	BenchChecking int
	BenchSavings  int
	Verbose       bool
}

// Control operation names.
const (
	OpFlush            = "flush"
	OpPrintLog         = "printlog"
	OpPrintDB          = "printdb"
	OpPrintStatus      = "printstatus"
	OpPrintView        = "printview"
	OpPrintCheckpoints = "printcheckpoints"
	OpPrintBench       = "printbench"
	OpQuiesce          = "quiesce"
	OpShutdown         = "shutdown"
)

// ControlReq is a driver-to-replica administrative request.
type ControlReq struct {
	Op  string
	Cfg SetConfig
	Seq int
}

// PreparedDump is the printable form of one P-set entry.
type PreparedDump struct {
	Seq         int
	View        int
	Digest      string
	Summary     string
	NumPrepares int
}

// ViewChangeDump is the printable form of a view-change message.
type ViewChangeDump struct {
	From      string
	NewView   int
	MinS      int
	MinSDig   string
	NumC      int
	Prepared  []PreparedDump
	FastVotes []PreparedDump
}

// CheckpointDump is the printable form of one sequence number's checkpoint
// state at a replica.
type CheckpointDump struct {
	Seq int
	// Digest is this replica's own state digest at Seq, empty if it did not
	// reach that execution point itself.
	Digest string
	// Matching counts the CHECKPOINT messages at Seq that carry Digest, and
	// Total every CHECKPOINT the replica holds for Seq whatever it says.
	Matching int
	Total    int
	Stable   bool
	Signers  []string
}

// CheckpointReport is what PrintCheckpoints shows for one replica.
type CheckpointReport struct {
	Period    int
	LastExec  int
	StableSeq int
	StableDig string
	Points    []CheckpointDump
	// Transfers records the state transfers this replica performed, newest
	// last, in a form fit for printing.
	Transfers []string
}

// ODump is the printable form of one pre-prepare in a new-view's O set.
type ODump struct {
	Seq     int
	Digest  string
	Summary string
	NoOp    bool
}

// NewViewDump is the printable form of a new-view message.
type NewViewDump struct {
	View        int
	Leader      string
	ViewChanges []ViewChangeDump
	O           []ODump
	Holders     []string
}

// NodeStats are the counters PrintLog reports.
type NodeStats struct {
	Executed        int
	PrePreparesSent int
	ViewChangesSent int
	NewViewsSent    int
	InvalidSigs     int
	DarkDrops       int
	Rejected        int
	// ForeignEpoch counts messages that belong to another test set.
	ForeignEpoch int
	// Checkpointing counters.
	CheckpointsSent  int
	StableCheckpoint int // the highest stable checkpoint this replica holds
	StateTransfers   int // states fetched from a peer and installed
	StatesServed     int // state responses sent to a peer that was behind
	// Fast path counters.
	FastPathCerts    int // full certificates this replica issued as collector
	FastPathCommits  int // instances it committed without a commit phase
	SlowPathCommits  int // instances it committed through the commit phase
	FastPathFallback int // times the collector's wait expired short of 3f+1
	// Threshold signature counters.
	BadShares    int // signature shares dropped because their proof failed
	ThreshCerts  int // certificates issued carrying a combined signature
	CertBytesSum int // total encoded size of the certificates this replica issued
	CertCount    int // how many certificates that sum covers
}

// ControlResp is a replica's answer to a ControlReq.
type ControlResp struct {
	Node        string
	Lines       []string
	Balances    []int
	Clients     []string
	Status      string
	View        int
	Alive       bool
	NewViews    []NewViewDump
	Seqs        []int
	Stats       NodeStats
	Checkpoints CheckpointReport
	// The SmallBank accounts' two balances, in account order. Only
	// OpPrintBench fills them.
	BenchChecking []int
	BenchSavings  []int
}
