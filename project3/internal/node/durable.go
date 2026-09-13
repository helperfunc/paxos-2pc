package node

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"time"

	"shardbank/internal/msg"
)

const durableVersion = 1

// Explicit exported records keep every private state-machine field visible to
// the codec. Runtime authority is saved for rollback but discarded on restart.
type resultRecord struct {
	Status, Reason string
	Balance        int64
}
type coordRecord struct {
	Txn                                                      msg.Txn
	Seq, Part                                                int
	Prepared, PartAborted, OwnDone, OwnOK, Proposed, Decided bool
	Decision                                                 msg.Phase
	Acked                                                    bool
	Deadline, LastSend                                       time.Time
	Sends                                                    int
}
type partRecord struct {
	Txn                                           msg.Txn
	Seq                                           int
	Prepared, Voted, VoteAbort, Proposed, Decided bool
	Pending                                       msg.Kind
	NextAsk                                       time.Time
}
type readRecord struct {
	Txn       msg.Txn
	WaitSeq   int
	Deadline  time.Time
	ProbeID   int64
	Ballot    msg.Ballot
	Votes     map[string]bool
	LastProbe time.Time
}
type voteRecord struct {
	Key   msg.Key
	Votes map[string]bool
}
type sentRecord struct {
	Key msg.Key
	At  time.Time
}
type nodeImage struct {
	Version                                              int
	ID                                                   string
	Config                                               msg.Config
	Timers                                               Timers
	Epoch                                                int64
	Stale                                                int
	Failed                                               bool
	Promised, Ballot                                     msg.Ballot
	IsLeader, Candidate                                  bool
	Leader                                               string
	LastLeader, ElectAt, LastPrepare, LastBeat, LastSync time.Time
	Promises                                             map[string][]msg.Entry
	PendingPrepare                                       *msg.Message
	ReadProbe                                            int64
	SeqLog, CALog                                        map[int]*msg.Entry
	Votes                                                []voteRecord
	Sent                                                 []sentRecord
	LastExec, MaxSeq, NextSeq                            int
	CADone                                               map[int]bool
	CAUndec                                              map[int]time.Time
	Locks                                                map[int]string
	WAL                                                  map[string]map[int]int64
	Prep                                                 map[string]bool
	Done                                                 map[string]resultRecord
	ExecutedTxn, Live                                    map[string]bool
	Coords                                               map[string]coordRecord
	Parts                                                map[string]partRecord
	Views                                                []msg.NewViewRecord
	Pending                                              []*msg.Message
	Reads                                                []readRecord
	StorageError                                         string
}

func keyLess(a, b msg.Key) bool {
	if a.Seq != b.Seq {
		return a.Seq < b.Seq
	}
	if a.Second != b.Second {
		return !a.Second
	}
	return a.Phase < b.Phase
}

func (n *Node) encodeState() ([]byte, error) {
	s := nodeImage{Version: durableVersion, ID: n.id, Config: n.cfg, Timers: n.tm, Epoch: n.epoch, Stale: n.stale, Failed: n.failed,
		Promised: n.promised, Ballot: n.ballot, IsLeader: n.isLeader, Candidate: n.candidate, Leader: n.leader, LastLeader: n.lastLeader,
		ElectAt: n.electAt, LastPrepare: n.lastPrepare, LastBeat: n.lastBeat, LastSync: n.lastSync, Promises: n.promises,
		PendingPrepare: n.pendingPrepare, ReadProbe: n.readProbe, SeqLog: n.seqLog, CALog: n.caLog, LastExec: n.lastExec,
		MaxSeq: n.maxSeq, NextSeq: n.nextSeq, CADone: n.caDone, CAUndec: n.caUndec, Locks: n.locks, WAL: n.wal, Prep: n.prep,
		ExecutedTxn: n.executedTxn, Live: n.live, Views: n.views, Pending: n.pending,
		Done: map[string]resultRecord{}, Coords: map[string]coordRecord{}, Parts: map[string]partRecord{}}
	if n.storageErr != nil {
		s.StorageError = n.storageErr.Error()
	}
	for k, v := range n.votes {
		s.Votes = append(s.Votes, voteRecord{k, v})
	}
	for k, v := range n.sent {
		s.Sent = append(s.Sent, sentRecord{k, v})
	}
	sort.Slice(s.Votes, func(i, j int) bool { return keyLess(s.Votes[i].Key, s.Votes[j].Key) })
	sort.Slice(s.Sent, func(i, j int) bool { return keyLess(s.Sent[i].Key, s.Sent[j].Key) })
	for k, v := range n.done {
		s.Done[k] = resultRecord{v.status, v.reason, v.balance}
	}
	for k, c := range n.coords {
		s.Coords[k] = coordRecord{c.txn, c.seq, c.part, c.prepared, c.partAborted, c.ownDone, c.ownOK, c.proposed, c.decided, c.decision, c.acked, c.deadline, c.lastSend, c.sends}
	}
	for k, p := range n.parts {
		s.Parts[k] = partRecord{p.txn, p.seq, p.prepared, p.voted, p.voteAbort, p.proposed, p.decided, p.pending, p.nextAsk}
	}
	for _, r := range n.reads {
		s.Reads = append(s.Reads, readRecord{r.txn, r.waitSeq, r.deadline, r.probeID, r.ballot, r.votes, r.lastProbe})
	}
	return json.Marshal(s)
}

func decodeState(data []byte) (nodeImage, error) {
	var s nodeImage
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&s); err != nil {
		return s, fmt.Errorf("invalid node snapshot: %w", err)
	}
	return s, nil
}

func (n *Node) validateState(s nodeImage, expected msg.Config) error {
	if s.Version != durableVersion || s.ID != n.id {
		return fmt.Errorf("snapshot version or node identity mismatch")
	}
	c := s.Config
	if c.Clusters <= 0 || c.PerCluster <= 0 || c.Items <= 0 || c.Start <= 0 || n.idx > c.Clusters*c.PerCluster || c.Epoch != s.Epoch || s.Epoch < 0 {
		return fmt.Errorf("invalid snapshot configuration")
	}
	if (expected.Clusters > 0 && expected.Clusters != c.Clusters) || (expected.PerCluster > 0 && expected.PerCluster != c.PerCluster) ||
		(expected.Items > 0 && expected.Items != c.Items) || (expected.Start > 0 && expected.Start != c.Start) ||
		(expected.Epoch != 0 && expected.Epoch != c.Epoch) || (expected.Overrides != nil && !reflect.DeepEqual(expected.Overrides, c.Overrides)) {
		return fmt.Errorf("resume configuration does not match saved layout")
	}
	for id, cl := range c.Overrides {
		if id < 1 || id > c.Items || cl < 1 || cl > c.Clusters {
			return fmt.Errorf("invalid saved shard mapping")
		}
	}
	if s.Promised.Round < 0 || s.Ballot.Round < 0 || s.ReadProbe < 0 || s.LastExec < 0 || s.MaxSeq < s.LastExec || s.NextSeq < 1 || s.Timers.Tick <= 0 {
		return fmt.Errorf("invalid snapshot progress/ballot/timers")
	}
	if s.SeqLog == nil || s.CALog == nil || s.CADone == nil || s.Locks == nil || s.WAL == nil || s.Prep == nil || s.Done == nil || s.ExecutedTxn == nil || s.Live == nil || s.CAUndec == nil {
		return fmt.Errorf("snapshot is missing required state maps")
	}
	for seq, e := range s.SeqLog {
		if e == nil || seq < 1 || seq != e.Seq || e.Second || seq > s.MaxSeq || (e.Phase != msg.Noop && e.Phase != msg.Intra && e.Phase != msg.Prep && !(e.Phase == msg.Abrt && e.AbortVote)) {
			return fmt.Errorf("invalid sequenced snapshot entry")
		}
	}
	for seq := 1; seq <= s.LastExec; seq++ {
		if e := s.SeqLog[seq]; e == nil || !e.Committed {
			return fmt.Errorf("snapshot executed prefix is incomplete")
		}
	}
	for seq, e := range s.CALog {
		if e == nil || seq != e.Seq || !e.Second || (e.Phase != msg.Cmt && e.Phase != msg.Abrt) {
			return fmt.Errorf("invalid second-round snapshot entry")
		}
	}
	for seq, done := range s.CADone {
		if done {
			e := s.CALog[seq]
			if e == nil || !e.Committed || seq > s.LastExec {
				return fmt.Errorf("invalid finalized decision marker")
			}
		}
	}
	for id, undo := range s.WAL {
		if !s.Prep[id] || len(undo) == 0 {
			return fmt.Errorf("invalid saved undo WAL")
		}
		for item := range undo {
			if s.Locks[item] != id {
				return fmt.Errorf("saved undo WAL is missing its lock")
			}
			if _, ok := n.db.Get(item); !ok {
				return fmt.Errorf("saved undo WAL item is missing")
			}
		}
	}
	for _, c := range s.Coords {
		if c.Seq < 1 || c.Txn.ID == "" {
			return fmt.Errorf("invalid saved coordinator")
		}
	}
	for _, p := range s.Parts {
		if p.Seq < 1 || p.Txn.ID == "" {
			return fmt.Errorf("invalid saved participant")
		}
	}
	return nil
}

func (n *Node) restoreState(data []byte, restart bool, expected msg.Config) error {
	s, err := decodeState(data)
	if err != nil {
		return err
	}
	if restart {
		if err = n.validateState(s, expected); err != nil {
			return err
		}
	}
	n.cfg, n.tm, n.epoch, n.stale, n.failed = s.Config, s.Timers, s.Epoch, s.Stale, s.Failed
	n.cl = msg.ClusterOfNode(n.idx, n.cfg.PerCluster)
	n.peers = msg.NodesOf(n.cl, n.cfg.PerCluster)
	n.quor = n.cfg.PerCluster/2 + 1
	n.promised, n.ballot, n.isLeader, n.candidate, n.leader = s.Promised, s.Ballot, s.IsLeader, s.Candidate, s.Leader
	n.lastLeader, n.electAt, n.lastPrepare, n.lastBeat, n.lastSync = s.LastLeader, s.ElectAt, s.LastPrepare, s.LastBeat, s.LastSync
	n.promises, n.pendingPrepare, n.readProbe = s.Promises, s.PendingPrepare, s.ReadProbe
	n.seqLog, n.caLog, n.lastExec, n.maxSeq, n.nextSeq = s.SeqLog, s.CALog, s.LastExec, s.MaxSeq, s.NextSeq
	n.caDone, n.caUndec, n.locks, n.wal, n.prep = s.CADone, s.CAUndec, s.Locks, s.WAL, s.Prep
	n.executedTxn, n.live, n.views, n.pending = s.ExecutedTxn, s.Live, s.Views, s.Pending
	n.votes = map[msg.Key]map[string]bool{}
	for _, v := range s.Votes {
		n.votes[v.Key] = v.Votes
	}
	n.sent = map[msg.Key]time.Time{}
	for _, v := range s.Sent {
		n.sent[v.Key] = v.At
	}
	n.done = map[string]result{}
	for k, v := range s.Done {
		n.done[k] = result{v.Status, v.Reason, v.Balance}
	}
	n.coords = map[string]*coordState{}
	for k, c := range s.Coords {
		n.coords[k] = &coordState{c.Txn, c.Seq, c.Part, c.Prepared, c.PartAborted, c.OwnDone, c.OwnOK, c.Proposed, c.Decided, c.Decision, c.Acked, c.Deadline, c.LastSend, c.Sends}
	}
	n.parts = map[string]*partState{}
	for k, p := range s.Parts {
		n.parts[k] = &partState{p.Txn, p.Seq, p.Prepared, p.Voted, p.VoteAbort, p.Proposed, p.Decided, p.Pending, p.NextAsk}
	}
	n.reads = nil
	for _, r := range s.Reads {
		n.reads = append(n.reads, &pendingRead{r.Txn, r.WaitSeq, r.Deadline, r.ProbeID, r.Ballot, r.Votes, r.LastProbe})
	}
	n.storageErr = nil
	if s.StorageError != "" {
		n.storageErr = fmt.Errorf("%s", s.StorageError)
	}
	if restart {
		// A saved quorum or leader lease is never fresh authority after restart.
		n.isLeader, n.candidate, n.leader = false, false, ""
		n.promises = nil
		n.votes = map[msg.Key]map[string]bool{}
		n.sent = map[msg.Key]time.Time{}
		n.reads = nil
		n.lastLeader, n.lastPrepare, n.lastBeat, n.lastSync = time.Time{}, time.Time{}, time.Time{}, time.Time{}
		n.pendingPrepare = nil
		n.electAt = time.Time{}
		if !n.failed && n.storageErr == nil {
			n.scheduleElection()
		}
		now := time.Now()
		for seq := range n.caUndec {
			n.caUndec[seq] = now
		}
		for _, c := range n.coords {
			c.lastSend = time.Time{}
			if !c.decided {
				c.deadline = now.Add(n.tm.Prepared)
			}
		}
		for _, p := range n.parts {
			if p.prepared && !p.decided {
				p.nextAsk = now.Add(n.tm.Decision)
			}
		}
	}
	return nil
}

// durableEvent is the sole publication boundary. Store writes and protocol
// state commit together; messages cannot escape a transaction that rolls back.
func (n *Node) durableEvent(fn func(), admin *msg.Message) error {
	if !n.durable {
		fn()
		return nil
	}
	before, err := n.encodeState()
	if err == nil {
		err = n.db.BeginEvent()
	}
	if err != nil {
		n.storageFault(err)
		n.failedEventReply(admin, err)
		return err
	}
	n.eventActive = true
	n.eventFailure = nil
	n.outbox = nil
	n.shutdownPending = false
	fn()
	after, encodeErr := n.encodeState()
	err = n.eventFailure
	if err == nil {
		err = encodeErr
	}
	if err == nil {
		if bytes.Equal(before, after) && !n.db.EventChanged() {
			n.db.RollbackEvent()
		} else {
			err = n.db.CommitEvent(after)
		}
	}
	out, shutdown := n.outbox, n.shutdownPending
	n.outbox = nil
	n.eventActive = false
	n.eventFailure = nil
	n.shutdownPending = false
	if err != nil {
		n.db.RollbackEvent()
		if restoreErr := n.restoreState(before, false, msg.Config{}); restoreErr != nil {
			panic(restoreErr)
		}
		n.storageFault(err)
		n.failedEventReply(admin, err)
		return err
	}
	for _, m := range out {
		if n.tr != nil {
			n.tr.Send(m.To, m)
		}
	}
	if shutdown {
		n.shutdown()
	}
	return nil
}

func (n *Node) failedEventReply(m *msg.Message, err error) {
	if m == nil {
		return
	}
	n.sendAdmin(m.From, &msg.Message{Kind: msg.AdminReply, ReqID: m.ReqID, OK: false, Status: "storage_error", Text: err.Error()})
}

func (n *Node) emit(m *msg.Message) {
	if n.eventActive {
		data, err := json.Marshal(m)
		if err != nil {
			n.storageFault(err)
			return
		}
		var copy msg.Message
		if err = json.Unmarshal(data, &copy); err != nil {
			n.storageFault(err)
			return
		}
		n.outbox = append(n.outbox, &copy)
		return
	}
	if n.tr != nil {
		n.tr.Send(m.To, m)
	}
}

// SavedConfig returns the fully restored mapping/epoch before network startup.
func (n *Node) SavedConfig() msg.Config { n.mu.Lock(); defer n.mu.Unlock(); return n.cfg }

// ReadSavedConfig is a non-destructive startup preflight for the fleet driver.
func ReadSavedConfig(dir, id string) (msg.Config, error) {
	n, err := New(Options{ID: id, Dir: dir, Resume: true})
	if err != nil {
		return msg.Config{}, err
	}
	defer n.Close()
	return n.SavedConfig(), nil
}
