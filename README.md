# CSE 535 Project 3 — Sharded, replicated banking system

A fault-tolerant distributed transaction processing system in Go. Data items are
range-partitioned across clusters; every cluster replicates its shard with
Multi-Paxos; transfers that span two clusters are committed with two-phase commit
layered on top of Paxos. The repository also contains a YCSB-style benchmark and
an offline hypergraph-partitioning resharder.

---

## 1. Build and run (Windows)

Go 1.25 is expected at `C:\Users\huixu3\tools\go\bin\go.exe`. From the project
directory:

```
set PATH=C:\Users\huixu3\tools\go\bin;%PATH%
go build -o shardbank.exe ./cmd/bank
```

The only third-party dependency is `go.etcd.io/bbolt` (the embedded key-value
DBMS each replica stores its shard in). Everything else is the standard library.

### Running a test file

```
shardbank.exe run --tests tests\testcases.csv
```

This spawns the nine replica processes, hosts the single client process, and
prompts before each set:

```
[next: set 1, 5 commands] > next
[next: set 2, 9 commands] > printbalance 1002
n1: 11, n2: 11, n3: 11
[next: set 2, 9 commands] > printdb
[next: set 2, 9 commands] > printview
[next: set 2, 9 commands] > performance
[next: set 2, 9 commands] > printall
[next: set 2, 9 commands] > printreshard
[next: set 2, 9 commands] > bench --n 9000 --read 20 --cross 30 --skew 0.8
[next: set 2, 9 commands] > skip
[next: set 3, 12 commands] > quit
```

`help` lists every command. The nodes are child processes and are killed when
the driver exits (also on Ctrl+C).

| command | what it prints |
|---|---|
| `next` / `skip` | run, or pass over, the next set |
| `printbalance <id>` | the balance of one item on every replica of its cluster |
| `printdb` | every item modified in this set, on every node, with the shard and system totals |
| `printview` | every `NEW-VIEW` message exchanged in this set |
| `performance` | throughput and latency of the last run |
| `printall` | the report of the last completed set, exactly as `--auto` printed it: the results, PrintDB, PrintView, Performance and the invariant check. Before any set has run it says `no set has completed yet` |
| `printreshard [n]` | reshard over the last *n* transactions, then move the records |
| `bench [options]` | the benchmark, on a freshly flushed system |
| `status` / `verify` | per-node leader/ballot/lock summary; the global balance invariant |
| `help` / `quit` | the command list; stop and shut the nodes down |

**`printall` is a replay, not a second look.** When a set completes, the driver
renders its whole report once — the results, PrintDB, PrintView, Performance and
the invariant check — into a buffer, at the very point in time an automatic run
prints it. That happens in every mode; what differs is only which sections of the
buffer are printed then. `--auto` prints all of them, `--auto --summary` prints
the three it keeps, and at the prompt a set prints its results and keeps the
rest. `printall` then writes the stored buffer out verbatim, so a set stepped
through at the prompt is shown in the same bytes `--auto` would have shown it in:
no second query, no later timings, no difference in the order events happened to
arrive in.

The individual print commands are the opposite by design: `printdb`, `printview`,
`printbalance`, `performance`, `status` and `verify` ask the live system, right
now. So the two can legitimately disagree, and the clearest case is a `bench`
between them — the benchmark flushes the deployment and runs its own workload
over it, after which `printdb` describes the benchmark and `printall` still
describes the set:

```
[next: set 2, 7 commands] > printall
=== set 1 ===
live nodes: n1, n2, n4, n5, n7, n8
  ...
PrintDB: 12 modified item(s)          <- the set's twelve records

[next: set 2, 7 commands] > printdb
PrintDB: 325 modified item(s)         <- what the benchmark left behind
```

`internal/driver/report_test.go` holds all of this: that printall is byte for
byte what the `--auto` path printed, that it still is after a benchmark has run
in between, that the prompt's report of a set reproduces the automatic report
saved in `tests\baseline\demo.txt`, that the buffer renders all five sections
and each mode selects exactly the ones it should, and that an automatic run
leaves a later prompted set reporting its results alone.

Commands may also be piped in:

```
printf 'next\nprintall\nquit\n' | shardbank.exe run --tests tests\demo.csv
```

### Useful flags

| flag | default | meaning |
|---|---|---|
| `--tests FILE` | `tests/testcases.csv` | test case CSV |
| `--sets 2,3,15` | all | run only these set numbers |
| `--auto` | off | run the selected sets without prompting; print PrintDB, PrintView, Performance and the invariant check after each |
| `--summary` | off | with `--auto`, shorten each set's report to its results, PrintDB and the invariant line; no effect without `--auto` |
| `--clusters K` | 3 | number of clusters |
| `--per-cluster M` | 3 | replicas per cluster |
| `--items N` | 9000 | size of the data set |
| `--window N` | 16 | maximum transactions in flight at the client |
| `--serial` | off | closed-loop client (one transaction at a time) |
| `--retry-locked N` | 8 | re-submissions of a transfer that was skipped or aborted because a record was locked; `0` disables |
| `--decision-retry D` | `500ms` | how often an in-doubt participant asks the coordinator cluster for the outcome (section 5) |
| `--default-consistency L` | unspecified — the specification's own read | level for rows that name none; the three opt-in levels are `linearizable`, `sequential` and `eventual` (section 7) |
| `--verbose` | off | protocol logging on the replicas |
| `--data DIR` | `data` | where the bbolt files live |

Examples used while developing:

```
shardbank.exe run --tests tests\testcases.csv     --auto
shardbank.exe run --tests tests\demo.csv          --auto
shardbank.exe run --tests tests\testcases_new.csv --auto --sets 1,2,3,4,5,6,7,8,9,10
shardbank.exe run --tests tests\testcases_new.csv --auto --sets 15 --clusters 5 --per-cluster 5
shardbank.exe run --tests tests\testcases.csv     --auto --serial --sets 4,9
shardbank.exe run --tests tests\testcases.csv     --auto --sets 9 --retry-locked 0
shardbank.exe run --tests tests\testcases.csv     --auto --sets 2 --default-consistency sequential
shardbank.exe run --tests tests\testcases.csv     --auto --summary
```

`--summary` reports each set as its `=== set N ===` heading with one line per
row of the CSV, the `set wall time ..., X/Y committed` line, the PrintDB block
and the `invariant:` line, and prints nothing else for it: no PrintView, no
Performance. It is a **selection from the report described above**, which is
rendered in full either way: the buffer is an ordered list of (section, text)
pairs and the flag keeps three of the five. So what it prints is what a full run
prints, character for character, and a `printall` on the same set still has the
whole report to show. Without `--auto` it does nothing, and a run with no
`--summary` prints exactly what it printed before the flag existed — the
baseline test in section 1 is what holds that.

A replica can also be started by hand:

```
shardbank.exe node --id n4 --clusters 3 --per-cluster 3 --items 9000 ^
  --listen 127.0.0.1:9204 --peers n1=127.0.0.1:9201,...,n9=127.0.0.1:9209 ^
  --client 127.0.0.1:9200 --data data
```

Sockets are bound to `127.0.0.1` only. Node `nI` listens on port `9200 + I`
(n1 → 9201 … n25 → 9225); the client listens on 9200.

### Concurrent versus serial mode, and the lock-conflict retry

By default the client is **not** closed-loop: it keeps up to `--window`
transactions of a segment in flight, which is what makes the throughput numbers
in section 9 possible. The specification requires the leader to *skip* a
transfer whose sender or receiver is already locked, so with a burst of
conflicting transactions in flight some of them are legitimately skipped.

A skip is transient: the record is only busy because another transaction of the
same burst has not finished yet. The client therefore **re-submits** such a
transfer instead of giving up on it. A reply carries a reason next to its
status, and the client retries exactly the two outcomes a lock caused:

| outcome | reason | retried? |
|---|---|---|
| leader skipped the transfer, either record locked | `locked` | yes |
| 2PC aborted because the participant's receiver was locked | `locked` | yes |
| 2PC aborted on the coordinator's 2 s timeout, or by a new leader resolving an in-doubt entry | — | no |
| `failed`: the sender did not have the money | — | no |
| `accepted`: an eventual-consistency write (section 7) | — | no |
| no reply at all (the cluster lost its quorum) | — | no |

Each re-submission is a **new** request with a fresh client timestamp, so the
replicas' exactly-once cache executes it instead of replaying the old reply. It
is sent after a randomised pause that starts around 10 ms and doubles up to
200 ms, and at most `--retry-locked N` (default 8) times, so the whole sequence
terminates even when a cluster has lost its majority: the bounded re-submission
count multiplies the already bounded per-request attempt budget. Latency for
`Performance` is measured over the whole sequence, from the first send to the
final reply, and the set report names the re-submissions a transfer needed:

```
  (1, 3001, 1)           -> success (33ms, n1, 1 retry)
```

Retries never cross a segment boundary: a segment is finished, and its `F`/`R`
command applied, only when every one of its transactions — re-submissions
included — has a final outcome.

`--retry-locked 0` restores the older behaviour, in which a skipped transfer is
simply reported as `aborted`. The difference is clearest on set 9 of
`testcases.csv`, seven transfers crowded onto seven records of which 1, 2 and
3001 are each touched three times:

```
--retry-locked 0 :  typically only one to three of the seven commit, the rest are skipped
default          :  7/7 commit; 1 = 11, 2 = 12, 3 = 9, 4 = 9, 5 = 9, 6 = 9, 3001 = 11
--serial         :  7/7 commit, same balances
```

Retrying does not make the concurrent mode equivalent to `--serial`, because
the order in which the leader admits the burst is still the order in which the
requests happen to arrive. Set 4 of `testcases.csv` shows this:

```
--serial :  (3001,3002,1) success  (3004,3005,1) success  (3004,3006,9) success  (3001,3003,10) failed
default :  (3001,3002,1) failed    (3004,3005,1) success  (3004,3006,9) success  (3001,3003,10) success
```

`(3001,3003,10)` reaches the leader first and takes 3001's lock, so
`(3001,3002,1)` is skipped, re-submitted, and this time finds 3001 emptied by
the transfer that overtook it, which is an insufficient balance and not a lock
conflict. Money is conserved either way (3001=0, 3002=10, 3003=20 against
3001=9, 3002=11, 3003=10) and every replica of the cluster agrees, which is
what the driver's `verify` command checks.

The benchmark deliberately does **not** retry: it measures how many
transactions the system itself commits per second, so the conflict rate a skew
setting produces must stay visible in its outcome mix.

### Tests

```
go vet ./...
gofmt -l .            (must print nothing)
go test ./...
go test -run TestOverRealSockets ./internal/driver   (loopback TCP smoke test)
```

**The baseline test.** `internal/driver/baseline_test.go` is the guard on the
rule that a bonus feature must not change the original output. `tests\baseline`
holds the reports of `testcases.csv`, `demo.csv` and `testcases_new.csv` as the
binary printed them before the consistency levels (section 7) and the blocking
termination protocol (section 5) were added — each file both at the default
window and with `--serial`. The test replays the same files through the driver
and requires the report to match line for line, after normalising the four
things two runs of the same code genuinely disagree about: wall-clock figures,
the `note: locks still held` line, ballot numbers and the entry list a new
leader carries forward, and whether a transfer had to be re-submitted past a
lock. The contended set 4 is compared in the `--serial` run only, where the
order is the file's own and no race decides the outcome.

By default the test drives the in-process deployment. Point it at a built
binary to compare the real nine-process one the same way:

```
go build -o bin\shardbank.exe ./cmd/bank
SHARDBANK_BASELINE_EXE=$PWD/bin/shardbank.exe go test -run Baseline ./internal/driver
```

The suite is **race-clean**: `CGO_ENABLED=1 go test -race -count=3 ./...`
passes with no report from the detector, and so does a `-race` build of the
binary running every set of `tests\testcases.csv` and `tests\demo.csv`. The
race detector needs cgo and a C compiler; on this machine that is the
MinGW-w64 GCC under `C:\Users\huixu3\tools\mingw64\bin`, which has to be on
`PATH` next to Go:

```
set PATH=C:\Users\huixu3\tools\go\bin;C:\Users\huixu3\tools\mingw64\bin;%PATH%
set CGO_ENABLED=1
go test -race -count=3 ./...
go build -race -o bin\shardbank.exe ./cmd/bank
```

The replica is a single-mutex state machine (see section 3): its message
handlers and its tick both take that mutex, so the timers, the two-phase
commit deadlines and the Paxos state never touch each other unguarded. The
transport gives each destination one writer goroutine fed by a channel, the
store has its own `RWMutex`, and the client keeps its leader table, its
pending requests and its latency statistics behind two mutexes.

---

## 2. Architecture

```
 client / driver process (port 9200)
        |  REQUEST / REPLY, admin RPCs
        v
 +--------------+   +--------------+   +--------------+
 | cluster c1   |   | cluster c2   |   | cluster c3   |
 | n1 n2 n3     |<->| n4 n5 n6     |<->| n7 n8 n9     |    2PC PREPARE / PREPARED
 | items 1-3000 |   |  3001-6000   |   |  6001-9000   |    COMMIT / ABORT / ACK
 +--------------+   +--------------+   +--------------+
   Multi-Paxos        Multi-Paxos        Multi-Paxos
   + lock table       + lock table       + lock table
   + WAL, bbolt       + WAL, bbolt       + WAL, bbolt
```

| package | responsibility |
|---|---|
| `internal/msg` | the single wire type, ballots, log entries, shard mapping |
| `internal/transport` | `TCP` (streaming gob over one persistent connection per directed pair) and `Mem` (in-process, used by the tests) |
| `internal/store` | bbolt wrapper: seed, get, apply deltas, import/export, modified-item set |
| `internal/node` | the replica: Paxos (`paxos.go`), execution/locks/WAL (`exec.go`), 2PC roles (`twopc.go`) |
| `internal/client` | leader tracking, retries, latency measurement, admin channel |
| `internal/testcase` | CSV parser |
| `internal/bench` | YCSB-style workload generator with a zipfian distribution |
| `internal/reshard` | hypergraph partitioner |
| `internal/driver` | set execution, F/R handling, the print functions, resharding movement, the prompt |
| `cmd/bank` | `shardbank node` and `shardbank run` |

### Message format

Every message on the wire is one `msg.Message` struct encoded with
`encoding/gob`. A single union struct (rather than an interface with registered
concrete types) keeps the decoder allocation-light and the transport trivial.
The fields that matter per message kind:

| kind | fields |
|---|---|
| `PREPARE` | `Ballot`, `CommitUpto` |
| `PROMISE` | `Ballot`, `Entries` (the whole accept log), `CommitUpto` |
| `NEW-VIEW` | `Ballot`, `Entries` (merged log with no-ops in the gaps) |
| `ACCEPT` | `Ballot`, `Seq`, `Phase`, `Second`, `Entries[0]` (the value) |
| `ACCEPTED` | `Ballot`, `Seq`, `Phase`, `Second` |
| `COMMIT` | `Ballot`, `Seq`, `Phase`, `Second`, `Entries[0]`, `CommitUpto` |
| `SYNC` / `SYNC-REPLY` | `Seq` / `Entries`, `CommitUpto` |
| `HEARTBEAT` | `Ballot`, `CommitUpto` |
| `HEARTBEAT-ACK` | `Ballot` (the leader's lease, section 7) |
| `REQUEST` | `Txn` (id, sender, receiver, amount, read-only flag, client, timestamp, consistency level) |
| `REPLY` | `Txn`, `Status`, `Balance`, `Leader`, `Ballot` |
| `2PC-PREPARE` / `PREPARED` / `ABORT-VOTE` / `COMMIT` / `ABORT` / `ACK` | `Txn`, `Seq` |
| `2PC-DECISION-REQUEST` / `2PC-DECISION` | `Txn`, `Seq` / `Txn`, `Outcome` (`"C"` or `"A"`) |
| admin | `ReqID`, `Config`, `Items`, `Values`, `Views`, `Text`, `OK`, `Balance` |

Every message additionally carries `Epoch`, the sender's flush epoch (see
section 6). A replica and the client drop any protocol message whose epoch is
not their own; administrative messages are exempt, because the flush itself is
one of them.

Cross-cluster 2PC messages are addressed to **every** replica of the target
cluster, because a cluster cannot know which replica currently leads its peer.
A replica that is not the leader forwards the message to the leader it knows,
or buffers it and triggers an election if there is none; the leader deduplicates
by transaction id.

---

## 3. Multi-Paxos inside a cluster

* A ballot is `(round, node index)`, ordered lexicographically.
* Leader election is demand-driven, exactly as the project asks: the client
  sends the first request of a set to n1 / n4 / n7, that replica sees it has no
  leader, and runs phase 1 with ballot `(1, id)`. Replicas that receive a
  request while a leader is known simply forward it (and tell the client who the
  leader is so it can retarget).
* `PROMISE` carries the replica's whole accept log. On a quorum of promises the
  new leader merges the logs, keeping for each sequence number the value
  accepted under the highest ballot, **fills every gap up to the highest
  sequence number with a no-op**, broadcasts `NEW-VIEW`, and re-runs phase 2 for
  every entry that is not yet committed.
* The leader pipelines: it assigns the next sequence number and broadcasts
  `ACCEPT` without waiting for the previous entry to be accepted or committed.
* Uncommitted `ACCEPT`s are retransmitted every 200 ms.
* A replica that notices it is behind, or that has just been recovered, pulls
  the missing entries with `SYNC`; the leader answers with every committed
  entry. This is the catch-up path used by `R(ni)`, and how a replica repairs a
  `COMMIT` it never received — see "Noticing that you are behind" below.
* Client requests are deduplicated by transaction id, so a retried request is
  answered from the reply cache instead of being executed twice.

### The (sequence, phase) log

Each entry is `(Seq, Phase, Second)`:

| phase | meaning | ordered? |
|---|---|---|
| `NOOP` | filler inserted by a view change | yes |
| `I` | intra-shard transfer | yes |
| `P` | prepare round of a cross-shard transfer | yes |
| `A` (with `AbortVote`) | a participant's standalone "receiver is locked" record | yes |
| `C` / `A` (`Second = true`) | the second round of a cross-shard transfer, reusing the sequence number of its `P` entry | no |

Ordered entries execute strictly in sequence order; `Second` entries execute as
soon as they are committed **and** their `P` entry has executed, which is what
lets a cross-shard transaction finish out of order with respect to unrelated
transactions. Because a `Second` entry never occupies a sequence number of its
own it can never create a gap in the ordered log. A `Second` entry that arrives
at a view change without its `P` entry is discarded (it can neither execute nor
hold locks).

### Noticing that you are behind

A replica is behind when the leader has decided something the replica has not
executed. Two cases hide that from a naive test, and both are repaired without
waiting for a view change:

* **The replica accepted the entry and only its `COMMIT` went missing.** The
  entry is already in its log, so its highest known sequence number equals the
  leader's commit point: measured that way it looks up to date, while it is in
  fact holding an undecided entry, executing nothing, and keeping every lock
  that entry's execution would have released. The comparison is therefore
  against `lastExec`, what the replica has *executed*, and not against
  `maxSeq`, what it has merely *heard of*. `HEARTBEAT` and `COMMIT` both carry
  the leader's `CommitUpto`, so the gap is noticed within one heartbeat period
  (60 ms). The same rule covers a replica that missed an `ACCEPT` outright, and
  a recovered replica whose single `R(ni)` `SYNC` was itself lost.
* **A `C`/`A` decision entry went missing.** A decision entry reuses the
  sequence number of its `P` entry, so it moves no commit point at all and no
  advertised number can reveal it; the follower would credit or debit nothing
  back and hold the record's lock for the rest of the set. The leader
  retransmits an `ACCEPT` it has not committed every 200 ms, and symmetrically
  a follower that has held an accepted decision entry undecided for that long
  without being told the outcome asks for it.

Both paths send the same `SYNC`, and a replica sends at most one per heartbeat
period while it is behind, so a lost `COMMIT` costs one `SYNC` and not a
stream. A heartbeat never makes an entry committed by itself: only the leader's
`COMMIT`, or a `SYNC-REPLY` — which carries only entries the leader has
committed — decides one. Nothing is sent when nothing is missing: a `--verbose`
benchmark of 3 000 cross-shard transactions logs no `SYNC` at all, and the
throughput numbers in section 9 are unchanged. The four tests in
`internal/driver/catchup_test.go` hold a `COMMIT` back from one replica — an
intra-shard entry, a participant's `P` entry, a participant's decision entry,
and one across an `F`/`R` pair whose recovery `SYNC` is lost as well — and
assert that the replica catches up, releases its locks and agrees with its
cluster with no traffic but heartbeats.

---

## 4. Locks and the write-ahead log

* The lock table is `item -> transaction id`, held in memory, exclusive locks
  only.
* The **leader** takes the locks when it decides to propose, which is also the
  order in which it assigns sequence numbers; **replicas** take them when the
  entry executes. Both therefore see the same conflicts, and the leader's view
  is a conservative superset, so a transfer the leader admitted always executes
  cleanly on the replicas.
* Intra-shard: if either record is locked the leader skips the transaction (no
  consensus instance is started, no sequence number is consumed) and replies
  `aborted` with the reason `locked` so that the client does not hang and can
  re-submit the transfer (see section 1). Otherwise it locks both, runs one
  Paxos instance, and every replica applies the transfer if the sender has
  enough money (`success`) or leaves the database untouched (`failed`),
  releasing both locks either way.
* Cross-shard: the coordinator keeps the lock on the sender and the participant
  the lock on the receiver from the `P` entry until the `C`/`A` entry executes.
* The WAL is `transaction id -> {item: applied delta}`, also in memory. The
  prepare round writes it, a commit deletes it, an abort applies the negated
  deltas and then deletes it. Keeping the lock table and the WAL in memory is
  explicitly allowed by the assignment; only the balances live in the DBMS.

---

## 5. Two-phase commit across clusters

Coordinator = the cluster holding the sender; participant = the cluster holding
the receiver.

1. The client sends `REQUEST` to the coordinator's leader. The leader checks
   that the sender is unlocked and that `balance(s) >= amt`; otherwise it
   answers `aborted` / `failed` immediately, without consensus.
2. It locks the sender, assigns sequence number `s`, broadcasts
   `ACCEPT(b, s, P, m)` inside its cluster and `2PC-PREPARE(t, m)` to the
   participant cluster. When the `P` entry commits, every coordinator replica
   debits the sender, writes the WAL undo record and keeps the lock.
3. The participant's leader checks the lock on the receiver. Free → lock it, run
   `ACCEPT(b, s', P, m)`, and on commit every replica credits the receiver, writes
   its WAL record, and the leader sends `2PC-PREPARED`. Locked → run
   `ACCEPT(b, s', A, m)` and send `2PC-ABORT-VOTE`.
4. The coordinator commits when it has both `PREPARED` and its own executed
   `P` entry; it aborts on an abort vote, on its own prepare failing (the sender
   turned out to be short after all), or after 2 s without `PREPARED`. Either
   way it replicates the decision as a `C` or `A` entry **at the same sequence
   number** as the `P` entry, then sends `2PC-COMMIT` / `2PC-ABORT` to the
   participant and the reply to the client. The abort message is skipped when
   the participant is the one that voted to abort.
5. The participant replicates the same decision at its own `P` sequence number,
   releases its lock (commit) or undoes through the WAL and releases (abort),
   and acknowledges. The coordinator resends the decision every 500 ms until the
   acknowledgment arrives. Between its `PREPARED` and the decision the
   participant is *in doubt*; what it does there is the next section.

So each involved replica appends exactly two entries per cross-shard
transaction, one after the prepare phase and one after the decision.

### The termination protocol: an in-doubt participant blocks

A participant that has voted `PREPARED` is **in doubt**: the coordinator may
already have committed, so nothing the participant can observe locally tells it
what happened. It therefore never decides on its own. It keeps the locks the
prepare round took, keeps its WAL record, and runs a termination protocol until
somebody tells it the answer. That is the blocking behaviour two-phase commit is
famous for, and it is what makes the protocol safe.

* **The participant asks.** From the moment its leader sends `PREPARED` it arms
  a timer. If no decision has arrived after `--decision-retry` (500 ms by
  default) the leader broadcasts `2PC-DECISION-REQUEST(t)` to **every** node of
  the coordinator cluster, and repeats it at that rate for as long as the doubt
  lasts. In a healthy run the decision arrives in a few milliseconds and not one
  request is ever sent.
* **Any coordinator node that knows the outcome answers**, leader or not: it
  looks for a committed `C` or `A` entry for `t`, or for the checkpointed
  outcome in its client reply cache, and replies `2PC-DECISION(t, C|A)`.
  Knowing the answer does not take a quorum, so a single recovered replica is
  enough to release a stranded participant. The participant then runs the
  ordinary `C`/`A` consensus round in its own cluster and acknowledges as usual.
* **A coordinator node that has a `P` entry but no decision treats the request
  as a pending request.** If it is the leader it resolves the in-doubt entry
  (below). If the cluster has no leader — which is exactly the state a whole
  coordinator cluster comes back in, because leadership here is demand-driven
  and no client request has arrived since the recovery — the node starts its
  election timer, so the inquiry alone wakes the cluster. A node that has never
  heard of `t` stays silent: answering "abort" would be wrong, because it may
  simply be the replica that missed the prepare round while a majority of its
  cluster committed the `C` entry.
* **A coordinator leader resolves an in-doubt `P` entry by aborting it**, and
  that is safe. A 2PC `COMMIT` is only ever sent after the `C` entry has been
  committed by a majority of the coordinator cluster, and any entry a majority
  committed appears in the log a new leader merges from its promise quorum (the
  two majorities intersect). So a leader that finds a `P` entry with no `C`
  entry can be certain that no `C` entry was committed, therefore that no
  `COMMIT` was ever sent, and therefore that nobody — neither the participant
  nor the client — has been told the transaction committed. Aborting cannot
  contradict anything. If instead it finds a committed `C` entry, it re-sends
  the `COMMIT`.
* **A view change re-arms the deadline.** A `PREPARED` vote is sent once, to
  the leader that asked for it, so a new leader will never see the vote the
  previous one was waiting for. On becoming leader a replica therefore re-arms
  the deadline of every in-doubt coordinator entry to *now*, and the ordinary
  rule decides on the next tick: commit if the vote is already in and its own
  prepare succeeded, abort otherwise. The plain coordinator timeout (2 s without
  a `PREPARED`) still covers the case where the participant never answers at
  all.
* **A participant leader that fails hands the doubt on.** The prepared state
  lives in the replicated log, so the replica that takes over inherits it and
  picks the inquiry up straight away, without waiting out a retry period first.
  An in-doubt entry is also a *demand* for a leader in its own right: elections
  are demand-driven, and no message will ever arrive to create that demand,
  because the transaction that raised it is already in the replica's own log.
  A replica holding one therefore schedules an election when its leader goes
  quiet, exactly as it would for a buffered client request.
* **A coordinator cluster that never regains a majority** leaves the participant
  asking at the retry rate — bounded traffic — and holding its locks for the
  rest of the test set. The client gets no reply, as it would from any dead
  cluster, and the driver's "locks still held" note (section 6) reports it. The
  flush that starts the next set clears everything.

The four tests in `internal/driver/indoubt_test.go` cover this: a participant
that must not resolve its doubt for five seconds and is then released by an
abort the recovered coordinator cluster elects a leader purely to decide; the
same story where the coordinator *had* committed and a single recovered replica
answers `C` out of its reply cache (a unilateral abort would have destroyed a
unit of money here); a participant whose own leader fails mid-doubt; and demo
set 2, where the participant never prepares at all and the coordinator's 2 s
timeout still aborts, leaving no lock behind.

---

## 6. Failures, recovery and flushing

* `F(ni)` marks the replica disconnected: it drops every protocol message,
  sends nothing, and **stops its timers** so its ballot cannot grow while it is
  away. Administrative messages are still answered, which is what lets
  `PrintBalance` show a stale replica (`n4: 8, n5: 8, n6: 10`).
* `R(ni)` clears the flag, forgets any leadership, and issues a `SYNC` so the
  leader ships every committed entry; the replica then replays them in sequence
  order and its database catches up. That `SYNC` is sent once and never
  retried, so if it is lost the recovered replica is repaired by the heartbeat
  rule of section 3 instead — which it also needs when it had already accepted
  an entry before it was disconnected, because then its log is as long as the
  leader's and only its execution point is behind.
* `R(ni)` also unblocks a cluster that had lost its majority. The leader keeps
  retransmitting its uncommitted `ACCEPT`s every 200 ms, so the replica that
  comes back accepts them, the pending instance reaches a quorum, executes, and
  **every lock it held is released** — including the second round of a
  two-phase commit whose coordinator had already timed out and decided to
  abort, which the participant then applies through its WAL. The records are
  usable again in the same set. The two tests named
  `...LocksAreReleasedWhenAClusterRegainsItsMajority` in
  `internal/driver/recovery_test.go` assert this for the intra-shard and for
  the cross-shard path.
* The driver keeps the ordering the assignment requires: it processes all the
  transactions before an `F`/`R` to completion, applies the command, waits
  150 ms, and only then starts the next segment.
* The `Live Nodes` column is applied at flush time — the nodes it does not list
  start the set disconnected. It is also given to the client, which then does
  not waste retries on replicas that were never connected. Failures caused by
  `F(ni)` during a set are *not* told to the client: finding the new leader is
  the retry mechanism's job.
* **FLUSH** happens before every set: each node recreates its bbolt file with
  every item back at 10 units, and drops its log, lock table, WAL, reply cache,
  view records, leadership and ballot. The client resets its leaders (back to
  n1/n4/n7), its statistics, its transaction history and the shard mapping
  (any resharding overrides are discarded).
* **The flush opens a new epoch.** Dropping the state is not enough on its own:
  a message of the previous set can still be queued in the network or in a
  send buffer when the flush happens — a 2PC `PREPARE`/`PREPARED`/`COMMIT`/
  `ABORT`/`ACK` between two cluster leaders, a retransmitted `ACCEPT` or
  `COMMIT`, a `SYNC-REPLY`, a late client reply — and the receiver would take
  it for work of the *new* set. That is a real invariant violation, not a
  cosmetic one: a stale `2PC-PREPARE` makes the participant cluster elect a
  leader, lock the receiver and credit it, so the system total becomes 90 001
  and a lock is left held by a transaction that no longer exists.

  The driver therefore increments an epoch counter on every flush and passes it
  in the flush's `Config`, so every replica and the client agree on it. Every
  message carries the sender's epoch and a receiver drops any message that does
  not carry its own, counting the drop (`--verbose` logs each one; the `status`
  command prints `epoch=` and `stale=` per replica and for the client). A
  replica that is disconnected is flushed too — administrative messages are
  never dropped — so it re-joins the current epoch as soon as `R(ni)`
  reconnects it. The retransmission loops produce no old-epoch traffic after a
  flush either, because the flush already clears the pending `ACCEPT` set and
  the 2PC coordinator and participant tables. The three tests named
  `...IsNotReplayedIntoTheNextSet` / `TestTheFlushEpochSurvivesAFailedReplica`
  in `internal/driver/epoch_test.go` hold a message back across a flush and
  assert this.
* After the last segment of a set the driver waits (up to 4 s) for the replicas
  to release every lock. Without this, a client that exhausts its retry budget
  while a two-phase commit is still resolving could observe a coordinator that
  has debited the sender but has not yet run its abort round. If locks are still
  held after the wait the driver prints a note. That happens when a cluster
  lost its majority while one of its transactions was in flight and no replica
  came back before the end of the set, so the leader could never commit the
  pending instance.

---

## 7. Multiple consistency levels (bonus 1)

Every transaction carries the consistency level it wants. The three levels are
**opt-in**: a transaction gets one only by naming it, and a row that names none
runs at the level the driver was given by `--default-consistency`, which is
*unspecified* — the behaviour the project specification asks for and the
behaviour of every earlier section of this document.

That is a deliberate rule, not an accident of the defaults. **A bonus feature
must not change the original output.** The three supplied test files name no
level anywhere, so a plain `run --tests ... --auto` never touches any of the
code paths below and prints exactly what it printed before this section
existed — same lines, same values, same wording. `internal/driver/baseline_test.go`
holds that in place (section 1, *Tests*).

Under the unspecified level:

* a **read** is answered by the leader of the record's cluster, out of its own
  committed state, once its log has drained and the record is unlocked — no
  consensus round and no leadership check;
* a **write** replies once its entry has committed and executed.

### Syntax

The specification's spelling: the level is the last field of the command.

```
(1001, 3001, 1, linearizable)     transfer
(1001, 3001, 1, sequential)
(1001, 3001, 1, eventual)
(1002, linearizable)              read
(1002, sequential)
(1002, eventual)
-1002, sequential                 the alternate read spelling takes one too
(1001, 3001, 1)                   no level: --default-consistency applies,
                                  and by default that is the specification's
                                  own behaviour
```

The level is case-insensitive, and an unknown one is a parse error rather than a
silent fall-back to the default. Only the three named levels may be spelled: a
row asks for the unspecified level by leaving the field out. Two more places
name a level:

```
shardbank.exe run --tests tests\testcases.csv --auto --default-consistency sequential
bench --n 9000 --read 30 --cross 20 --window 64 --consistency eventual
```

### What each level promises

| level | reads | writes |
|---|---|---|
| *(none named)* | the cluster leader, from committed state | reply after the entry has committed **and executed** |
| `linearizable` | as above, and only after the leader has confirmed it still leads | as above |
| `sequential` | any replica of the cluster, from its own executed state | as above |
| `eventual` | as sequential | reply `accepted` as soon as the leader has appended the entry and broadcast `ACCEPT` |

**`linearizable`** is the behaviour of every earlier section plus the one thing
the specification leaves out: the leader proves it is still the leader before it
answers a read. A leader that has been partitioned away still believes it
leads, and reading out of its own database would hand the client a value a
newer leader has already changed. Asking for that guarantee costs something —
a leader that cannot produce it answers nothing at all — which is why it is an
opt-in level rather than the default.

The proof is a lease. Every message a follower only sends while it has promised
nothing higher — a `PROMISE`, an `ACCEPTED` for the current ballot, or the new
`HEARTBEAT-ACK` — is recorded against that follower. The read is served when a
**majority of the cluster, counting the leader itself, has been recorded within
the last heartbeat period** (60 ms). One heartbeat is a safe window because an
election only begins after a full election timeout of silence from the leader
(300 ms), so no rival can have been elected inside it; the two majorities also
intersect, so a follower that recognised our ballot cannot simultaneously have
promised a higher one. Under load the pipeline's own `ACCEPTED`s keep the
records fresh and the check costs nothing.

If the window has lapsed — an idle cluster, or a leader that has genuinely lost
contact — the read sends **one heartbeat round of its own** and waits for the
answers. That is the "quick round trip", and on loopback it is well under a
millisecond. A leader that still cannot confirm itself before the 800 ms read
deadline answers **nothing**: guessing would break the promise the level makes,
and silence is what a partitioned leader looks like from outside anyway. The
client's timeout moves it to another replica, and the refusal is not cached, so
the same read is served the moment the leader recovers its majority.

**`sequential`** hands the read to whichever replica the client picked — round
robin over the cluster, so consecutive reads of a set genuinely visit different
replicas — and that replica answers out of its own executed state without
waiting for anything. What it has executed is always a *prefix* of the one total
order its cluster agreed on, so the answer may be behind the leader's but never
disagrees with it about the order things happened in. A locked record is read as
it stands: the lock means a prepare entry has committed and executed here while
its decision has not, so the value on show is the prepared one, already part of
the agreed prefix and not a half-written state. Writes are unchanged — only
reads are relaxed.

**`eventual`** relaxes writes too. The leader takes the locks, assigns the
sequence number and broadcasts `ACCEPT` exactly as before, and then answers the
client `accepted` without waiting for the quorum. Consensus and execution run
behind the reply. The real outcome lands in the same exactly-once reply cache
every replica keeps, where two things pick it up: a later read of the record,
and the driver, which asks every replica at the end of the set what became of
the transactions the client was only told `accepted` for. The set report shows
both:

```
  (1001, 1002, 1, eventual) -> accepted (10ms, n1) -> success
  set wall time 2.318s, 0/7 committed, 5 accepted (3 success, 2 unknown)
```

Both of those extras — the `-> outcome` on the line and the `, N accepted (...)`
on the summary — appear only when the set actually produced an `accepted` reply,
so a run with no `eventual` row prints neither.

`unknown` is the honest answer when no replica ever recorded an outcome, which
happens when the cluster lost its majority before the entry could commit.

Because "accepted" is what the client actually waited for, `Performance` and the
benchmark count accepted writes alongside committed ones in the throughput
figure, and say `completed txn/s` rather than `committed txn/s` to admit it.
When no write was accepted early — which is every run at the other levels — the
count is zero, the figure is unchanged and the line still reads
`committed txn/s`.

### Cross-shard transfers

A cross-shard transfer takes a level like any other. Under `eventual` the
coordinator answers once its own prepare entry has been accepted and the
`2PC-PREPARE` is on its way, so the client is released before either cluster
has voted; the two-phase commit then runs to completion behind the reply, and
its outcome is observed the same way. Under the other two levels the reply waits
for the 2PC outcome, as in section 5.

### The three levels on one test set

Set 2 of `testcases.csv` shows all three at once. Its two clusters each lose
their majority mid-set (`F(n2)` leaves c1 with n1 alone, `F(n5)` leaves c2 with
n4), and its last two rows are reads of records those crippled leaders hold.

```
(no flag: the specification's own behaviour)
  (1005, 1006, 1)        -> noreply (4002ms, -)
  (3004)                 -> 10
  (1005)                 -> 10
  set wall time 9.958s, 3/7 committed

--default-consistency linearizable
  (1005, 1006, 1)        -> noreply (4022ms, -)
  (3004)                 -> noreply
  (1005)                 -> noreply
  set wall time 16.370s, 3/7 committed

--default-consistency sequential
  (3004)                 -> 10 (n4)
  (1005)                 -> 10 (n1)
  set wall time 10.337s, 3/7 committed

--default-consistency eventual
  (1001, 1002, 1)        -> accepted (40ms, n1) -> success
  (1005, 1006, 1)        -> accepted (3ms, n1) -> unknown
  (3004)                 -> 10 (n4)
  set wall time 2.503s, 0/7 committed, 5 accepted (3 success, 2 unknown)
```

With no flag the leaders answer 10 out of their own committed state, which is
what the specification asks for and what this project printed before section 7
existed. Under `linearizable` the same two leaders cannot reach a majority, so
they refuse the reads — correctly, because with no quorum they cannot know
whether someone else has moved the record on; that is the guarantee the level
adds and the price it charges. Under `sequential` and `eventual` an arbitrary
replica answers 10 straight away and names itself, which is a true prefix of its
cluster's order and is exactly the trade those levels name. Under `eventual` the
whole set finishes in 2.5 s instead of 16.4 s, because the two transfers whose
cluster lost its quorum are acknowledged instead of being waited on — and the
end-of-set report is where their `unknown` fate shows up.

The serving replica is named on a read line only when the level makes it
informative, that is under `sequential` and `eventual`. At the other two levels
the leader is always the one that answers, so the line stays as it was.

### Measured

Nine replica processes plus the client on loopback, 9000 transactions per run,
window 64. This machine is shared with other work, so each figure is the
**median of interleaved repetitions** — five per level for the mixed workload,
three for the read-heavy one — rather than a single run.

Mixed workload, 30 % read-only and 20 % of the transfers cross-shard:

| level | throughput (txn/s) | median latency | spread over the five runs |
|---|---|---|---|
| `linearizable` | 6 021 | 6.42 ms | 2 937 – 12 520 |
| `sequential` | 5 923 | 6.13 ms | 4 654 – 11 184 |
| `eventual` | 6 855 | 4.06 ms | 6 644 – 8 285 |

Read-heavy workload, 70 % read-only and 20 % of the transfers cross-shard
(throughput here is reported as replies per second, since a read commits
nothing):

| level | replies/s | median latency |
|---|---|---|
| `linearizable` | 12 219 | 4.12 ms |
| `sequential` | 12 981 | 3.06 ms |
| `eventual` | 16 529 | 2.54 ms |

Three things are worth reading out of these numbers.

* **Relaxing reads pays off in proportion to how many reads there are.** At 30 %
  reads `sequential` and `linearizable` are indistinguishable; at 70 % reads
  `sequential` is about 6 % ahead on throughput and a full millisecond ahead on
  median latency, because the reads stop queueing behind one leader.
* **Relaxing writes pays off everywhere**, and it is the bigger effect:
  `eventual` takes roughly a third off the median latency in both mixes,
  because the reply no longer waits for a round trip to a quorum plus the
  execution of every entry ahead of it.
* **The relaxed levels are far steadier.** `linearizable` swings between 2 937
  and 12 520 txn/s on a busy machine while `eventual` stays inside 6 644 – 8 285.
  Waiting for consensus means inheriting every scheduling delay in the cluster;
  answering on the local append does not.

The bonus target of 1 000 read-write transactions per second per cluster is met
at every level.

## 8. The required functions

* **PrintBalance(id)** — asks every replica of the item's cluster in parallel
  and prints `n4: 8, n5: 8, n6: 10`.
* **PrintDB** — one command, all nodes queried in parallel. It prints, per
  replica, the balance of every item modified during the current set (the union
  over all replicas, so a lagging replica is visible), then the per-shard totals
  taken from the most up-to-date replica of each cluster and the system total.
* **PrintView** — collects the `NEW-VIEW` records every replica kept for the
  current set and prints one line per message with its parameters: ballot,
  cluster, leader, number of entries, which sequence numbers were filled with
  no-ops, which replicas received it, and the log the new view installed.
* **Performance** — throughput and latency measured *at the client*, from the
  moment a transaction is first sent to the moment its final reply arrives
  (a transfer re-submitted after a lock conflict counts once, and its latency
  covers the whole sequence): number submitted, replies received, committed,
  wall time, committed transactions per second, and mean / median / p99 / max
  latency. An `eventual` set adds a line naming how many writes were answered
  `accepted` and what became of each of them (section 7).
* **printall** — reprints the report of the set that ran last, exactly as
  `--auto` prints it: the results of every row, PrintDB, PrintView, Performance
  and the invariant check. The report is rendered once, when the set completes,
  and printall writes that buffer out again verbatim — byte for byte the block
  `--auto` emitted, with no live re-query. The prompt and an automatic run
  therefore cannot say different things about the same set, and neither can the
  two halves of one report: the whole of it is one reading of the deployment,
  taken at one instant, rather than stored results next to fresh queries
  (section 1).
* **PrintReshard** — runs the resharding function over the recorded transaction
  history, prints the moved records as `(2007, c1, c2)` triplets, then performs
  the movement.
* **Benchmark** — `bench --n N --read P --cross P --skew S --window W --seed X
  --consistency LEVEL`.
* **verify** / **status** — extra debugging commands: the global balance
  invariant and a per-replica leader/ballot/lock summary.

### The benchmark

A YCSB-style generator with the three required knobs:

* `--read P` — percentage of read-only transactions.
* `--cross P` — percentage of the read-write transactions that cross shards.
* `--skew S` — 0 gives a uniform distribution; larger values use the YCSB
  zipfian generator with theta = S, so that the probability of record *i* is
  proportional to 1/(i+1)^theta and a handful of hot keys attract most of the
  traffic (raising the conflict rate). One zipfian stream is kept per cluster so
  that the intra/cross ratio stays exactly as configured while hot spots still
  form.

and a fourth knob for this project's first bonus:

* `--consistency LEVEL` — the level every generated transaction runs at
  (section 7). It defaults to `--default-consistency`.

The benchmark flushes the system, warms the leaders up (one cheap
read per cluster, so the elections are not counted), then submits the workload
with `--window` transactions in flight and reports the outcome mix, throughput
and latency. An `eventual` run waits for the locks to clear before it asks the
replicas what became of the writes it acknowledged early, and reports that too.

### Resharding

`PrintReshard [n]` models the last *n* transactions (all of them by default) as
a hypergraph: vertices are the data items that were touched, hyperedges are the
transactions. Read-only requests are single-vertex edges and are dropped, since
they carry no locality information. A hyperedge is *cut* when its vertices do
not all live in the same cluster — exactly the condition that forces the
expensive two-phase commit path — so the objective is to minimise the number of
cut edges.

The partitioner starts from the current mapping (never from scratch, so
untouched items stay where they are) and runs Fiduccia-Mattheyses style passes:
in each pass every vertex is examined in id order and moved to the cluster that
removes the most cut edges, provided the destination shard stays within the
balance tolerance. Passes repeat until a pass makes no move (at most 8).

The balance constraint is applied to the **full shard sizes** — how many of the
9000 items each cluster holds, untouched ones included — with a 10 % tolerance.
Constraining only the touched vertices would refuse obviously good moves
whenever a workload happens to concentrate on one shard.

The movement itself is offline and centralised in the driver: export the
balances from the source cluster, import them on every replica of the
destination cluster, delete them at the source, and publish the new mapping to
every node and to the client. `PrintReshard` prints, for example:

```
PrintReshard: 7 transactions, 7 touched items, cross-shard 3 -> 0
  (3001, c2, c1)
  1 record(s) relocated and the shard mapping updated on every node
```

after which `(3001, 2, 1)` — previously a cross-shard transfer — is handled by
c1 as a plain intra-shard transaction. The integration test
`TestReshardingTurnsACrossShardTransferIntoAnIntraShardOne` asserts exactly that.

---

## 9. Timers and measured performance

| timer | value |
|---|---|
| replica tick | 20 ms |
| election timeout (leader presumed dead) | 300 ms |
| election stagger per replica index | 40 ms |
| leader heartbeat | 60 ms |
| `ACCEPT` retransmission | 200 ms |
| 2PC coordinator waiting for `PREPARED` | 2 s |
| 2PC decision resend until `ACK` | 500 ms |
| read-only request waiting for the log to drain | 800 ms |
| leadership lease an explicitly `linearizable` read needs (= one heartbeat) | 60 ms |
| termination protocol: in-doubt participant re-asking (`--decision-retry`) | 500 ms |
| client per-attempt timeout / attempts | 1 s / 4 |
| admin request timeout | 3 s |
| client lock-conflict backoff (jittered), re-submissions | 10 ms doubling to 200 ms, 8 |

Measured on this machine (Windows 11, 9 replica processes plus the client on
loopback, `--items 9000`, `bbolt` with `NoSync`), 9000 transactions per run, at
the default level. Section 7 compares the three opt-in levels; these
figures were taken on an otherwise idle machine and a busy one halves them, so
treat them as the shape of the curve rather than a constant:

| workload | window | throughput (committed txn/s) | per cluster | mean latency |
|---|---|---|---|---|
| 100 % intra-shard | 64 | 20 444 | 6 815 | 3.04 ms |
| 100 % intra-shard | 128 | 20 590 | 6 863 | 5.93 ms |
| 50 % read-only, rest intra-shard | 64 | 17 819 (35 773 replies/s) | 5 940 | 1.69 ms |
| 20 % cross-shard | 64 | 14 915 | 4 972 | 4.17 ms |
| 100 % cross-shard | 64 | 8 030 | 2 677 | 7.73 ms |
| 20 % read, 30 % cross, skew 0.9 | 64 | 12 249 | 4 083 | 2.96 ms |

Set 10 of `testcases.csv` (300 intra-shard transfers spread over the three
clusters) commits all 300 in 0.063 s.

The bonus target — 1 000 read-write transactions per second per cluster — is met
with a wide margin on every mix. The main reasons are the pipelining leader
(sequence numbers are handed out without waiting), the streaming gob transport
(one persistent connection per directed pair, fire-and-forget sends, writes
coalesced before each flush), and one bbolt write batch per committed entry with
`NoSync` enabled.

**Durability trade-off.** `NoSync` means bbolt does not `fsync` on every commit,
so an operating-system crash could lose the tail of the balance updates. The
assignment's failure model is fail-stop with in-memory recovery (a failed node
keeps running and catches up through `SYNC`), and the whole system is flushed
between sets, so nothing in the tests depends on crash durability. A production
deployment would either turn `NoSync` off or group-commit with an explicit
`Sync` per batch.

---

## 10. Results of the supplied test files

`shardbank.exe run --tests tests\testcases.csv --auto` — every set preserves the
global balance invariant (90 000 units) and every up-to-date replica of a
cluster agrees on every modified item.

| set | outcome |
|---|---|
| 1 | 1001=9 1002=11 on n1–n3, 3001=9 3002=11 on n4–n6, 6001=9 6002=11 on n7–n9; both reads return 11 |
| 2 | after `F(n2)` c1 has one live replica and after `F(n5)` c2 has one, so `(1005,1006,1)` and `(3003,3004,1)` get no reply. The two reads still answer 10 and 10: the leader serves them from its own committed state, which is what the specification asks for. `--default-consistency linearizable` is the level at which they get no reply either, because a leader with no majority cannot confirm that it still leads (section 7) |
| 3 | `F(n9)`, `R(n9)` (n9 catches up and matches n8), `F(n7)` → c3 elects n8 under ballot (2,8) with a 5-entry new view; 7/7 transfers commit |
| 4 | serial: success, success, success, failed (3001 has 9 < 10). Concurrent: `(3001,3003,10)` wins the race for 3001, so `(3001,3002,1)` is skipped, re-submitted, and then fails on the emptied balance: 3001=0 3002=10 3003=20 3004=0 3005=11 3006=19 |
| 5 | three cross-shard transfers with two of three replicas live per cluster: 1001=9 3001=11, 3002=9 6001=11, 6002=9 1002=11; n3/n6/n9 stay at 10 |
| 6 | 12/12 transfers commit while n3, n6 and n9 fail one after the other |
| 7 | `F(n4)` leaves c2 without a majority, so the cross-shard transfers into it abort by coordinator timeout after 2 s; `F(n7)` does the same to c3 |
| 8 | all three leaders fail in turn; c1, c2 and c3 each elect a new leader (6 new-view messages) and 5/5 transfers commit |
| 9 | seven transfers crowded onto a handful of records: 7/7 commit in both modes; 1=11 2=12 3=9 4=9 5=9 6=9 on n1–n3 and 3001=11 on n4–n6. Each concurrent transfer needs at most one re-submission; with `--retry-locked 0` typically only one to three of the seven get through |
| 10 | 300 intra-shard transfers, 300/300 committed in 0.063 s |

`shardbank.exe run --tests tests\demo.csv --auto`

| set | outcome |
|---|---|
| 1 | six cross-shard transfers between c1/c2/c3 with two of three replicas live: 6/6 commit |
| 2 | one of the two transfers into 4001 aborts on the participant's lock and is undone through the WAL, then the client re-submits it and it commits (c2's new view shows `1:P 1:C 2:A 3:P 3:C`); after `F(n1)` and `F(n4)` c1 and c2 elect n2 and n5, `(1003,4001,1)` commits through them, and after `F(n2)` c1 has no majority so `(4001,1004,1)` aborts on the coordinator's 2 s timeout with 4001 restored. 3/4 commit, 1001=1002=1003=9 and 4001=13. No lock is left held |
| 3 | `F(n2)`, `R(n2)` — n2 catches up and agrees with n3 on every touched item; 9/9 transfers commit; the new view after `F(n1)` shows the mixed `I`/`P`/`C` log |
| 4 | single transfer, commits |

`shardbank.exe run --tests tests\testcases_new.csv --auto` (sets 1-10; the `-1002`
spelling of a read-only request is accepted throughout):

| set | outcome |
|---|---|
| 1-4, 6, 10 | identical to `testcases.csv`, set 2's reads included |
| 5 | six cross-shard transfers with two of three replicas live per cluster: 6/6 commit |
| 7 | `F(n4)`, `F(n7)` and `F(n1)` leave c2 and c3 with one replica each; the transfers into them abort by coordinator timeout and the last two get no reply. 3/6 commit: the first two both go into 3001, and the one that is skipped on the lock commits when it is re-submitted |
| 8 | `R(n2)` then `F(n1)`, `F(n4)`, `F(n7)`: c1 keeps working through the recovered n2 and every transfer that still has a quorum commits, 7/8 |
| 9 | ten transactions around `F(n2)` / `R(n2)` / `F(n2)` in c1, including cross-shard transfers to 4001: 10/10 commit |

Set 15 needs the 5×5 layout:

```
shardbank.exe run --tests tests\testcases_new.csv --auto --sets 15 --clusters 5 --per-cluster 5
```

All ten cross-shard transfers commit with exactly three of five replicas live in
each cluster; 1801 is served by c2 (n6–n10), 3601 by c3, 5401 by c4, 7201 by c5,
and the five leaders n1, n6, n11, n16, n21 are elected from the client's first
request as required.

---

## 11. Design decisions and deviations

* **Transport.** Messages are streamed as gob over one persistent TCP
  connection per directed pair rather than over `net/rpc`. The protocol is pure
  asynchronous message passing, so a request/response RPC would have forced the
  leader's pipeline to wait for acknowledgements it does not need. FIFO order
  per directed pair is preserved because each destination has a single writer
  goroutine; a full send queue drops the message, which a congested network
  would do anyway, and the protocol's retransmissions cover it.
* **Skipped transactions still get a reply, and the client re-submits them.**
  The specification says the leader "simply skips" a transfer whose records are
  locked. The transaction is indeed never proposed and consumes no sequence
  number, but the client is told `aborted` with the reason `locked` rather than
  left to time out. Because a lock conflict is transient, the client then
  re-submits the transfer as a new request, up to `--retry-locked` times (see
  section 1). Concurrency, not the retry, is what reorders a burst; the retry
  only keeps a legitimate transfer from being dropped because it lost a race.
  `--retry-locked 0` gives the plain behaviour the specification describes.
* **Read-only requests wait for the log to drain.** A read is answered once the
  leader has executed every entry it had accepted when the read arrived and the
  record is unlocked. Without those a read issued concurrently with a transfer
  could return a value the client has not been told about yet. The driver
  additionally treats a read-only row in a set as a barrier: the transfers
  submitted before it are allowed to finish first.
* **The leader proves it still leads only when the read asks it to.** A read
  that names `linearizable` is served only while a majority has recognised the
  leader's ballot within the last heartbeat period, and a leader that cannot
  confirm itself within 800 ms answers nothing rather than guessing (section 7).
  That is the guarantee the level exists to add — without it a partitioned
  leader could serve a value a newer leader has already changed — but it is
  **not** what a request that names no level gets: the specification's read is
  answered by the leader from its own state, and set 2 of `testcases.csv` must
  therefore end with two answered reads, not two refused ones. `sequential` and
  `eventual` reads skip every condition above by design.
* **Execution-time balance check on the coordinator.** The leader checks
  `balance(s) >= amt` when it admits a cross-shard transaction, but its database
  may still be behind its own pipeline. Every replica therefore re-checks at
  execution time, and if the debit cannot be applied the coordinator drives the
  transaction to abort. The client sees `failed` in that case rather than
  `aborted`.
* **Cross-cluster messages are broadcast to the whole target cluster.** A
  cluster has no way to know which replica currently leads its peer, and the
  leader may change between the prepare and the decision. Non-leaders forward or
  buffer; the leader deduplicates by transaction id.
* **The invariant check uses the most up-to-date replica of each cluster.**
  A disconnected replica is stale by construction, so summing every replica (or
  picking an arbitrary one) would report false violations.
* **`--items` is configurable** and the range mapping divides it evenly across
  `--clusters`, which is how the 5×5 layout of set 15 gets 1800-item shards.
  With the default 3 clusters the mandatory mapping (1–3000, 3001–6000,
  6001–9000) is reproduced exactly.

## 12. Known limitations

* **A cluster that never regains its majority keeps its locks.** If a leader
  locks a record, proposes, and never reaches a quorum, or if a participant is
  left prepared with no quorum to run the second round, the instance stays
  undecided and the locks stay with it. They are released as soon as the
  cluster can decide again, and a single `R(ni)` in the same set is enough for
  that (section 6); the locks survive to the next flush only when no replica
  comes back at all, which is what `testcases.csv` sets 2 and 8 do. There is
  deliberately no lock lease and no leader-side proposal timeout: releasing a
  lock while its transaction is still undecided would let a second transfer
  read a balance the first one is about to change.
* **An in-doubt participant blocks, by design.** If the whole coordinator
  cluster is unreachable, a participant that has voted `PREPARED` holds its
  locks until somebody can tell it the outcome (section 5). That is the correct
  two-phase commit behaviour and it is deliberately *not* bounded by a timeout:
  the alternative — deciding alone — can contradict a commit the coordinator
  already made. The cost is that such a set can end with locks still held, which
  the driver reports.
* **The lock table and the WAL are in memory**, as the assignment allows. Only
  the balances are in bbolt. A replica that is killed and restarted (rather than
  disconnected) therefore loses its in-flight 2PC state; the failure model of
  the project is disconnection, and `R(ni)` is handled correctly.
* **Only exclusive locks.** Read-only transactions do not take locks; they wait
  for the record to be unlocked instead.
* **The resharding movement is offline.** It assumes no transaction is in
  flight, exactly as the assignment permits.

## 13. Acknowledgments

This project was implemented with the assistance of an AI coding tool
(Anthropic's Claude), used for writing and debugging the Go implementation, the
test suite and this document. The design follows the project specification in
`docs/spec.pdf` and the Multi-Paxos, two-phase locking and two-phase commit
material from the course lectures. No other people, repositories or online
sources were consulted.
