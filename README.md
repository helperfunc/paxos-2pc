# CSE 535 Project 3 — Sharded, replicated banking system (C++23 port)

A fault-tolerant distributed transaction processing system. Data items are
range-partitioned across clusters; every cluster replicates its shard with
Multi-Paxos; transfers that span two clusters are committed with two-phase
commit layered on top of Paxos. The repository also contains a YCSB-style
benchmark and an offline hypergraph-partitioning resharder.

This is a port of the Go implementation in `../../project3`, which is the
behavioural reference: the same protocol, the same timers, the same CSV
handling, the same Print functions and the same expected outputs. Section 11
lists the places where the C++ version deliberately differs.

---

## 1. Build and run (Windows 11, no Visual Studio)

The toolchain is GCC 16.2 (MinGW-w64, winlibs) with the CMake and Ninja that
ship with it. In Git Bash:

```
export PATH="/c/Users/huixu3/tools/mingw64/bin:$PATH"
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

In `cmd.exe` the first line is
`set PATH=C:\Users\huixu3\tools\mingw64\bin;%PATH%`.

The build produces `build\shardbank_cpp.exe`. It is linked statically, so it
runs without the MinGW DLLs. The first build compiles the SQLite amalgamation,
which takes about a minute; it is a static library of its own and is not
rebuilt afterwards.

### Running a test file

```
build\shardbank_cpp.exe run --tests tests\testcases.csv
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

`help` lists every command:

| command | what it does |
|---|---|
| `next` / `skip` | run, or skip, the next test set |
| `printbalance <id>` | balance of one item on every replica of its cluster |
| `printdb` | balances of every item the set modified, on every node |
| `printview` | the `NEW-VIEW` messages the set exchanged |
| `performance` | throughput and latency of the last run |
| `printall` | the report of the last completed set, exactly as `--auto` printed it |
| `printreshard [n]` | reshard using the last *n* transactions, then move the records |
| `bench [options]` | run the benchmark on a freshly flushed system |
| `status` / `verify` | per-node leader/ballot/lock summary; the balance invariant |
| `help` / `quit` | this table; stop and shut the nodes down |

`printall` is a **replay**. When a set completes, the driver renders the whole
report of that set once — the heading, the outcome of every row, PrintDB,
PrintView, the Performance block and the invariant check — and keeps it. That
rendering happens in every mode, at the same point in the run; what differs is
only which of its sections go to the output. `--auto` prints all of them,
`--auto --summary` prints some of them, and the prompt prints the transactions,
because it has a command of its own for each of the rest. `printall` prints the
kept report verbatim, so it is the `--auto` block for that set **byte for
byte**: same balances, same view messages, same wall time, same order. Before
any set has finished it prints `no set has completed yet`.

It asks the nodes nothing, and that is the point: the individual commands
(`printdb`, `printview`, `performance`, `printbalance`, `status`, `verify`)
query the live system, `printall` does not. So after a `bench` — which flushes
every replica and then moves records of its own — the two legitimately differ,
and each is right about a different thing: `printdb` says what the database
holds now, `printall` says what the set did.

The replicas are child processes inside a Windows job object with
`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, so they die when the driver exits for any
reason, including Ctrl+C and a crash. Children are only ever terminated by
handle, never by image name.

### Useful flags

| flag | default | meaning |
|---|---|---|
| `--tests FILE` | `tests/testcases.csv` | test case CSV |
| `--sets 2,3,15` | all | run only these set numbers |
| `--auto` | off | run the selected sets without prompting; print PrintDB, PrintView, Performance and the invariant check after each |
| `--summary` | off | with `--auto`: shorten that report to the transactions, PrintDB and the invariant line; ignored without `--auto` |
| `--clusters K` | 3 | number of clusters |
| `--per-cluster M` | 3 | replicas per cluster |
| `--items N` | 9000 | size of the data set |
| `--window N` | 16 | maximum transactions in flight at the client |
| `--serial` | off | closed-loop client (one transaction at a time) |
| `--retry-locked N` | 8 | re-submissions of a transfer that was skipped or aborted because a record was locked; `0` disables |
| `--default-consistency LEVEL` | the specification's own read | level for rows that name none: `linearizable`, `sequential` or `eventual` (section 8) |
| `--decision-retry MS` | 500 | how often an in-doubt participant asks the coordinator cluster for the decision (section 5) |
| `--verbose` | off | protocol logging on the replicas |
| `--data DIR` | `data` | where the SQLite files live |

`--auto --summary` prints, per set, the `=== set N ===` heading with the
outcome of every row and the `set wall time ..., X/Y committed` line, then the
PrintDB block and the `invariant: ...` line — and nothing else: no PrintView,
no Performance. It is the same report, filtered: the set is rendered once, into
an ordered list of (section, text) pairs, and `--summary` selects four of the
six. Nothing is rendered a second time, so a summary line and the same line of
the full report cannot disagree, and `--auto` without `--summary` prints
exactly what it always printed, line for line, which is what the baseline suite
below checks. A whole run of `testcases.csv` fits on two screens:

```
=== set 1 ===
live nodes: n1, n2, n3, n4, n5, n6, n7, n8, n9
  (1001, 1002, 1)        -> success (43ms, n1)
  ...
  set wall time 0.046s, 3/5 committed

PrintDB: 6 modified item(s)
  n1: 1001: 9, 1002: 11
  ...
  shard totals from the most up-to-date replica of each cluster: c1=30000 c2=30000 c3=30000
  system total: 90000 (expected 90000)

  invariant: total balance preserved
```

The runs used for section 11:

```
build\shardbank_cpp.exe run --tests tests\testcases.csv     --auto
build\shardbank_cpp.exe run --tests tests\demo.csv          --auto
build\shardbank_cpp.exe run --tests tests\testcases_new.csv --auto --sets 1,2,3,4,5,6,7,8,9,10
build\shardbank_cpp.exe run --tests tests\testcases_new.csv --auto --sets 15 --clusters 5 --per-cluster 5
build\shardbank_cpp.exe run --tests tests\testcases.csv     --auto --serial --sets 4,9
build\shardbank_cpp.exe run --tests tests\testcases.csv     --auto --sets 9 --retry-locked 0
```

A replica can also be started by hand, for a multi-machine demo:

```
build\shardbank_cpp.exe node --id n4 --clusters 3 --per-cluster 3 --items 9000 ^
  --listen 127.0.0.1:9504 --peers n1=127.0.0.1:9501,...,n9=127.0.0.1:9509 ^
  --client 127.0.0.1:9500 --data data
```

Sockets are bound to `127.0.0.1` only, so Windows never asks for a firewall
exception. Node `nI` listens on port `9500 + I` (n1 → 9501 … n25 → 9525) and
the client on 9500. These ports are distinct from the ones the Go binaries and
the other two C++ ports use, so everything can run at the same time.

### Concurrent versus serial mode, and the lock-conflict retry

By default the client is **not** closed-loop: it keeps up to `--window`
transactions of a segment in flight, which is what makes the throughput numbers
in section 10 possible. The specification requires the leader to *skip* a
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
| 2PC aborted on the coordinator's 2 s timeout, or in-doubt | — | no |
| `failed`: the sender did not have the money | — | no |
| no reply at all (the cluster lost its quorum) | — | no |

Each re-submission is a **new** request with a fresh client timestamp, so the
replicas' exactly-once cache executes it instead of replaying the old reply. It
is sent after a randomised pause that starts around 10 ms and doubles up to
200 ms, and at most `--retry-locked N` (default 8) times, so the whole sequence
terminates even when a cluster has lost its majority. Latency for `Performance`
is measured over the whole sequence, from the first send to the final reply,
and the set report names the re-submissions a transfer needed:

```
  (3, 3001, 1)           -> success (57ms, n1, 2 retries)
```

Retries never cross a segment boundary: a segment is finished, and its `F`/`R`
command applied, only when every one of its transactions — re-submissions
included — has a final outcome.

`--retry-locked 0` restores the older behaviour, in which a skipped transfer is
simply reported as `aborted`. The difference is clearest on set 9 of
`testcases.csv`, seven transfers crowded onto seven records of which 1, 2 and
3001 are each touched three times:

```
--retry-locked 0 :  2/7 commit in the measured run, the rest are skipped
default          :  7/7 commit; 1 = 11, 2 = 12, 3 = 9, 4 = 9, 5 = 9, 6 = 9, 3001 = 11
--serial         :  7/7 commit, same balances
```

Retrying does not make the concurrent mode equivalent to `--serial`, because
the order in which the leader admits the burst is still the order in which the
requests happen to arrive. Set 4 of `testcases.csv` shows this: whichever of
`(3001,3002,1)` and `(3001,3003,10)` reaches the leader first takes 3001's
lock, the other is skipped and re-submitted, and then finds a balance the
winner has already changed. Money is conserved either way and every replica of
the cluster agrees, which is what the driver's `verify` command checks.

The benchmark deliberately does **not** retry: it measures how many
transactions the system itself commits per second, so the conflict rate a skew
setting produces must stay visible in its outcome mix.

### Tests

```
ctest --test-dir build --output-on-failure
```

registers four suites of the doctest binary `build\shardbank_tests.exe`:

| suite | what it covers |
|---|---|
| `unit` | the codec round trips, the CSV parser, the shard mapping for K=3 and K=5, the SQLite store, both transports, the zipfian generator, the partitioner, and the replica's state machine driven directly (locks, WAL undo, every 2PC path, new-view gap filling, the reply cache, flush, a disconnected node) |
| `system` | whole test sets: every set of all three CSVs runs in one process on the in-memory transport, through the same driver, client and node code the binary uses, asserting the balance tables of the Go tests and the invariants; plus the recovery and catch-up cases, which use the in-memory network's message filter to hold a `COMMIT` (or a recovery `SYNC`) back and then require the replica to catch up on nothing but heartbeats; the three in-doubt cases of section 5; the six consistency cases of section 8; and the three report cases, which hold `printall` to the report `--auto` printed for the set byte for byte, hold it there across a `bench` that flushes the deployment in between, and hold `--auto --summary` to being that same report with two sections left out |
| `process` | nine replica processes of the real binary over loopback TCP; it skips cleanly when the ports are busy |
| `baseline` | the regression that holds the bonus features honest: every supplied test file is replayed end to end and compared, line for line, with the report the binary printed *before* the bonus work; plus one case over the comparison itself, pinning the narrowest of its exclusions to the reads it is meant to reach |

The suites are also runnable directly:
`build\shardbank_tests.exe --test-suite=system`. Measured on this machine the
`unit`, `system` and `process` suites together take about a minute, and
`baseline` about three more.

#### The baseline suite

The two bonus features below (the termination protocol of section 5 and the
consistency levels of section 8) must not change what a plain run prints. A run
with no new flags, over a test file whose rows name no consistency level, has to
produce exactly the report the project produced before them.

`tests\baseline\` holds those reports, captured from `shardbank_cpp.exe` as it
stood at `645e158`: all three test files at the default window and again with
`--serial`, plus the five-by-five run of set 15. `test\test_baseline.cpp`
replays the same files through the driver and compares.

What it does *not* compare is the handful of things two runs of the same binary
genuinely disagree about, each blanked out by one substitution with a reason:
wall-clock figures in every shape the report writes them; the `note: locks still
held` line; ballot numbers and the entry list a new leader carried forward;
whether a transfer had to be re-submitted past a lock, and how often; which
replica of a cluster answered, and how many views a set installed — leadership
is demand-driven and the eligible replicas are staggered by 40 ms, so a
scheduling hiccup on a shared machine hands a cluster to another of its nodes;
and the outcome of a transfer that raced the client's retry budget. That last
one is the only interesting exclusion: a cross-shard transfer whose participant
cluster has no majority is resolved by the coordinator's two-second deadline
after an election, about three seconds into the client's four-second budget, so
whether the driver prints `aborted` or `noreply` — and whether the set counts
one more reply received — is decided by which of the two finishes first. The
system does the same thing either way, and every balance it produces is still
compared. Only an outcome the client waited 2.5 s or more for is treated this
way.

The same race reaches one more kind of line. A read prints no timing at all —
`  (6002)                 -> 10` — so the 2.5 s rule above cannot see it, and a
read addressed to a cluster that has been left without a majority earlier in
the same set is answered only if that cluster has a leader again before the
client's budget runs out. For those reads, and only for those, `-> noreply` and
`-> <number>` are treated as the same answer. A missing node is *not* enough: a
cluster of three that is down to two elects and answers exactly as one at full
strength does, so a read left unanswered there still fails the test. Of the
eighteen reads in `testcases.csv` this lets go of three — the two in set 2,
whose clusters are each down to a single replica, and the one in set 7
addressed to c3, which starts without n9 and then loses n7.

Everything else must match: the order of the rows, every status, every balance
in `PrintDB`, and every other line of `Performance`. Set 4 of `testcases.csv`
and of `testcases_new.csv` is compared in the `--serial` run only, where no race
decides which of its four contending transfers wins the lock.

The comparison runs in this process on the in-memory transport, with the
protocol timers and client budgets of a real run. Setting
`SHARDBANK_BASELINE_EXE` to a built binary compares the real nine-process
deployment instead, which also passes.

Since ThreadSanitizer is not available on MinGW, the defence against data races
is structural (section 2): every replica and the client hub is a single-threaded
state machine fed by an event queue, and the few tables that really are shared
between threads (the client's pending-request map, its statistics, the
transport's send queues) are small and mutex-guarded.

---

## 2. Architecture

```
 client / driver process (port 9500)
        |  REQUEST / REPLY, admin RPCs
        v
 +--------------+   +--------------+   +--------------+
 | cluster c1   |   | cluster c2   |   | cluster c3   |
 | n1 n2 n3     |<->| n4 n5 n6     |<->| n7 n8 n9     |    2PC PREPARE / PREPARED
 | items 1-3000 |   |  3001-6000   |   |  6001-9000   |    COMMIT / ABORT / ACK
 +--------------+   +--------------+   +--------------+
   Multi-Paxos        Multi-Paxos        Multi-Paxos
   + lock table       + lock table       + lock table
   + WAL, SQLite      + WAL, SQLite      + WAL, SQLite
```

| directory | responsibility |
|---|---|
| `src/common` | the binary codec, the event loop, the worker pool, the socket shim, the process shim |
| `src/msg` | the single wire type, ballots, log entries, the shard mapping |
| `src/transport` | `Tcp` (framed messages over one persistent connection per directed pair) and `Mem` (in-process, used by the tests) |
| `src/store` | the SQLite wrapper: seed, get, apply deltas, import/export, modified-item set |
| `src/node` | the replica: Paxos (`paxos.cpp`), execution/locks/WAL (`exec.cpp`), 2PC roles (`twopc.cpp`) |
| `src/client` | leader tracking, retries, latency measurement, the admin channel |
| `src/testcase` | the CSV parser |
| `src/bench` | the YCSB-style workload generator with a zipfian distribution |
| `src/reshard` | the hypergraph partitioner |
| `src/driver` | set execution, F/R handling, the print functions, the report of a set (rendered once, printed by section), resharding movement, the prompt, the in-process deployment |
| `src/main.cpp` | `shardbank_cpp node` and `shardbank_cpp run` |

### Threading model

Each replica owns an `EventLoop`: a mutex, a condition variable, a task deque
and one loop thread that also fires the 20 ms tick. The transport's reader
threads and the driver's control requests only *post* work into that queue, so
every handler and every timer of a replica runs on the same thread and the
protocol state needs no locks at all. The client hub has a loop of its own for
incoming replies; transactions may be submitted from many driver threads at
once, so its pending-request table, its leader table and its statistics are
mutex-guarded, and each waiting submitter blocks on its own condition variable.

SQLite is only ever called from a replica's loop thread.

### Message format

Every message on the wire is one `msg::Message`: a union-style struct with a
kind tag, exactly as in the Go version, encoded by hand rather than with gob.
A frame is a little-endian `uint32` length followed by the encoded message;
integers are fixed-width little-endian, strings and containers are
length-prefixed, and decoding is bounds-checked and returns
`std::expected<Message, std::string>` so a truncated or corrupt frame drops the
connection instead of reading past the buffer.

The fields that matter per message kind:

| kind | fields |
|---|---|
| `PREPARE` | `ballot`, `commit_upto` |
| `PROMISE` | `ballot`, `entries` (the whole accept log), `commit_upto` |
| `NEW-VIEW` | `ballot`, `entries` (merged log with no-ops in the gaps) |
| `ACCEPT` | `ballot`, `seq`, `phase`, `second`, `entries[0]` (the value) |
| `ACCEPTED` | `ballot`, `seq`, `phase`, `second` |
| `COMMIT` | `ballot`, `seq`, `phase`, `second`, `entries[0]`, `commit_upto` |
| `SYNC` / `SYNC-REPLY` | `seq` (executed up to) + `items` (second-round entries still wanted) / `entries`, `commit_upto` |
| `HEARTBEAT` | `ballot`, `commit_upto` |
| `HEARTBEAT-ACK` | `ballot` (the leadership lease of section 8) |
| `REQUEST` | `txn` (id, sender, receiver, amount, read-only flag, client, timestamp) |
| `REPLY` | `txn`, `status`, `reason`, `balance`, `leader`, `ballot` |
| `2PC-PREPARE` / `PREPARED` / `ABORT-VOTE` / `COMMIT` / `ABORT` / `ACK` | `txn`, `seq` |
| `2PC-DECISION-REQUEST` / `DECISION` | `txn`, `seq` / `txn`, `outcome` (`"C"` or `"A"`) |
| admin | `req_id`, `config`, `items`, `values`, `views`, `text`, `ok`, `balance`; `ADMIN-OUTCOME` adds `txn_ids` / `statuses` |

Every message also carries the flush **epoch** (section 12).

Cross-cluster 2PC messages are addressed to **every** replica of the target
cluster, because a cluster cannot know which replica currently leads its peer.
A replica that is not the leader forwards the message to the leader it knows,
or buffers it and triggers an election if there is none; the leader
deduplicates by transaction id.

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
* **Catch-up.** Every `HEARTBEAT` and `COMMIT` carries the leader's
  `commit_upto`, the sequence number it has executed up to. A replica compares
  that against **its own executed point**, not against the highest sequence
  number it has stored, because those two differ in exactly the case that
  matters: a follower that accepted an entry and then lost the `COMMIT` for it
  has the entry, so its highest stored sequence number is level with the
  leader's, while the instance itself is still undecided. Execution stalls
  there, the locks it took are never released, and nothing else in the set will
  wake it — the leader stops retransmitting an `ACCEPT` once the instance
  commits. Second-round entries get their own test: a `C`/`A` entry reuses its
  prepare entry's sequence number, so a replica can be level with the leader on
  `commit_upto` and still hold an accepted-but-uncommitted decision.
* Being behind is not by itself a symptom — under load a replica is behind for
  as long as its event queue is deep, and pulling then would only duplicate the
  `COMMIT`s already queued for it. So each of the two ways of being behind
  carries a watch on what ought to be moving (the executed sequence number, and
  the lowest second-round entry still waiting), and only a watch that has not
  moved for a whole retransmission period — as long as the leader itself waits
  before re-driving an undecided instance — counts as stalled. A stalled
  replica pulls with `SYNC` at most once per heartbeat period.
* The `SYNC` names what is missing: the sequence number the replica has
  executed, and the second-round entries it is still waiting for, which sit at
  or below that number and so are not in the tail. The leader answers with its
  committed entries past that number plus the named second-round entries, which
  keeps a pull cheap even when the log is thousands of entries long. Nothing is
  ever treated as decided because a heartbeat arrived: a heartbeat only prompts
  the question, and the answer is the leader's `SYNC-REPLY`.
* This is the catch-up path used by `R(ni)`, which issues one `SYNC`
  immediately; if that pull or its reply is lost, the heartbeat comparison
  above makes the replica ask again.
* Client requests are deduplicated by transaction id, so a retried request is
  answered from the reply cache instead of being executed twice.

### The (sequence, phase) log

Each entry is `(seq, phase, second)`:

| phase | meaning | ordered? |
|---|---|---|
| `NOOP` | filler inserted by a view change | yes |
| `I` | intra-shard transfer | yes |
| `P` | prepare round of a cross-shard transfer | yes |
| `A` (with `abort_vote`) | a participant's standalone "receiver is locked" record | yes |
| `C` / `A` (`second = true`) | the second round of a cross-shard transfer, reusing the sequence number of its `P` entry | no |

Ordered entries execute strictly in sequence order; `second` entries execute as
soon as they are committed **and** their `P` entry has executed, which is what
lets a cross-shard transaction finish out of order with respect to unrelated
transactions. Because a `second` entry never occupies a sequence number of its
own it can never create a gap in the ordered log. A `second` entry that arrives
at a view change without its `P` entry is discarded (it can neither execute nor
hold locks).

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
  re-submit the transfer. Otherwise it locks both, runs one Paxos instance, and
  every replica applies the transfer if the sender has enough money (`success`)
  or leaves the database untouched (`failed`), releasing both locks either way.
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
   `ACCEPT(b, s', P, m)`, and on commit every replica credits the receiver,
   writes its WAL record, and the leader sends `2PC-PREPARED`. Locked → run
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
   acknowledgment arrives. A participant that has voted `PREPARED` and has not
   yet been told the outcome runs the termination protocol below; it never
   decides on its own.

So each involved replica appends exactly two entries per cross-shard
transaction, one after the prepare phase and one after the decision.

### The termination protocol: an in-doubt participant blocks

A participant that has sent `2PC-PREPARED` is **in doubt**: the coordinator may
already have committed, so the participant may not decide anything by itself.
It never does. From the moment its vote goes out it arms a timer, and while the
doubt lasts its leader broadcasts `2PC-DECISION-REQUEST(t)` to **every** node of
the coordinator cluster once per `--decision-retry` (500 ms), holding the
receiver's lock and its WAL record meanwhile. That blocking is what two-phase
commit requires; the driver's `note: locks still held` line reports it and the
flush that starts the next set clears it.

A coordinator node answers a request in one of three ways:

* it **knows the outcome** — a committed `C` or `A` entry, or the checkpointed
  status in its exactly-once reply cache — and replies `2PC-DECISION(t, C|A)`,
  leader or not. A single recovered replica can therefore release a stranded
  participant with no election at all.
* it **has a `P` entry and no decision**: the request is treated as a pending
  client request. Its leader resolves the entry; a cluster with *no* leader
  starts its election timer, so the inquiry alone wakes a coordinator cluster
  that has come back and has had no client request since.
* it has **never heard of the transaction** and stays silent. Answering "abort"
  there would be wrong: it may simply be a replica that missed the prepare
  round while a majority of its cluster committed the `C` entry.

When a replica becomes leader it scans its merged log for `P` entries with no
matching `C`/`A` and adopts them:

* **As coordinator** it re-arms the deadline of each one — a `PREPARED` vote is
  sent once, to the leader that asked for it, so this view will never see the
  one the last view was waiting for — and may then decide `ABORT`. That is
  safe: a `2PC-COMMIT` is only ever sent after the `C` entry has been committed
  by a majority of the cluster, and any entry a majority committed appears in
  the promise quorum the new leader merged its log from. A leader that finds no
  `C` entry can be certain none was committed, so nobody can have been told the
  transaction committed. A view that finds an undecided decision entry already
  in its log leaves it alone rather than proposing a competing value at the same
  key, which would be exactly the Paxos violation the promise quorum rules out.
* **As participant** it takes the termination protocol over and asks at once,
  without waiting out a period. An in-doubt entry is also a demand for a leader
  in its own right: a replica holding one schedules an election when its own
  leader goes quiet, because no message will ever arrive to create that demand —
  the transaction that raised it is already in the replica's own log.

The coordinator keeps its own 2 s `PREPARED` deadline for the other direction:
the case where the participant never answers at all.

Progress is not guaranteed — a participant whose coordinator cluster never
regains a majority holds its locks for the rest of the set — and that is the
price of safety, not a defect: it is the blocking two-phase commit is famous
for. What was replaced is worse than blocking: the earlier implementation
aborted unilaterally after 3 s, which can undo a transfer the coordinator has
already committed and told the client about, and so lose money.

---

## 6. Failures, recovery and flushing

* `F(ni)` marks the replica disconnected: it drops every protocol message,
  sends nothing, and **stops its timers** so its ballot cannot grow while it is
  away. Administrative messages are still answered, which is what lets
  `PrintBalance` show a stale replica (`n4: 8, n5: 8, n6: 10`).
* `R(ni)` clears the flag, forgets any leadership, and issues a `SYNC` so the
  leader ships the committed entries it is missing; the replica then replays
  them in sequence order and its database catches up. That one pull is not the
  only chance: if it or its reply is lost, the heartbeat comparison of
  section 3 notices that the replica is stalled and asks again.
* `R(ni)` also unblocks a cluster that had lost its majority. The leader keeps
  retransmitting its uncommitted `ACCEPT`s every 200 ms, so the replica that
  comes back accepts them, the pending instance reaches a quorum, executes, and
  **every lock it held is released** — including the second round of a
  two-phase commit whose coordinator had already timed out and decided to
  abort, which the participant then applies through its WAL. The records are
  usable again in the same set. The two tests named `locks are released when a
  cluster regains its majority` in `test/test_recovery.cpp` assert this for the
  intra-shard and for the cross-shard path.
* The driver keeps the ordering the assignment requires: it processes all the
  transactions before an `F`/`R` to completion, applies the command, waits
  150 ms, and only then starts the next segment.
* The `Live Nodes` column is applied at flush time — the nodes it does not list
  start the set disconnected. It is also given to the client, which then does
  not waste retries on replicas that were never connected. Failures caused by
  `F(ni)` during a set are *not* told to the client: finding the new leader is
  the retry mechanism's job.
* **FLUSH** happens before every set: each node deletes and re-seeds its SQLite
  table with every item back at 10 units, and drops its log, lock table, WAL,
  reply cache, view records, leadership and ballot. The client resets its
  leaders (back to n1/n4/n7), its statistics, its transaction history and the
  shard mapping (any resharding overrides are discarded). The flush also bumps
  the **epoch** that voids messages still in flight from the previous set
  (section 12).
* After the last segment of a set the driver waits (up to 4 s) for the replicas
  to release every lock. Without this, a client that exhausts its retry budget
  while a two-phase commit is still resolving could observe a coordinator that
  has debited the sender but has not yet run its abort round. If locks are still
  held after the wait the driver prints a note. That happens when a cluster
  lost its majority while one of its transactions was in flight and no replica
  came back before the end of the set, so the leader could never commit the
  pending instance.

---

## 7. The required functions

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
  latency. An eventual-consistency write (section 8) is counted as completed
  when the leader accepted it, and adds a line naming what became of the writes
  it answered early.
* **PrintReshard** — runs the resharding function over the recorded transaction
  history, prints the moved records as `(2007, c1, c2)` triplets, then performs
  the movement.
* **Benchmark** — `bench --n N --read P --cross P --skew S --window W --seed X
  [--consistency linearizable|sequential|eventual]`.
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

The benchmark flushes the system, warms the leaders up (one cheap read per
cluster, so the elections are not counted), then submits the workload with
`--window` transactions in flight and reports the outcome mix, throughput and
latency.

### Resharding

`printreshard [n]` models the last *n* transactions (all of them by default) as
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
every node and to the client. `printreshard` prints, for example:

```
PrintReshard: 7 transactions, 7 touched items, cross-shard 3 -> 0
  (3001, c2, c1)
  1 record(s) relocated and the shard mapping updated on every node
```

after which `(3001, 2, 1)` — previously a cross-shard transfer — is handled by
c1 as a plain intra-shard transaction. The integration test `resharding turns a
cross-shard transfer into an intra-shard one` asserts exactly that.

---

## 8. Consistency levels (bonus 1)

A transaction may name the consistency level it wants, as the last field of the
command, in any of the shapes a command takes:

```
1,"(1001, 1002, 1, eventual)","[n1, n2, n3]"
 ,"(1002, sequential)",
 ,"-1002, linearizable",
```

`--default-consistency LEVEL` sets the level for rows that name none, and
`bench --consistency LEVEL` runs the benchmark at one. **The supplied test files
name no level anywhere**, so every command in them runs at the default -- and
the default is the specification's own behaviour, which is why section 11's
results are exactly what they were before this section existed and why
`test\test_baseline.cpp` holds them there.

| level | a read | a write |
|---|---|---|
| *unnamed* | the leader answers from its own committed state, no consensus | replies once it has committed and executed |
| `linearizable` | the leader answers only while it can prove it still leads | as above |
| `sequential` | any replica answers from its own executed state | as above |
| `eventual` | as `sequential` | replies `accepted` once the entry is appended and its `ACCEPT` broadcast |

**Unnamed** is the level of the project specification: the leader of the cluster
returns the balance from its state, without consensus and without a leadership
check. It is never spelled in a test file -- leaving the field out is how a row
asks for it -- and it is the default of `--default-consistency`, so the three
opt-in levels cannot change what a plain run prints.

**`linearizable`** adds the part the specification leaves out: the leader proves
it still leads before answering. Every message a follower only sends while it
has promised nothing higher -- a `PROMISE`, an `ACCEPTED` for the current
ballot, or the new `HEARTBEAT-ACK` -- is recorded against it, and a read is
served only while a majority has been recorded within the last *heartbeat*. One
heartbeat is a safe window because an election needs a full election timeout of
silence from the leader first (60 ms against 300 ms), so no rival can have been
elected inside it. A lapsed window makes the read send one heartbeat round of
its own and wait; a leader that still cannot confirm itself by the read deadline
answers **nothing** rather than guessing, and does not cache the refusal, so it
can serve the same read the moment it regains its majority. The lease is
computed lazily, so a read that did not ask for it does not pay for it.

That is the difference set 2 of `testcases.csv` would show: after `F(n2)` and
`F(n5)` those leaders have no majority, so a `linearizable` read there is
answered by nobody, while the read the file actually asks for -- the unnamed
one -- is answered `10` from the leader's own database.

**`sequential`** hands a read to any replica, picked round robin, which answers
from its own executed state without waiting. That state is always a prefix of
the one total order the cluster agrees on, so the answer may be behind the
leader's but never disagrees with it about the order things happened in. A
locked record is read as it stands: the lock means a prepare entry has committed
and executed here while its decision has not, so the value on show is the
prepared one, already part of the agreed prefix and not a half-written state.
The client does not learn who leads from such a reply -- its sender says nothing
about that, and believing it would point every later write at a follower -- and
the set report names the replica that answered, because which replica it was is
part of the answer:

```
  (1002, sequential)     -> 10 (n2)
```

**`eventual`** relaxes writes too: the leader replies `accepted` once it has
appended the entry and broadcast its `ACCEPT`, and consensus and execution run
behind the reply. A cross-shard transfer is answered once the coordinator's
prepare entry is accepted. Nothing is written to the exactly-once cache at that
point, so the real outcome still overwrites it later; a subsequent read finds it
there, and so does the driver, which asks every replica for it (`ADMIN-OUTCOME`)
once the set has settled and prints both:

A whole set of them, as the binary prints it (the two transfers were answered
before consensus, and the sequential read that follows landed on a replica that
had not executed the first one yet -- exactly the staleness the level allows):

```
=== set 99 ===
live nodes: n1, n2, n3, n4, n5, n6, n7, n8, n9
  (1001, 1002, 1, eventual) -> accepted (31ms, n1) -> success
  (1003, 1004, 99, eventual) -> accepted (31ms, n1) -> failed
  (1002, sequential)     -> 10 (n2)
  set wall time 0.033s, 0/3 committed, 2 accepted (1 failed, 1 success)
...
Performance (measured at the client, send -> reply)
  transactions submitted : 3
  replies received       : 3
  committed              : 0
  accepted (eventual)    : 2 (1 failed, 1 success)
  wall time              : 0.033 s
  throughput             : 61.3 completed txn/s
```

`Performance` counts an accepted write alongside a committed one, because
`accepted` is what the client waited for, and renames its unit to
`completed txn/s` only when at least one write really was counted before it
committed. At the other levels the count is zero and every figure is unchanged.

### What the levels cost

`bench --n 9000 --read 70 --cross 20 --skew 0.5 --window 64 --seed 11`, run
five times at each level, interleaved level by level so that a drift in the
machine's load hits all four equally.  The medians:

| level | throughput (txn/s) | mean latency | median latency |
|---|---|---|---|
| *unnamed* | 2 239 | 7.89 ms | 5.29 ms |
| `linearizable` | 1 811 | 10.16 ms | 4.98 ms |
| `sequential` | 2 223 | 7.26 ms | **0.92 ms** |
| `eventual` | 1 964 | 9.15 ms | 1.82 ms |

The median latency is where the levels separate, and it separates the way the
design says it should: a sequential read is answered out of the nearest
replica's database with no waiting at all, five times faster than a read that
has to reach the leader and wait for its log to drain, and an eventual write is
answered before consensus.  The throughput column is not a measurement of the
levels: this machine is shared, and across those runs the same workload varied
between 1 363 and 4 725 txn/s at one level or another, so all four figures sit
inside one band.  The same is true of section 10's absolute numbers, which were
taken on a quiet machine.

---

## 9. Timers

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
| 2PC termination protocol, `--decision-retry` | 500 ms |
| client per-attempt timeout / attempts | 1 s / 4 |
| admin request timeout | 3 s |
| client lock-conflict backoff (jittered), re-submissions | 10 ms doubling to 200 ms, 8 |

The in-process test suite runs the same protocol with every timer scaled down
(5 ms tick, 150 ms election, 700 ms prepared deadline, 200 ms decision retry, …)
so a whole CSV takes seconds.

---

## 10. Measured performance

Windows 11, nine replica processes plus the client on loopback, `--items 9000`,
9000 transactions per run, SQLite with `synchronous=OFF` and an in-memory
journal:

| workload | window | throughput (committed txn/s) | per cluster | mean latency |
|---|---|---|---|---|
| 100 % intra-shard | 64 | 20 039 | 6 680 | 2.93 ms |
| 100 % intra-shard | 128 | 19 135 | 6 378 | 6.22 ms |
| 50 % read-only, rest intra-shard | 64 | 14 771 (29 941 replies/s) | 4 924 | 1.89 ms |
| 20 % cross-shard | 64 | 9 363 | 3 121 | 6.65 ms |
| 100 % cross-shard | 64 | 3 307 | 1 102 | 18.71 ms |
| 20 % read, 30 % cross, skew 0.9 | 64 | 6 680 | 2 227 | 5.61 ms |

Set 10 of `testcases.csv` (300 intra-shard transfers spread over the three
clusters) commits all 300 in 0.086 s.

The bonus target — 1 000 read-write transactions per second per cluster — is met
on every mix, including the all-cross-shard one. The intra-shard figures are
within about 5 % of the Go implementation on the same machine; the pure
cross-shard mix is slower than Go's (3 300 against 8 000 committed txn/s),
which is where this port pays for its simpler transport: the writer thread
coalesces whatever is already queued into one write, but each 2PC round trip
still crosses two thread hand-offs (transport reader → event queue), and the
in-flight window of 64 is not enough to hide that on the four-message
cross-cluster path. Nothing about the protocol is different; the intra-shard
path, which does not cross clusters, is unaffected.

**Durability trade-off.** `synchronous=OFF` with a memory journal means SQLite
does not fsync on every commit, so an operating-system crash could lose the tail
of the balance updates. The assignment's failure model is fail-stop with
in-memory recovery (a failed node keeps running and catches up through `SYNC`),
and the whole system is flushed between sets, so nothing in the tests depends on
crash durability. A production deployment would turn the pragma off or
group-commit with an explicit sync per batch.

---

## 11. Results of the supplied test files

`shardbank_cpp.exe run --tests tests\testcases.csv --auto` — every set preserves
the global balance invariant (90 000 units) and every up-to-date replica of a
cluster agrees on every modified item.

| set | outcome |
|---|---|
| 1 | 1001=9 1002=11 on n1–n3, 3001=9 3002=11 on n4–n6, 6001=9 6002=11 on n7–n9; both reads return 11 |
| 2 | after `F(n2)` c1 has one live replica and after `F(n5)` c2 has one, so `(1005,1006,1)` and `(3003,3004,1)` get no reply; the set ends after 10.1 s with those four records still locked (the note the driver prints); reads return 10 |
| 3 | `F(n9)`, `R(n9)` (n9 catches up and matches n8), `F(n7)` → c3 elects n8 under ballot (2,8) with a 5-entry new view `1:I 2:I 3:I 4:I 5:I`; 7/7 transfers commit |
| 4 | serial: success, success, success, failed (3001 has 9 < 10); 3001=9 3002=11 3003=10 3004=0 3005=11 3006=19. Concurrent: the same three commit and `(3001,3003,10)` fails after one re-submission, money conserved either way |
| 5 | three cross-shard transfers with two of three replicas live per cluster: 1001=9 3001=11, 3002=9 6001=11, 6002=9 1002=11; n3/n6/n9 stay at 10 |
| 6 | 12/12 transfers commit while n3, n6 and n9 fail one after the other |
| 7 | `F(n4)` leaves c2 without a majority, so `(3,3003,1)` aborts by coordinator timeout after 2.0 s; `F(n7)` does the same to c3 and `(5,6002,1)` aborts after 2.0 s. 2/4 transfers commit |
| 8 | all three leaders fail in turn; c1, c2 and c3 each elect a new leader (6 new-view messages, `1:I` and `1:I 2:P 2:C`) and 5/5 transfers commit |
| 9 | seven transfers crowded onto a handful of records: 7/7 commit in both modes; 1=11 2=12 3=9 4=9 5=9 6=9 on n1–n3 and 3001=11 on n4–n6. With `--retry-locked 0` only 2 of the 7 get through |
| 10 | 300 intra-shard transfers, 300/300 committed in 0.086 s |

`shardbank_cpp.exe run --tests tests\demo.csv --auto`

| set | outcome |
|---|---|
| 1 | six cross-shard transfers between c1/c2/c3 with two of three replicas live: 6/6 commit |
| 2 | one of the two transfers into 4001 aborts on the participant's lock and is undone through the WAL, then the client re-submits it and it commits (c2's new view shows `1:P 1:C 2:A 3:P 3:C`); after `F(n1)` and `F(n4)` c1 and c2 elect n2 and n5, `(1003,4001,1)` commits through them, and after `F(n2)` c1 has no majority so `(4001,1004,1)` aborts on the coordinator's 2 s timeout with 4001 restored. 3/4 commit, 1001=1002=1003=9 and 4001=13. No lock is left held |
| 3 | `F(n2)`, `R(n2)` — n2 catches up and agrees with n3 on every touched item; 9/9 transfers commit; the new view after `F(n1)` shows the mixed `I`/`P`/`C` log |
| 4 | single transfer, commits |

`shardbank_cpp.exe run --tests tests\testcases_new.csv --auto --sets 1,...,10`
(the `-1002` spelling of a read-only request is accepted throughout):

| set | outcome |
|---|---|
| 1-4, 6, 10 | identical to `testcases.csv` |
| 5 | six cross-shard transfers with two of three replicas live per cluster: 6/6 commit |
| 7 | `F(n4)`, `F(n7)` and `F(n1)` leave c2 and c3 with one replica each; the transfers into them abort by coordinator timeout and the last one gets no reply. 3/6 commit: the first two both go into 3001, and the one that is skipped on the lock commits when it is re-submitted |
| 8 | `R(n2)` then `F(n1)`, `F(n4)`, `F(n7)`: c1 keeps working through the recovered n2 and every transfer that still has a quorum commits, 7/8 |
| 9 | ten transactions around `F(n2)` / `R(n2)` / `F(n2)` in c1, including cross-shard transfers to 4001: 10/10 commit |

Set 15 needs the 5×5 layout:

```
shardbank_cpp.exe run --tests tests\testcases_new.csv --auto --sets 15 --clusters 5 --per-cluster 5
```

All ten cross-shard transfers commit with exactly three of five replicas live in
each cluster; 1801 is served by c2 (n6–n10), 3601 by c3, 5401 by c4, 7201 by c5,
and the five leaders n1, n6, n11, n16, n21 are elected from the client's first
request as required.

---

## 12. Design decisions and deviations

* **A flush epoch voids messages left over from the previous set.** Every
  protocol message carries the epoch its sender was flushed with, and a replica
  drops a message whose epoch is not its own. Without it a heartbeat or a 2PC
  message that was still in flight when the system was flushed could be
  processed against the freshly seeded database of the *next* test set: in one
  run of `demo.csv` a stale prepare replayed a set-1 transfer into set 2 and
  broke the global balance invariant by one unit. The Go implementation has the
  same race and merely loses it less often; this is the one protocol-visible
  addition of the port, it costs one integer per message, and it makes "FLUSH
  is a clean slate" true by construction rather than by timing.
* **Transport.** Messages are framed by hand (length prefix + binary codec)
  over one persistent TCP connection per directed pair rather than gob or an
  RPC library. The protocol is pure asynchronous message passing, so a
  request/response RPC would have forced the leader's pipeline to wait for
  acknowledgements it does not need. FIFO order per directed pair is preserved
  because each destination has a single writer thread; a full send queue drops
  the message, which a congested network would do anyway, and the protocol's
  retransmissions cover it.
* **SQLite instead of bbolt.** One database file per node under `data/`, table
  `balances(id INTEGER PRIMARY KEY, balance INTEGER)`, opened with
  `synchronous=OFF`, `journal_mode=MEMORY` and `locking_mode=EXCLUSIVE`, with
  prepared statements reused and every commit's writes applied inside one
  transaction. A flush deletes and re-seeds the table in a single transaction.
  Reads are answered from an in-memory image of the shard that the writes keep
  up to date, exactly as the Go store did over bbolt.
* **Skipped transactions still get a reply, and the client re-submits them.**
  The specification says the leader "simply skips" a transfer whose records are
  locked. The transaction is indeed never proposed and consumes no sequence
  number, but the client is told `aborted` with the reason `locked` rather than
  left to time out. Because a lock conflict is transient, the client then
  re-submits the transfer as a new request, up to `--retry-locked` times.
  Concurrency, not the retry, is what reorders a burst; the retry only keeps a
  legitimate transfer from being dropped because it lost a race.
  `--retry-locked 0` gives the plain behaviour the specification describes.
* **Read-only requests wait for the log to drain.** A read is answered once the
  leader has executed every entry it had accepted when the read arrived and the
  record is unlocked (or after 800 ms). Without this a read issued concurrently
  with a transfer could return a value the client has not been told about yet.
  The driver additionally treats a read-only row in a set as a barrier: the
  transfers submitted before it are allowed to finish first.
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
* **Sockets are closed, not just shut down, when a transport stops.** On
  Windows a thread parked in a blocking `recv` is woken by `closesocket`, not by
  `shutdown`; the descriptor is therefore atomic and the transport does both.
  With only `shutdown` the process hung for two minutes on every shutdown.

## 13. Known limitations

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
  cluster is unreachable, the participant holds its locks and keeps asking for
  the decision for the rest of the set (section 5). That is textbook 2PC and it
  is the safe behaviour, but it means such a set can end with locks still held;
  the driver reports them as `note: locks still held after the set` and the
  flush that starts the next set clears them.  An earlier version aborted
  unilaterally after 3 s to keep the sets terminating, which could undo a
  transfer the coordinator had already committed.
* **The lock table and the WAL are in memory**, as the assignment allows. Only
  the balances are in SQLite. A replica that is killed and restarted (rather
  than disconnected) therefore loses its in-flight 2PC state; the failure model
  of the project is disconnection, and `R(ni)` is handled correctly.
* **Only exclusive locks.** Read-only transactions do not take locks; they wait
  for the record to be unlocked instead.
* **The resharding movement is offline.** It assumes no transaction is in
  flight, exactly as the assignment permits.
* **No sanitizers.** ThreadSanitizer and AddressSanitizer are unavailable on
  MinGW, so the port relies on the single-threaded state machines, the warning
  flags, `_GLIBCXX_ASSERTIONS` in Debug builds and the test suite instead.

## 14. Third-party code

Vendored under `third_party/`, unmodified:

* **SQLite** 3.50.4, public domain — the embedded key/value DBMS
  (`third_party/sqlite`). <https://sqlite.org>
* **doctest** 2.4.12, MIT licence (`third_party/doctest/LICENSE.txt`) — the
  test framework. <https://github.com/doctest/doctest>

Nothing else: the networking, serialization, threading and process control are
written by hand on the C++ standard library and the Win32 API.

## 15. Acknowledgments

This project was implemented with the assistance of an AI coding tool
(Anthropic's Claude), used for writing and debugging the Go implementation,
this C++ port, their test suites and this document. The design follows the
project specification in `docs/spec.pdf` and the Multi-Paxos, two-phase locking
and two-phase commit material from the course lectures. No other people,
repositories or online sources were consulted. These are study materials for a
course that ran in Fall 2025, not a submission.
