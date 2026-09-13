# CSE535 Project 3 — sharded banking in Go

This implementation follows the 2025 Project 3 description in `docs/spec.pdf`,
with the inherited Project 1 Multi-Paxos rules. Each cluster replicates its shard;
cross-shard transfers use the assignment's two rounds of consensus under 2PC.
The C++ implementation lives in `../cpp/project3`.

## Build and run

From this directory in PowerShell:

```powershell
& 'C:/Users/huixu3/tools/go/bin/go.exe' build -o shardbank.exe ./cmd/bank
./shardbank.exe run --tests tests/testcases.csv --auto
./shardbank.exe run --tests tests/demo.csv --auto --serial
./shardbank.exe run --tests tests/testcases_new.csv --auto
```

Without `--auto`, the terminal prompts before each set. `next` runs the next set,
`skip` passes over it, and `quit` stops the deployment. The driver launches nine
separate replica processes by default. TCP endpoints use localhost ports
9201–9209 and the client uses 9200. Each replica owns a separate bbolt database.

| Option | Default | Meaning |
|---|---|---|
| `--clusters` | 3 | Cluster count |
| `--per-cluster` | 3 | Replicas per cluster |
| `--items` | 9000 | Dataset size |
| `--sets` | all | Comma-separated set selection |
| `--window` | 16 | Concurrent client requests |
| `--serial` | false | One client request at a time |
| `--retry-locked` | **0** | Explicit opt-in resubmissions after a lock rejection |
| `--default-consistency` | unspecified | Default strong reads and committed writes |
| `--decision-retry` | 500ms | In-doubt participant inquiry interval |
| `--data` | data | Database directory |
| `--durable` | false | Fresh deployment with synced node/protocol checkpoints |
| `--resume` | false | Recover existing durable databases; implies `--durable` |
| `--verbose` | false | Protocol diagnostics |
| `--summary` | false | Shorter automatic set report |

Initially items 1–3000 belong to c1, 3001–6000 to c2, and 6001–9000 to c3;
every balance is 10. Each test set completely flushes previous application and
protocol state. The initial client destinations are n1, n4, and n7. Live-node
input configures driver fault injection; the request client discovers failures
through messages and timeouts, without filtering by that input.

## Protocol behavior

* A leader pipelines intra-shard transfers, first reserving their record locks.
  A conflicting request is skipped; the default does not turn that rejection
  into a new transaction. `--retry-locked N` is an explicit client policy and
  creates a fresh request ID for each resubmission.
* Paxos ballots and sequence numbers are separate. On election, each slot uses
  the highest accepted ballot represented in the promise quorum; gaps become
  no-ops. A minority-accepted value is not automatically erased. Inherited
  requests and lock reservations are reconstructed before serving new work,
  and the same request ID cannot execute twice.
* The leader-silence timer defers PREPARE responses until expiry, selects the
  highest queued PREPARE, and observes a quiet interval before starting its own
  election. Lost election rounds retry. NEW-VIEW recipients acknowledge each
  entry under the new ballot. Only the elected owner may propose in that ballot.
* Cross-shard P executes a tentative debit/credit and retains its undo WAL and
  lock. The C/A round reuses the P sequence and is distinguished by `Second`.
  A learned C releases the lock; A undoes the WAL before releasing it. Both
  NEW-VIEW installation paths apply already-committed C/A entries even when P
  executed in an earlier view.
* Coordinator timeout/participant rejection leads to replicated ABORT. Final
  decisions are retransmitted until ACK, including after leadership changes.
  A participant that has voted PREPARED cannot safely invent an abort merely
  because it stopped hearing from the coordinator; it retains its WAL/lock and
  asks for the final outcome. This is the blocking behavior of 2PC.
* F/R commands disconnect and reconnect the stipulated process, preserving its
  internal state. Failed replicas stop protocol handling and timers; diagnostic
  commands can still read their stale internal balances and state. This is the
  assignment's failure model, not recovery after an operating-system restart.

Balances live in each node's bbolt database. PrintBalance, PrintDB, shard totals
and relocation exports read the database directly. Writes publish their cached
balances and modified-item markers only after the database transaction succeeds.
A storage error pauses protocol processing without reporting a chosen transaction
as completed or discarding its locks and undo state. Status reports the error;
R cannot clear it. An explicit FLUSH clears it only after the database reset
succeeds. FLUSH is a destructive reset for the next independent test set.

In the default assignment mode, undo WAL and Paxos/2PC state remain in memory.
Startup recreates the balance database and bbolt uses `NoSync`; F/R preserves the
running process. Default mode cannot recover after killing that process.

## Optional durable recovery

`--durable` enables a learning extension for real process restart. A fresh run
still resets the selected data directory and each CSV set still performs FLUSH.
Use `--resume` to reopen an existing durable deployment without seeding, resetting,
or replaying CSV requests:

```powershell
./shardbank.exe run --durable --data durable-data --tests tests/demo.csv --auto
./shardbank.exe run --resume --data durable-data
./shardbank.exe run --resume --data durable-data --auto
```

Each incoming message or timer event commits one synced bbolt transaction that
contains the balances, modified IDs and a complete node checkpoint. The checkpoint
includes identity/configuration/epoch/mapping, promised and issued ballots,
accepted entries and decisions for both consensus rounds, execution/deduplication
markers, undo WAL, prepared records, locks, and pending coordinator/participant
retry state. Outgoing messages and administrative success replies are buffered
until that transaction commits. Failed events restore the prior state and pause
the node without acknowledging an unpersisted promise, decision or balance change.
This full-checkpoint approach favors clarity over throughput; default-mode
benchmark results do not describe durable-mode performance.

Restart validates the checkpoint version, identity, configuration and checksums
before accepting TCP traffic. Missing, corrupt or mismatched state fails without
resetting the file. Saved ballots and the read-probe counter survive, but old
leadership, election votes and read quorums never authorize new work: replicas
elect again and obtain fresh quorums. A prepared participant keeps its undo state
and lock until the replicated coordinator decision is recovered; 2PC can remain
blocked while that coordinator shard is unavailable. F/R remains simulated
disconnect/reconnect, and its failed state also survives a durable restart.

`run --resume` preflights every replica and adopts the saved configuration, epoch
and mapping; explicitly conflicting geometry and CSV/set options are rejected.
It allows up to five seconds of recovery before showing diagnostics. `--auto`
then exits; interactive mode accepts `transfer S R AMOUNT`, `read S`, balance/DB/
view/status/verify diagnostics, `fail NODE`, `recover NODE`, and `quit`. New explicit
requests use a fresh random client incarnation so earlier request IDs are not
reused. Retrying an existing transaction ID returns its persisted outcome.
Standalone `node --durable` and `node --resume` provide the same storage modes.

Recovery covers node/Paxos/2PC transactions, not the driver's CSV position or
interrupted multi-node FLUSH/resharding orchestration. Completed offline mappings
persist. An interrupted migration can leave staged or stale rows even when all
replicas report the same mapping; matching configurations do not prove completion.
Inspect and clean up such migrations manually before further work. FLUSH remains
a destructive reset, and fresh `--durable` startup replaces existing files;
`--resume` is required to preserve them.

## Reads and described bonuses

Read-only requests do not receive a consensus log sequence. Default and explicit
`linearizable` reads use a request-correlated heartbeat quorum to confirm the
current leader, then wait for the prior log prefix and the record lock to clear.
Cached or delayed ACKs from earlier probes cannot satisfy the quorum. Expiry or
loss of leadership results in no reply, allowing the client's retry to proceed;
it never waives the execution or lock conditions.

`sequential` currently uses that same stronger read path. This preserves client
program order but provides no separate weak-read performance or availability
optimization. Arbitrary round-robin reads of old replicas are not claimed to be
sequentially consistent.

`eventual` permits replica-local reads and a provisional `accepted` write receipt.
Replica reads remove tentative WAL deltas from the returned value. An `accepted`
receipt is not a chosen/committed transaction, and does not promise that a
minority-only proposal survives leader loss. The final transfer result is
reported separately when known. Do not count provisional receipts as successful
read-write transactions for the performance bonus.

Topology can be configured, for example `--clusters 4 --per-cluster 5`.
The YCSB-style generator supports read percentage, cross-shard percentage and
skew, covers the actual shard ranges, and reports impossible workloads rather
than looping on a singleton shard. Offline resharding uses transaction history
and a balanced partitioning heuristic; it does not claim a globally optimal
partition. Migration requires active, caught-up, idle replicas, matching source
values, verified destination copies and acknowledged mapping changes before
source deletion. A failed precondition is reported without discarding originals.

## Terminal commands

| Command | Output/action |
|---|---|
| `printbalance ID` | Balance on all replicas of the item's cluster |
| `printdb` | Modified records on every node |
| `printview` | All NEW-VIEW messages, including complete entry parameters |
| `performance` | Client-observed results, throughput and latency |
| `printreshard [N]` | Relocate records using the last N transactions |
| `bench --n N --read P --cross P --skew S` | Fresh benchmark workload |
| `status` / `verify` | Node state / balance invariants |
| `printall` | Exact saved report of the last completed set |
| `help` | Available commands |

`printall` replays the report captured at set completion. Individual print
commands query current state, which can differ after another workload.

## Verification and sources

```powershell
& 'C:/Users/huixu3/tools/go/bin/go.exe' test ./...
& 'C:/Users/huixu3/tools/go/bin/go.exe' vet ./...
```

Tests include controlled delayed-message schedules for old-leader decisions,
recovery idempotence, inherited client/participant retries, quorum read freshness,
WAL isolation, election timers and administrative migration failures, as well as
in-memory and TCP system tests. Historical golden fixtures explicitly exercise
lock resubmissions; their settings are separate from the default skip policy.
Durable tests kill real subprocesses before commit or at dependent outgoing
messages, reopen promises/first- and second-round accepts/prepares/final decisions,
check duplicate results and rollback, and restart six replicas with unresolved
prepared work that ordinary elections and 2PC retries must resolve.

Protocol references: [Paxos Made Simple](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf)
and the two-phase-commit discussion in
[Gray and Lamport, Consensus on Transaction Commit](https://lamport.azurewebsites.net/video/consensus-on-transaction-commit.pdf).
The assignment's replicated two-round design remains authoritative; this code
has not been replaced with the paper's different Paxos Commit algorithm.

Earlier generated Project 3 reports and their performance figures predate this
correctness review. Use fresh runs when reporting the updated implementation.
