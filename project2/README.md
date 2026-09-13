# CSE 535 Project 2 — Linear PBFT banking application

A from-scratch Go implementation of the linear variant of PBFT (normal case
operation plus the original PBFT view-change routine), driving a replicated
banking application with seven replicas (`n1`..`n7`, so `f = 2`) and ten
clients (`A`..`J`, each starting with 10 units).

The 2026-09-11 equivocation update uses overlapping pairs `(1,2), (2,3),
...` for successive requests. Four transfers therefore issue sequences 1-5.
The lower variant goes to the named targets, and the primary's own log/vote
follows the higher variant sent to the other backups. Same-view slot conflicts
are still rejected. Prepare certificates carry votes only and require an
independently accepted matching pre-prepare; they cannot supply a request or
create a log slot. This also applies to full certificates in the fast-path
bonus. A backup missing that pre-prepare recovers through the view-change
protocol. VIEW-CHANGE retains its required prepared evidence and NEW-VIEW
retains its recovery pre-prepares.

The 2026-09-10 audit follow-up repairs validation, case cancellation, checkpoint
recovery, view-change timing, and optimistic recovery. The fast-path bonus adds
signed individual vote evidence to view change; the ordinary path keeps P
certificates. Older performance tables and failure-run narratives below record
their original measurements, not a fresh benchmark of the repaired version.

The Go/C++ follow-up also restricts signature verification to registered replica
and client identities, and shuts down replica timers before an in-memory cluster
closes. Current repair details and test evidence are in
[PROJECT2-GO-FIXES.md](../reports/PROJECT2-GO-FIXES.md).

Go and C++ now share request-latency boundaries, stagger origins and full-precision
elapsed calculations. See [PROJECT2-TIMING.md](../reports/PROJECT2-TIMING.md) for
the metric definitions and the shared-trace comparison runner.

Only the Go standard library is used (`crypto/ed25519`, `crypto/sha256`,
`crypto/rsa`, `math/big`, `net/rpc`, `encoding/gob`, `encoding/csv`).

---

## 1. Building and running (Windows)

Go 1.25 is required. On this machine the toolchain lives at
`C:\Users\huixu3\tools\go\bin\go.exe`.

```powershell
cd C:\Users\huixu3\code\distributed_systems\project2
C:\Users\huixu3\tools\go\bin\go.exe build -o pbftbank.exe .\cmd\bank
```

The binary is called `pbftbank.exe`, not `bank.exe`: the neighbouring projects
build their own binaries from a package that is also called `cmd/bank`, and a
name shared by all three is one `taskkill /IM` away from stopping a run that
belongs to somebody else. Nothing in the code depends on the name — `run`
locates the replica executable with `os.Executable()`, so the seven children
are always the same binary as the driver, whatever it is called.

### Run the official test file, prompting between sets (the default)

```powershell
.\pbftbank.exe run --tests tests\testcases.csv
```

`run` starts the seven replica processes itself, hosts the ten clients in its
own process, and after each set drops into a prompt:

```
  next               run the next set
  skip               same as next
  printdb            balances at every replica
  printstatus [seq]  status of one sequence number (or all) at every replica
  printlog [node]    log of one replica (or all)
  printview          every NEW-VIEW message of this set
  printcheckpoints   the checkpoints and state transfers of this set
  printall           the report of the last completed set, exactly as --auto printed it
  bench [ops]        run the SmallBank benchmark
  quit               stop

The five print commands ask the replicas as they are now; printall replays what
was rendered when the set finished, so after a benchmark the two can differ.
```

`printall` prints, for the set that finished most recently, the report of that
set: the result block, `PrintDB`, `PrintStatus` for every sequence number,
`PrintView`, and `PrintLog` for all seven replicas, in that order. Before any
set has completed it says `no set has completed yet`.

**`printall` is a replay, not a second look at the cluster.** The whole report
is rendered once, when the set completes — at the point `--auto` prints it — and
kept as an ordered list of sections; `printall` writes those same bytes out
again. It is therefore byte for byte what `--auto` prints for that set, however
long afterwards it is asked for and whatever has happened to the deployment in
between. The other prompt commands are the opposite: `printdb`, `printstatus`,
`printlog`, `printview` and `printcheckpoints` each ask the replicas as they are
**now**. So after a `bench` — which flushes all seven replicas and seeds them
with SmallBank accounts — `printdb` shows the benchmark's datastore while
`printall` still shows the set's, and the two legitimately differ. That is the
point of the split: before the report was stored, `printall` mixed the two and
printed a set's transaction results above a datastore belonging to whatever had
happened since. `internal/driver/report_test.go` holds both ends of it —
`TestPrintallRepeatsTheAutoReport` drives a real `--auto` run and compares its
block with `printall` byte for byte, and `TestABenchmarkDoesNotChangeThePrintallReport`
runs a benchmark between the set and the command and requires that not one byte
of the report moves.

### The SmallBank benchmark

```powershell
.\pbftbank.exe bench --ops 200
```

Drives the SmallBank workload through the same seven replicas and the same
consensus path; see §10.4. It is also the `bench` command at the per-set prompt.

### Run everything without prompting

```powershell
.\pbftbank.exe run --tests tests\testcases.csv --auto
.\pbftbank.exe run --tests tests\demo.csv      --auto
```

In `--auto` mode every set is followed by `PrintDB`, `PrintStatus` for every
sequence number seen, `PrintView`, and `PrintLog` for all seven replicas.
`PrintCheckpoints` joins them only when `--checkpoint-period` switched
checkpointing on; the `printcheckpoints` prompt command is always available and
says so when it is off.

```powershell
.\pbftbank.exe run --tests tests\testcases.csv --auto --summary
```

`--summary` shortens that report to the `=== Set N ===` block -- the
per-transaction result lines, the transaction counts, the throughput and the
money-conservation and agreement verdicts -- and the `PrintDB` table. Nothing
else is printed per set: no `PrintStatus`, no `PrintView`, no `PrintLog`, no
`PrintCheckpoints`. It is a selection of sections from the report that was
rendered when the set completed, not a second format: the sections it leaves out
were still rendered, and `printall` can still replay the whole of them. It only
has an effect with `--auto`, which is the only mode that prints a report without
being asked to. Without it the `--auto` output is what it always was, and the
baseline test (§10.5) holds it there.

### Useful flags

| flag | default | meaning |
| --- | --- | --- |
| `--tests` | `tests/testcases.csv` | test file |
| `--auto` | off | run every selected set without prompting |
| `--summary` | off | with `--auto`, print only the `=== Set N ===` result block and `PrintDB` for each set; without `--auto` it does nothing |
| `--sets 1,5` | all | run only these sets |
| `--verbose` | off | print protocol events as they happen |
| `--in-process` | off | run the replicas as goroutines instead of processes (handy for debugging) |
| `--replica-timeout` | `1200ms` | replica view-change timer |
| `--client-timeout` | `3s` | client retransmission timer |
| `--attack-delay` | `150ms` | `ta`, the delay of the timing attack |
| `--max-retries` | `4` | attempts a request must have had before it may be abandoned (the floor of the retry rule; see §7.1) |
| `--stall-window` | `0` = 4 client timers | how long the hub must go without a reply for **any** client before a request may be abandoned |
| `--max-attempts` | `20` | hard cap on the transmissions of one request |
| `--stagger` | `10ms` | delay between successive request submissions |

**The three bonus features are off unless they are asked for.** A bonus feature
may not change the output of a plain run, so each of them is switched on by its
own flag and by nothing else; with none of them given, `run` produces the output
the two-phase protocol of §4 and §5 produced before any of them existed, and
`internal/driver/baseline_test.go` holds it to exactly that (§10.5).

| flag | default | meaning |
| --- | --- | --- |
| `--checkpoint-period` | `0` = off | executed requests between two checkpoints (§10.1); at 0 no `CHECKPOINT` is sent, `min-s` stays 0, `VIEW-CHANGE` carries no certificate, and `--auto` prints no `PrintCheckpoints` section |
| `--fast-path` | off | skip the commit phase when all `3f+1` replicas prepared (§10.2) |
| `--fast-path-wait` | `100ms` | with `--fast-path`, how long the collector waits for the last prepares before falling back |
| `--threshold-signatures` | off | Shoup threshold signatures on the votes and certificates (§10.3); off means a certificate is `2f+1` ed25519 votes |

### Starting a replica by hand

`run` normally spawns these itself, but a replica can be started directly:

```powershell
.\pbftbank.exe node --id n3 --listen 127.0.0.1:9103 `
  --peers n1=127.0.0.1:9101,n2=127.0.0.1:9102,n3=127.0.0.1:9103,n4=127.0.0.1:9104,n5=127.0.0.1:9105,n6=127.0.0.1:9106,n7=127.0.0.1:9107 `
  --client 127.0.0.1:9100 --verbose
```

All sockets bind to `127.0.0.1` only: replicas use TCP `9101`..`9107`, the
client/driver process uses `9100`.

`run` additionally passes `--exit-with-parent` to the replicas it spawns; see
§9.3. A replica started by hand as above does not get that flag and lives until
Ctrl+C.

### Tests

```powershell
C:\Users\huixu3\tools\go\bin\go.exe vet ./...
C:\Users\huixu3\tools\go\bin\go.exe test ./...
C:\Users\huixu3\tools\go\bin\go.exe test -short ./...   # skips the long sets
```

`gofmt -l .` is empty. `internal/driver/baseline_test.go` is the regression test
for the default output (§10.5); it also compares a built binary's `--auto`
output when it is told where one is:

```powershell
C:\Users\huixu3\tools\go\bin\go.exe test ./internal/driver -run Baseline -baseline.bin ..\..\bin\pbftbank.exe
```

### The race detector

**The suite is race-clean.** The detector needs cgo and a C compiler; on this
machine that is the MinGW-w64 GCC in `C:\Users\huixu3\tools\mingw64\bin`, which
has to be on `PATH` for `CGO_ENABLED=1` to find it:

```powershell
$env:PATH = "C:\Users\huixu3\tools\mingw64\bin;" + $env:PATH
$env:CGO_ENABLED = "1"
C:\Users\huixu3\tools\go\bin\go.exe test -race -count=3 -timeout 60m ./...
```

The timeout is not decoration. `internal/driver` drives whole test sets against
real timers, so one race pass over the package takes about 8.5 minutes -- 24 s
of it is set 7 of the baseline test waiting out the retry rule -- and three
passes go well past the ten-minute default.

The integration tests stretch every protocol timer by a constant factor when
they are built with the detector (`internal/driver/timescale_race_test.go`).
The detector instruments every memory access, and the in-process cluster runs
all seven replicas and all ten clients inside one instrumented process, so the
chain of ed25519 verifications behind a single consensus instance costs about
an order of magnitude more than it does in an ordinary build. All the timers
move together, so the ratios in §7 — and with them the behaviour each set
exercises — are unchanged.

The factor is margin, not a workaround: the view-change timer is restarted
whenever the replica executes something (§5.1), so a burst that takes longer
than one timeout no longer trips it however slow the build is. What the factor
buys is that the *client* timers keep their intended ratio to the replica
timer.

The real binary can be built with the detector as well, which instruments the
seven replica processes too:

```powershell
$env:CGO_ENABLED = "1"
C:\Users\huixu3\tools\go\bin\go.exe build -race -o bin\pbftbank.exe .\cmd\bank
bin\pbftbank.exe run --tests tests\testcases.csv --auto
```

---

## 2. Architecture

Single module `pbftbank`, single binary built from `cmd/bank` and installed as
`pbftbank.exe`, with two subcommands (`node` and `run`).

| package | responsibility |
| --- | --- |
| `internal/msg` | every wire message, the canonical encoding used for signing, and the driver's control messages |
| `internal/keys` | the simulated PKI: deterministic ed25519 key pairs, sign / verify / corrupt |
| `internal/transport` | the `Transport` interface plus two implementations: `RPCTransport` (net/rpc + gob over TCP) and `MemTransport` (in-process, used by the tests) |
| `internal/node` | the replica state machine: normal case, view change, execution, Byzantine behaviours, the four print functions |
| `internal/client` | the ten closed-loop clients, their timers and their reply-matching logic |
| `internal/tsig` | Shoup's threshold RSA scheme: dealing, signing shares, Chaum-Pedersen proofs, combining |
| `internal/bench` | the SmallBank workload: operation mix, hot-set skew, and the latency and throughput measurement |
| `internal/testcase` | the CSV parser, including the attack grammar |
| `internal/driver` | starts the cluster, flushes and configures it per set, dispatches the transactions, and renders the print functions |

Replicas are **processes**, not threads: `pbftbank run` spawns seven
`pbftbank node` children with `os/exec`, kills them when it exits or on Ctrl+C,
and never shares memory with them. Everything, including the administrative
"flush" and "print" commands, travels over TCP.

Each replica holds all of its state behind one mutex and its transport delivers
inbound messages on a single goroutine per endpoint, so a message is processed
atomically. The outbound path uses an unbounded FIFO queue per destination:
replicas send while holding the state lock, and a bounded channel there could
deadlock.

---

## 3. Message formats and the signing scheme

### Keys

Every replica and client owns an ed25519 key pair derived deterministically:

```
seed = SHA-256("pbftbank:" + identity)     // identity is "n3", "A", ...
key  = ed25519.NewKeyFromSeed(seed)
```

Any process can therefore compute any other participant's public key without a
key-distribution round, which is what lets the seven replica processes and the
client process start in any order. **In a real deployment the key pairs would be
generated independently and only the public keys distributed during system
initialisation**; the derivation stands in for that step.

### Canonical encoding

Signatures are computed over a hand-rolled deterministic encoding of the message
body (the signature field itself is excluded). Every field is length-prefixed
and integers are big-endian 64 bit, so no two distinct field sequences can
produce the same bytes — `{Sender:"AB", Receiver:"C"}` and
`{Sender:"A", Receiver:"BC"}` sign differently. This is used rather than gob
because gob's output is not guaranteed to be canonical.

### The messages

Every body begins with the message name and then the **epoch**, the identity of
the test set the message belongs to; see §9.1 for what that buys.

| message | signed body |
| --- | --- |
| `REQUEST` | `"REQUEST"`, epoch, client, type, sender, receiver, amount, timestamp |
| `PRE-PREPARE` | `"PRE-PREPARE"`, epoch, view, seq, digest, from |
| `PREPARE` | `"PREPARE"`, epoch, view, seq, digest, from — replaced by two threshold shares when §10.3 is on: the `2f+1` key's over `PREPARED(epoch, view, seq, digest)` and the `n`-of-`n` key's over `ALL-PREPARED(epoch, view, seq, digest)` |
| `PREPARE-CERT` | `"PREPARE-CERT"`, epoch, view, seq, digest, from, number of prepares |
| `COMMIT` | `"COMMIT"`, epoch, view, seq, digest, from — replaced by a threshold share over `COMMITTED(epoch, view, seq, digest)` when §10.3 is on |
| `COMMIT-CERT` | `"COMMIT-CERT"`, epoch, view, seq, digest, from, number of commits |
| `FULL-PREPARE-CERT` | `"FULL-PREPARE-CERT"`, epoch, view, seq, digest, from, number of prepares (§10.2) |
| `CHECKPOINT` | `"CHECKPOINT"`, epoch, seq, state digest, from (§10.1) |
| `STATE-REQUEST` | `"STATE-REQUEST"`, epoch, seq, digest, from (§10.1) |
| `STATE-RESPONSE` | `"STATE-RESPONSE"`, epoch, seq, digest, from, the state (§10.1) |
| `REPLY` | `"REPLY"`, epoch, view, timestamp, client, from, result, balance, read-only flag |
| `VIEW-CHANGE` | `"VIEW-CHANGE"`, epoch, new view, min-s, the min-s state digest, from, the sender of every checkpoint in C, and (seq, view, digest) for every entry of P |
| `NEW-VIEW` | `"NEW-VIEW"`, epoch, view, from, the (from, view) of every view-change in V, and the (seq, digest) of every pre-prepare in O |

A certificate's own signature covers only its header; the messages it carries
are verified individually, so a forged member of a certificate is caught even
though the collector signed the envelope. With threshold signatures (§10.3) the
carried messages are replaced by one combined signature and it is that which is
verified, against the group public key.

The request **digest** is `SHA-256` of the request's signed body, so it is the
request's identity independent of who relays it.

Every message is verified on receipt and dropped if it does not verify;
`PrintLog` reports the count as `invalid-signatures-dropped`.

The wire type is a single `Envelope` struct with one pointer field per message
kind, encoded with gob by `net/rpc`. Concrete fields rather than an interface
keep gob registration unnecessary.

---

## 4. Normal case operation (linear PBFT)

The leader of view `v` is `n((v-1) mod 7 + 1)`; `n1` leads view 1. Clients send
their first request to `n1` and learn the current view from the `view` field of
the replies. The leader is the collector in both linear phases.

1. **client → leader**: signed `REQUEST(t, ts, c)`. A replica that receives a
   request and is not the leader forwards it to the leader.
2. **leader**: assigns the next sequence number and multicasts a signed
   `PRE-PREPARE(v, n, d, m)`. The leader **pipelines**: it does not wait for
   anything about instance `n` before pre-preparing `n+1`.
3. **backup → leader**: validates the pre-prepare (leader's signature, the
   client's signature on the request, `d` matches, the view matches, and no
   other digest is already pre-prepared at `(v, n)`), logs it with status `PP`,
   and sends a signed `PREPARE(v, n, d, i)` **to the leader only**.
4. **leader → all**: with `2f+1 = 5` matching prepares (its own counts) it
   multicasts a `PREPARE-CERTIFICATE` containing the five signed prepares.
5. **replica → leader**: verifies the certificate (five prepares, distinct
   senders, all matching `(v, n, d)`, all signatures valid) and requires a
   matching pre-prepare already accepted in its local log. It then becomes
   **prepared** (`P`) and sends a signed `COMMIT(v, n, d, i)` to the leader.
6. **leader → all**: with `2f+1` matching commits it multicasts a
   `COMMIT-CERTIFICATE`.
7. **replica**: verifies it and requires matching prepared evidence for the
   current view, becomes **committed** (`C`), executes the request
   once every lower sequence number has executed (`E`), and sends a signed
   `REPLY` to the client.

Steps 5–7 collapse into one when every replica prepares: see the fast path in
§10.2.
8. **client**: waits for `f+1 = 3` matching replies from distinct replicas.

Message complexity per instance is linear: `O(n)` in each of the four hops.

### Read-only requests

A balance request is multicast by the client to all seven replicas. Each replica
verifies the signature, reads its state immediately, and replies. The client
waits for `2f+1 = 5` **matching** replies. If its timer expires first — for
example because concurrent writes made the replicas disagree, or because too few
replicas answered — it retransmits the same request to the leader as an ordinary
read-write request that goes through consensus and then waits for `f+1`. The
reply carries a `read-only` flag so a client never mixes replies from the two
paths. `PrintDB` in the driver's per-transaction summary shows which path was
used (`read-only`, or `read-only -> consensus`).

### Exactly-once execution

Each replica keeps

* `applied[digest] -> {result, balance}` for every request it has executed, and
* `lastTS[client]`, the highest timestamp it has executed for that client.

On execution: if the digest is already in `applied` the request is **not**
re-executed — the stored reply is re-sent and the instance still reaches `E`.
This is what makes the equivocation attack harmless: the same request assigned
two sequence numbers moves money once. A request whose timestamp is below
`lastTS` is likewise not re-executed. A retransmitted request that has already
been executed is answered from the stored reply without touching the log.

---

## 5. View change

The view-change routine is the original PBFT one. With checkpointing (§10.1)
`min-s` is the sender's latest stable checkpoint and the P set is truncated to
what it prepared above that; at the shipped checkpoint period no supplied set
ever reaches a checkpoint, so `min-s` is 0 throughout and the P set is never
truncated. Everything below describes that case, and §10.1 the difference.

* Every replica keeps a set of **pending** requests: requests it has seen (from
  a client, from a relay, or inside a pre-prepare) that it has not executed.
  In a stable view, only backups run the ordinary pending-request timer. The
  primary does not initiate view change solely because its requests time out.
* **The backup request timer is for the earliest request it is still waiting to
  execute**, which is PBFT's rule and matters more than it looks; §5.1 says why.
  It is started when the pending set becomes non-empty, stopped when the set
  empties, and **restarted whenever a pending request is executed and others
  remain**. So the timer measures how long the leader has gone without
  executing anything, not how long the replica has had work outstanding.
* When that timer expires the backup stops accepting messages of view `v`
  (except view-change and new-view), and multicasts a signed
  `VIEW-CHANGE(v+1, 0, P, i)`, where `P` holds, for every sequence number it
  prepared, the pre-prepare and the `2f+1` prepares that prove it.
* **PBFT liveness rule**: a replica that sees `f+1 = 3` valid view-change
  messages from other replicas for views above its own joins the smallest of
  them. This includes the current primary, even though it has no ordinary
  request timer.
* After sending a view-change the replica waits for `2f+1` view-change messages
  for that target before starting its round timer. If the round expires, it
  advances to the next target and waits for that target's quorum. Failed rounds
  **double** the interval (`1.2s, 2.4s, 4.8s, 9.6s, ...`), without an 8s cap. It
  goes back to `1.2s` when fresh execution leaves the replica caught up, and
  not merely when a new view is installed; §5.1 says why.
* Installing a valid NEW-VIEW starts a progress watchdog on every replica,
  including its new primary, until it executes a client request it had not
  executed before. The watchdog also runs with an empty pending set. No-op,
  duplicate or stale-request recovery does not cancel it or extend its
  deadline. After fresh execution, a stable primary again has no ordinary
  request timer; backups continue timing outstanding requests.
* The P set a replica puts in its view-change message is built from **what it
  prepared**, in the highest view in which it prepared it, and not from the
  current status of the log entry. A new view that re-proposes a slot resets
  that entry to `PP`, but the certificate from the earlier view keeps
  travelling in every later `VIEW-CHANGE` (there is no checkpointing to retire
  it). This is what makes PBFT's intersection argument hold across *consecutive*
  view changes.
* The leader of `v+1`, once it holds `2f+1` valid view-change messages
  (including its own), computes `max-s`, the highest prepared sequence number in
  any of them, and builds `O`: for every `n` in `1..max-s` a
  `PRE-PREPARE(v+1, n, d)` taking the request from the P-set entry with the
  **highest view** for that `n`, and a **no-op** request where no entry exists.
  It multicasts `NEW-VIEW(v+1, V, O)`.
* A backup verifies the new leader's signature, that `V` holds `2f+1` valid
  distinct view-change messages for `v+1`, and then **recomputes `O` from `V`**
  and compares it entry by entry with the one it was sent. It then enters
  `v+1` and processes every pre-prepare in `O` normally, sending its prepares
  to the new leader.
* After the new-view, the new leader also pre-prepares (with fresh sequence
  numbers above `max-s`) any pending request it knows about that `O` did not
  cover; the other replicas forward their own pending requests to it. Duplicates
  are filtered by digest, and the exactly-once rule catches whatever slips
  through.

A sequence number already executed keeps status `E` when a new view re-proposes
it; the replica still votes so the new leader can make progress, and execution
is idempotent.

### 5.1 Why the timer and the back-off are worded that way

Four rules above look like details and are not. Together they are what keeps a
*spurious* view change — one called against a leader that is alive, honest and
working, because the machine took it off the CPU — from costing a request.

**The timer is restarted by execution, not by arrival.** An earlier version
armed the timer once, when the pending set became non-empty, and let it run to
expiry however much progress the leader made in the meantime. Set 10 submits
fifty transfers over half a second and the pending set is never empty while the
burst is in flight, so that timer measured "time since the first request of the
burst" and fired 1.2 s in — while the leader was executing steadily. On a
loaded machine the burst takes longer than 1.2 s and a healthy leader was
deposed every time.

**The timer is *not* restarted by a pre-prepare or a certificate**, tempting as
that is. A leader that keeps producing pre-prepares is not necessarily making
progress: the equivocating leader of sets 5 and 8 produces them forever and
nothing ever executes, and those sets depend on the view change firing.
Execution is the only evidence that cannot be faked by a leader that is
ordering but not delivering.

**The P set is built from what was prepared, not from the current status.**
This is the rule that actually loses requests when it is wrong, and it is only
visible once there are *two* view changes. A slot prepared in view 1 and
re-proposed by view 2 has its log entry reset to `PP`; if the P set is read off
that entry's status, the view-1 certificate has disappeared by the time the
replica sends its view-change for view 3. It then reports nothing prepared, the
new leader's `O` set comes back empty, `max-s` collapses to 0, and everything
the first round had agreed on is thrown away and re-ordered from scratch. In a
real run of the storm the second round's five view-change messages all said
`prepared=0` for sequence numbers that the log still showed as holding a
five-signature certificate. Beyond the liveness cost this breaks PBFT's
intersection argument, which assumes a correct replica that prepared something
keeps saying so until a checkpoint retires it.

**The back-off is cleared by catching up, not by installing a view.** Every
round of the storm below *did* install its new view, so clearing the back-off
there put the timeout straight back to 1.2 s, the next round fired 1.2 s later,
and the rounds fed themselves. Clearing it on the first execution in the new
view is not enough either: the timeout drops back to its shortest value while
the backlog is still there and the cluster oscillates between working and
deposing. An empty pending set is the evidence that the current timeout is long
enough for this cluster.

**What happens after a spurious view change.** The new leader replays `O`,
then pre-prepares, at fresh sequence numbers above `max-s`, every pending
request it knows about that `O` did not cover; every other replica forwards its
own pending requests to the new leader as it installs the view; and the clients
broadcast to all seven replicas on every retransmission, so a request that
reached only the deposed leader is re-injected anyway. Duplicates are filtered
by digest and by the exactly-once table. The result is that a view change costs
latency and re-ordering, and cannot cost a request.

---

## 6. Byzantine behaviours

The attack column is applied to **every** node named in the Byzantine column of
the set. Attacks are installed as part of the per-set flush and cleared by the
next one.

| attack | implementation |
| --- | --- |
| `sign` | the node's signing helper flips one bit of every signature it produces, on every message including certificates and view-changes. The length stays valid so the failure surfaces as a verification error at the recipient, which drops the message and counts it. |
| `crash` | as **leader**: it still sends pre-prepares and still collects and logs prepares, but it never sends the prepare certificate and never becomes prepared; during a view change it records the view-change messages it receives but never sends `NEW-VIEW`; it does not answer read-only requests. As **backup**: it logs valid pre-prepares (status stays `PP`) but never sends a prepare, never becomes prepared, ignores commit certificates, and does not answer read-only requests. |
| `dark(ni, ...)` | the node's send path drops every message addressed to a listed replica. Replies to clients are unaffected — only replicas can be targets. |
| `time` | while the node is the leader of the current view, every outgoing message is delayed by `ta` (default 150 ms) before it hits the wire. |
| `equivocation(ni, ...)` | the primary signs the same request at `n` and `n+1`, sends `n` to the named backups and `n+1` to the other backups, and advances the next lower sequence by **one**. Successive pairs overlap: `(1,2), (2,3), ...`. Its local log and vote follow only the higher branch. A separate counter retains the highest issued slot; the attack cursor resets on flush and a new view. |

Two design decisions worth calling out, because the spec does not settle them:

* **A crashed backup stays at `PP`.** The spec says it does not update its status
  to prepared. Since a replica only sends `COMMIT` when it becomes prepared, a
  crashed replica also never commits and never executes: its datastore stays at
  the initial 10 units and `PrintStatus` shows `PP` for every instance it logged
  (set 3, and `n1`/`n2` in set 9).
* **A crashed replica does not initiate a view change.** It records incoming
  view-change messages, as the spec requires, and it accepts a valid `NEW-VIEW`,
  but it starts no view-change timer and sends no `VIEW-CHANGE` — a crashed node
  should do nothing that advances the protocol. This is safe for the given test
  sets because whenever a view change is needed there are still `2f+1 = 5`
  honest replicas to drive it (set 9 has exactly five). It also keeps set 3
  quiet: the crashed backup there does not drag the system through pointless
  view changes while the honest leader is making progress.

`ta = 150 ms` is a fraction of both timers (1200 ms at the replica, 3000 ms at
the client). The worst case chain under the timing attack is
pre-prepare + prepare-certificate + commit-certificate = `3 × 150 = 450 ms`,
comfortably below the replica timer, so the timing attack never causes a view
change — confirmed by set 4 and demo set 2, which finish in view 1.

---

## 7. Timers and other tunables

| quantity | value | why |
| --- | --- | --- |
| replica view-change timer | 1200 ms initially; view-change rounds wait for five matching VCs before timing; failed rounds double without a fixed seconds cap | request progress restarts the timer; quorum pacing avoids racing through views while fewer than five replicas can respond |
| client timer | 3000 ms | more than twice the replica timer, so one view change completes before the client gives up on an attempt |
| `ta` (timing attack) | 150 ms | one eighth of the replica timer |
| client attempt floor | 4 transmissions | no request is ever abandoned before this; §7.1 |
| client stall window | 12 s (4 client timers) | hub-wide silence a request needs on top of the floor before it is abandoned; §7.1 |
| client attempt cap | 20 transmissions | backstop for a request the cluster answers nobody about; §7.1 |
| submission stagger | 10 ms | see below |

All of these are flags on `pbftbank run`.

### 7.1 The client retry rule

A client retransmits — broadcasting to all seven replicas — on **every** expiry of
its timer. What changed is when it stops.

The old rule was a fixed budget: four expiries of the three second timer and the
request was recorded as "no reply". That is a statement about *this request's*
latency, and latency is the one thing a Byzantine-fault-tolerant protocol is
allowed to lose under load. On a machine oversubscribed eight or sixteen times
the replicas were still working through the backlog, executing steadily, when the
clients gave up on them — and the run reported lost requests where there was only
slowness. “Set 10 under load”, at the end of this README, has the measurements.

The rule now needs the *system* to have stopped answering, not this request to
have been slow. A request is abandoned when

* it has had at least **4 attempts** (`--max-retries`) **and** the hub has not
  accepted a reply — for any client, from any replica — for a **stall window** of
  4 client timer periods, 12 s (`--stall-window`); **or**
* it reaches a hard cap of **20 attempts** (`--max-attempts`).

The stall window is the interesting half. The client hub hosts all ten clients,
so it sees every reply the cluster produces; a reply for somebody else is proof
that the replicas are executing and signing, and a request queued behind that
work has not failed, it is waiting. The heartbeat is recorded before the reply is
matched against anything, so a reply for another client, and a late reply for a
request this client already gave up on, both count. The cap is there because that
argument has a hole: a cluster could answer nine clients forever and never the
tenth, and something has to end that request.

The counter is a count of **transmissions**, not of expiries: it is 1 as soon as
the request has been sent once. A read-only request that falls back to consensus
(§4) keeps the attempts it has already made rather than starting a second budget —
it is the same request continuing on a different path.

Two consequences worth stating.

* **Sets that can never agree still terminate.** Set 7 has no quorum of valid
  replicas, so nothing ever replies to a transfer; its four transfers are
  abandoned 12 s in, at their fourth attempt and the end of the first silent
  window, exactly as before.
* **A set that ends in a give-up says which half of the rule ended it.** The
  per-transaction line reads
  `NO REPLY after 4 attempt(s) (no replica has answered any client for 12.004s)`
  or `(attempt cap of 20 reached)`.

### How transactions are submitted

Clients are closed-loop: a client does not issue its next request until the
previous one has received a replica-quorum reply. A local `NoReply` stops that
client for the rest of the set; later rows are reported as skipped with zero
attempts. Different clients run in parallel, as the spec asks. A set deadline
cancels and joins all producers before inspection or reset. Generation-bound
submission prevents a worker from an earlier reset entering a later set.
To make the leader's arrival order match the order written in the test file —
which matters for set 2, where `(H, I, 11)` only succeeds if `(G, H, 1)` ran
first — a client's **first** request in a run is delayed by
`row index × 10 ms`. Its later requests follow its previous reply immediately,
so the stagger does not distort the 50-transaction throughput test.

**Deviation worth flagging:** a read-only row is issued only after every
transfer listed above it in the same set has completed. Nothing in the spec
requires this, but with fully concurrent submission the value a trailing
`(E)` returns would be a race, and the test files clearly intend the trailing
read to observe the finished state (set 1's `(E)` is meant to return 14).
Transfers among themselves are still fully concurrent.

---

## 8. The print functions

All four are driver commands that fetch structured data from the replicas over
the control RPC and render it; nothing is scraped from replica stdout.

* **`PrintDB`** — one row per replica: its current view, the balance of each of
  the ten clients, and the total (which must stay at 100).
* **`PrintStatus(seq)`** — the status of that sequence number at each of the
  seven replicas, with the required labels `PP` / `P` / `C` / `E` / `X`. In
  `--auto` mode the driver prints one line per sequence number that any replica
  has a log entry for.
* **`PrintLog(node)`** — the replica's header (identity, the **liveness the set
  configured it with** — `alive=true` for a replica in the set's live list,
  `alive=false` for one left out of it — view, current leader, Byzantine
  configuration), its counters (executed, pre-prepares sent,
  view-changes sent, new-views sent, invalid signatures dropped, in-dark drops,
  other rejects, foreign-epoch drops), one line per sequence number with the request metadata
  (`seq`, `view`, `status`, digest, the request, client, timestamp, votes
  collected, size of the prepare certificate it holds), the requests still
  pending, and the ordered event trace (pre-prepares, adoptions, rejections,
  attacks applied, timer expiries, view changes, executions). Three further
  lines and one further column appear only when the bonus feature they belong to
  was switched on: the fast path adds `path=` to each row and its four counters
  (§10.2), threshold signatures add the certificate accounting line (§10.3), and
  checkpointing adds its own counters (§10.1).
* **`PrintCheckpoints`** — printed by `--auto` only when `--checkpoint-period`
  switched checkpointing on, and available at the prompt either way. One block
  per replica: the checkpoint period it is
  running, how far it has executed, its latest stable checkpoint, then one line
  per sequence number it holds checkpoints for (its own digest, how many of the
  messages it holds agree, whether that is a stable certificate, and who signed
  them), and finally any state it fetched from a peer and installed. §10.1 has
  a worked example.
* **`PrintView`** — every `NEW-VIEW` message exchanged during the current set,
  deduplicated across replicas, with **all** of its parameters: the view, the
  new leader, which replicas accepted it, the full `V` set (each `VIEW-CHANGE`
  with its sender, target view, `min-s` and every prepared certificate it
  carries) and the full `O` set (every pre-prepare, no-ops included). It then
  lists the view-change **rounds** that were observed, including rounds that
  produced no new-view because the designated leader was faulty — that is the
  only place the failed round of set 9 (view 2, led by the crashed `n2`) is
  visible.

The order they are printed in after a set — the result block, `PrintDB`,
`PrintStatus`, `PrintView`, `PrintCheckpoints` when it is on, then `PrintLog`
for all seven replicas — lives in one place, `Driver.render`, and so does the
walk over the replicas that produces them.

`render` runs once per set, when the set completes, in every mode: interactive,
`--auto` and `--auto --summary`. It returns the report as an ordered list of
(section, text) pairs, which the driver keeps. In the interactive mode that
means the seven replicas are walked before the prompt appears rather than when
`printall` is typed — that is the cost of `printall` being a replay, and it is
paid in the same place `--auto` has always paid it. Printing is then only a
selection from that list — `Driver.Report` takes the sections it is to print and
writes their stored text:

| what prints | which sections |
| --- | --- |
| `--auto` | all of them |
| `--auto --summary` | the result block and `PrintDB` |
| the prompt, after a set | the result block |
| `printall` | all of them, again |

Nothing renders twice, so `printall` is the `--auto` block for that set byte for
byte, and the sections a mode does not print are exactly the ones it can still
be asked for later. The individual prompt commands are the live path and are
unaffected by this: they call `PrintDB`, `PrintStatus`, `PrintLog`, `PrintView`
and `PrintCheckpoints` directly and get the cluster as it is when they are
typed.

---

## 9. Flushing between sets

Before each set the driver sends `flush` to all seven replicas and resets the
client hub. A flush clears the log, the datastore (back to 10 units each), the
executed/timestamp tables, the pending set, all view-change state, the
statistics and the event trace; it sets the view back to 1 and the sequence
counter back to 0; and it installs the set's liveness and Byzantine
configuration. The clients' timestamp counters and view estimates are reset too.
Every set is therefore completely independent.

### 9.1 What the epoch covers

The flush cannot stop a message that has already left. When it runs, the
previous set's traffic can still be sitting in an outbound queue, inside a TCP
frame, or inside the timing attack's `time.Sleep`; a client retry, a relayed
request or a late reply can be a hop behind. Nothing else in the protocol tells
such a message apart from the new set's, because the flush puts the view back to
1 and restarts every client's timestamp counter at 1 — so a `VIEW-CHANGE` for
view 2 still reads as an advance on view 1, a stale `PRE-PREPARE` still matches
the current view, and a stale `REPLY` still carries the timestamp the new set's
first request is waiting on.

Two separate counters handle this, and they cover different things:

* **The local generation counters** (`Node.epoch`, `Hub.epoch`) invalidate work
  this process armed for itself: the replica's view-change timer, the client's
  retransmission timer, and the goroutine the timing attack uses to delay a
  send. Each is bumped by the flush and re-checked when the callback runs, so a
  callback from the previous set does nothing. This is a **sender-side** guard
  only: it stops a message being created, not one already on its way.

* **The set epoch** is the guard on the **receiving** side. The driver bumps one
  counter per flush and hands the same value to all seven replicas (in
  `SetConfig.Epoch`) and to the client hub (`Hub.Reset`). It is the first field
  of the canonical encoding of **every** signed message — request, pre-prepare,
  prepare, both certificates, commit, reply, view-change and new-view — so it is
  covered by the signature and cannot be rewritten in flight. A replica checks
  it in `Node.Deliver` before it looks at anything else, and the client checks it
  in `Hub.deliver` before it matches a reply against the request in flight. A
  message of another set is dropped and counted; `PrintLog` reports the count as
  `foreign-epoch-dropped`, and `Hub.ForeignEpochDrops` is the client's tally.

  Messages nested inside another message are checked too, not just the outer
  envelope: the prepares inside a prepare certificate, the
  commits inside a commit certificate, the view-change messages inside a
  new-view, and the prepared certificates inside a view-change's `P` set. The
  no-op request the new leader uses to fill a gap carries the epoch as well, so
  no-op digests do not repeat across sets.

  The epoch is *not* a defence against a Byzantine replica: a faulty node signs
  with its own key and can stamp the current epoch on anything it likes. It
  separates sets, which is all it is for.

### 9.1.1 The stall hook

`SetConfig` carries one fault injector that is not a Byzantine behaviour and
that no test file can ask for: the **stall hook**. A replica configured with it
stops sending for `StallMs`, queueing everything it would have sent, releases
the queue in order, sends freely for `StallRunMs`, and stalls again, up to
`StallCycles` times. `StallAfterSends` says how many messages it may send
before the first stall.

It exists because the failure in “Set 10 under load” is a scheduling failure, and the way to
study a scheduling failure is to schedule it. A stalled replica is not crashed
and not uniformly slow: it is absent for a while and then catches up, and —
this is the part that matters — **its timers keep running while it is absent**,
because a timer callback is a wakeup rather than work. That asymmetry is
exactly what an oversubscribed machine does to a replica, and it is what the
`time` attack cannot express. `internal/driver/spurious_viewchange_test.go`
uses it to reproduce the storm on demand.

### 9.2 A replica that is not in the set

A replica that is not in the set's `Live` list drops every protocol message,
sends nothing, and runs no timers — it simply does not participate.

### 9.3 When something goes wrong

The seven replicas are separate processes, so the run has to survive one of them
going away, and it must never stop without saying why.

* **Replicas leave with their driver.** `run` hands every replica it spawns a
  pipe on standard input and holds the write end; `pbftbank node --exit-with-parent`
  shuts the replica down as soon as that pipe reports end of file, which happens
  the moment the driver is gone, however it died. Without this a driver that is
  killed rather than shut down leaves seven replicas holding `9101`..`9107`, and
  then **every later run fails at start-up** with a bind error, which looks
  nothing like the original crash.
* **A replica that stops answering is a result, not a fatal error.** If a replica
  does not answer the inspection calls at the end of a set, the driver prints
  `! replica did not answer the inspection calls: nX: ...` in that set's report,
  leaves it out of the consistency and conservation checks, and finishes the set.
* **A set that cannot even be set up does not abort the run.** If the flush at
  the start of a set fails, the driver prints
  `!! set N could not be run: ...` where the report would have been, runs the
  remaining sets, and only then exits non-zero naming the sets it skipped.
* **No silent exit.** Every path out of `pbftbank run` prints why first, panics
  included, and every one of them stops the replicas on the way out.

---

## 10. The bonus optimisations

The specification lists four optional optimisations (§3 of the handout). This
section covers the ones that are implemented, what each changes about the
supplied test file, and what it costs.

**All of them are off unless they are asked for.** An optimisation that changed
the output of a plain run would not be optional, so checkpointing waits for
`--checkpoint-period`, the fast path for `--fast-path`, threshold signatures for
`--threshold-signatures`, and the SmallBank workload is only reachable through
`bench`. With none of them given, the program prints what it printed before any
of this was written; §10.5 is the test that keeps it that way.

### 10.1 Checkpointing

Decentralised, PBFT style. After executing every `--checkpoint-period`'th
request a replica multicasts a signed `CHECKPOINT(n, d, i)`, where `n` is its
execution point and `d` is the SHA-256 digest of its **state**: the datastore
and the per-client last-reply table, both in a canonical, sorted encoding. No
leader is involved.

| message | signed body |
| --- | --- |
| `CHECKPOINT` | `"CHECKPOINT"`, epoch, seq, state digest, from |
| `STATE-REQUEST` | `"STATE-REQUEST"`, epoch, seq, digest, from |
| `STATE-RESPONSE` | `"STATE-RESPONSE"`, epoch, seq, digest, from, the state itself |

The state digest covers the last-reply table as well as the balances, so two
replicas that reached the same balances by different routes do not produce the
same checkpoint — and a replica that installs somebody else's state inherits the
exactly-once table with it and cannot re-execute a retransmitted request.
Snapshot installation validates matching balance/key lengths, sorted unique
keys, and the reply-table shape, then replaces the datastore exactly. The
reconstructed state must reproduce the certified digest. The last timestamp and
cached reply suppress an equal-timestamp retry after transfer even though the
local request-digest cache was cleared.

**A complete checkpoint certificate is required for recovery.**

A checkpoint is **stable** at `n` when a replica holds `2f+1 = 5` matching
`CHECKPOINT`s from distinct authenticated replicas for the same epoch, sequence
number and state digest. State transfer starts only after obtaining that proof
for a point above local execution, unless the replica already has the committed
prefix and can execute it normally. Installation requires the same five-message
proof, a valid donor signature and a snapshot that reproduces the certified
digest. Three or four checkpoint messages cannot authorize state installation.
The proof can arrive through individual checkpoints or a validated certificate
inside `VIEW-CHANGE`/`NEW-VIEW`, following the stable-checkpoint recovery in
[PBFT sections 4.3-4.4](https://www.usenix.org/legacy/publications/library/proceedings/osdi99/full_papers/castro/castro_html/node4.html).

The earlier three-message fetch/install policy was an additional implementation
rule, not an explicit rule in the original paper or assignment, and has been
removed. In **set 4**, `n6` hears only `n2` through `n5`: `n7` is offline and
`n1` hides messages from it. Without a complete certificate, `n6` remains at its
previous state even when checkpointing is enabled.

The `STATE-REQUEST` goes to every replica in the certificate rather than to one
of them. A certificate names at most seven replicas, so the traffic is trivial,
and asking only the first stalls the whole mechanism whenever that replica is
the Byzantine member, has gone away, or — when the certificate arrives
second-hand inside a `VIEW-CHANGE` — is not in this set at all.
Each unsuccessful attempt times out and retries with the currently known
donors. Newly learned donors are contacted immediately; a reset, quiesce, or
shutdown cancels the previous generation's attempts.

Live messages have a bounded sequence admission window: above the stable
checkpoint and at most `max(200, 2*checkpoint-period)` slots ahead. With
checkpointing disabled, the window advances with execution and keeps all logs.
Slots certified in the current `NEW-VIEW` may bypass the local future bound
and, without a covering stable checkpoint, still receive votes after local
execution so lagging replicas can finish recovery.

**Nothing is garbage-collected.** The handout is explicit that the data of
completed consensus instances must be kept, so `PrintLog` and `PrintStatus`
still answer for sequence numbers below a stable checkpoint, and the snapshot
behind *every* checkpoint is retained so that a peer catching up later can still
be served. What a stable checkpoint buys here is the boundary, not the space.

**The view change.** `VIEW-CHANGE` now carries `min-s`, the sender's latest
stable checkpoint, and `C`, the `2f+1` matching `CHECKPOINT`s that prove it; its
`P` set holds only what it prepared **above** `min-s`. A receiver rejects a
`min-s` without a valid certificate, and rejects a `P` entry at or below a
certified `min-s` — otherwise a replica could truncate its history and
re-propose what the checkpoint already settled. `NEW-VIEW`'s `min-s` is the
highest one any view-change in `V` proves, and `O` covers `min-s+1 .. max-s`
instead of `1 .. max-s`. A replica whose execution point is below `min-s` cannot
fill that gap from `O` — nothing re-proposes those sequence numbers — so
installing the new view makes it adopt the certificates in `V`, see `2f+1`
matching checkpoints ahead of itself, and fetch the state.

**A crashed replica does not catch up.** It records the checkpoints it receives,
as the handout requires, but installing a state it never executed would advance
the protocol further than any of the messages it is withholding. Without that
rule the crashed `n2` of set 3 ends the set with the real balances instead of
its untouched ten units.

**`PrintCheckpoints`** is the inspection command (`printcheckpoints`,
`checkpoints` or `cp` at the prompt; part of `--auto`). It reports locally
received signatures, the stable checkpoint and completed state transfers.
`matching=4/4` means all four received messages agree; it does not meet the
five-signature threshold. A peer can hold a complete certificate while another
replica still has four messages because the faulty sender hides messages from
that receiver. Likewise, a later checkpoint can become stable without every
earlier checkpoint first becoming stable locally.

**What it changes about the test file.** The default period is **0, which
switches checkpointing off entirely**: no `CHECKPOINT` is multicast, no
`VIEW-CHANGE` carries a certificate, `min-s` stays 0 everywhere and `--auto`
prints no `PrintCheckpoints` section, so `pbftbank run` with its defaults
produces exactly the results in §12. PBFT's usual window is a checkpoint every
hundredth executed request, which `--checkpoint-period 100` asks for and which
no supplied set reaches — the longest, set 10, executes fifty. Lowering the
period enables checkpoint generation and certified recovery, but does not
lower the quorum. In set 4, both period 2 and period 3 leave `n6` unchanged
while it has only four matching messages. Recovery with five matching
checkpoints is covered separately by the node-level network test and by
recovery from a certified `NEW-VIEW`.

### 10.2 Optimistic phase reduction (the fast path)

The specification's third bonus part uses an optimistic all-seven path. In the prepare
phase the collector waits up to `--fast-path-wait` (default 100 ms) for
`PREPARE`s from **all** `3f+1 = 7` replicas rather than stopping at the `2f+1`
quorum. If it gets them it multicasts a `FULL-PREPARE-CERTIFICATE` carrying all
seven prepares; a replica that verifies one goes straight to `C` and then `E`
and **sends no `COMMIT` at all**. If the wait expires short of seven, the
collector falls back to the ordinary `2f+1` `PREPARE-CERTIFICATE` and the commit
phase runs exactly as before.

| message | signed body |
| --- | --- |
| `FULL-PREPARE-CERT` | `"FULL-PREPARE-CERT"`, epoch, view, seq, digest, from, number of prepares |

**Why it is safe.** The commit phase exists to make a request recoverable across
a view change: `2f+1` prepares say a quorum agreed *in this view*, and only the
commit certificate says the next leader will be able to find it. If **every**
replica prepared, that second statement is already true — any later quorum of
`2f+1` view-change messages contains at least `2f+1-f = f+1` correct replicas
that prepared it, and no Byzantine replica can forge a competing certificate in
a higher view. So a full certificate is a licence to skip the phase, and a
certificate of `2f+1` is not: a replica rejects a `FULL-PREPARE-CERT` carrying
fewer than `3f+1` distinct valid prepares, which is what stops a faulty
collector re-labelling a plain quorum as a full one.

Every voter retains its latest own vote per slot and includes it in a separate
`FastP` set in `VIEW-CHANGE`, even if the collector never sent it the full
certificate. The new leader groups these signed votes by slot and digest. A
digest qualifies with `f+1` distinct reporters; its recovery view is the third
highest reported vote view. The candidate competes with ordinary prepared
certificates by view, with the ordinary certificate winning a tie. Matching
votes may span views, so partial re-proposal cannot erase their evidence.
Threshold mode verifies the individual n-of-n shares in this recovery evidence.
Full-certificate recipients additionally retain their certificate in ordinary
`P`. `PrintView` displays the fast votes that justified recovery. Receivers reject
full certificates when `--fast-path` is disabled.

**Which sets take it.** The condition is narrower than "no Byzantine replicas":
the collector needs a vote from every one of the seven, so all seven must be
live *and* each must vote in the view that orders the request.

| set | fast path | why |
| --- | --- | --- |
| 1 | **yes**, every instance | seven live, none faulty |
| 5, 6 | **yes**, after the view change | seven live; `n1` is faulty only *as leader*, so once `n2` takes over all seven vote |
| 2, 8 | no | five and six live |
| 3, 9 | no | a crashed replica sends no prepare |
| 4 | no | six live, and the leader keeps `n6` in the dark, so `n6` never sees a pre-prepare to vote on |
| 7 | no | five live and one signs everything wrongly |
| 10 | **no** | seven live and only `n7` faulty — but `n7`'s in-dark attack targets `n1`, which is the collector, so its prepare never arrives |

Set 10 is the one worth calling out, because it looks like the ideal case and is
not: fifty transfers, seven live replicas, one Byzantine node whose only
misbehaviour is to hide from two others — and one of those two is the leader.
Every one of its fifty instances falls back. That is the mechanism working as
specified rather than a gap in it, and it is why the throughput comparison below
uses a set that *can* take the fast path.

**What it costs and what it saves.** Per instance the normal path sends
`4(n-1) + 2(n-1) = 30` messages at `n = 7`; the fast path sends 18, because the
commit votes and the commit certificate are both gone — **40% fewer messages and
one of the four linear hops**. Fifty transfers with seven honest live replicas
(the same ring as set 10, with the Byzantine column empty), real binary, three
runs each:

| | throughput | average latency |
| --- | --- | --- |
| `--fast-path` | 483, 489, 490 replies/s | 3.6, 2.7, 3.0 ms |
| shipped default (the commit phase always runs) | 467, 452, 471 replies/s | 4.4, 6.0, 4.3 ms |

A fallback is not free: the collector spends the wait before the commit phase
even starts, so the sets that cannot take the fast path get slower by roughly
one wait per pipelined batch of instances — sets 2 and 3 go from 79 ms to
182 ms, and set 10's fifty instances from 167 ms to 658 ms. **That is why the
fast path is off by default:** it makes the sets that can take it faster and
every set that cannot slower, and a bonus feature may do neither to a plain run.
Without `--fast-path` the collector stops at the `2f+1` quorum, sends the
ordinary certificate and runs the commit phase, and the per-set timings are the
original ones. The wait has to stay well under the
view-change timer for the same reason; 100 ms against a 1200 ms replica timer
leaves ample room, and no set gains a view change from it.

With `--fast-path`, `PrintLog` names the path each instance took (`path=fast` or
`path=normal`) and reports the per-replica counters `full-certificates-issued`,
`committed-fast`, `committed-slow` and `fallbacks`. Without it there is only one
path, so neither the column nor the counters are printed.

### 10.3 Threshold signatures

Shoup's practical threshold RSA scheme (Eurocrypt 2000), implemented over
`math/big` in `internal/tsig`, and **off unless `--threshold-signatures` is
given**. With it, a `PREPARE` no
longer carries the replica's ed25519 signature: it carries *shares* of a
threshold signature over the statement the vote makes — "I am prepared for
`(seq, digest)` in `(epoch, view)`". The collector combines `2f+1` of them into
**one ordinary RSA signature** and puts that in the certificate instead of the
`2f+1` individual votes. The ed25519 key is untouched and still signs everything
else: requests, pre-prepares, the certificates' own envelopes, replies,
view-changes, new-views, checkpoints and state transfers.

**The scheme.** The dealer picks `N = pq` from two *safe* primes `p = 2p'+1`,
`q = 2q'+1`, so the subgroup of squares mod `N` is cyclic of order `m = p'q'`;
it shares `d = e⁻¹ mod m` with a degree `t-1` polynomial, `s_i = f(i)`. Party `i`
signs `x` as `x_i = x^{2Δs_i}` with `Δ = n!`, and publishes verification keys
`v`, `v_i = v^{Δs_i}`. Combining is Lagrange interpolation in the exponent,
integral thanks to `Δ`:

```
λ_i = Δ · Π_{j∈S, j≠i} (0-j)/(i-j)          is an integer
w   = Π_{i∈S} x_i^{2λ_i} = x^{4Δ²d},  so   w^e = x^{4Δ²} = x^{e'}
a·e' + b·e = 1   (e is prime and > n)  ⟹   y = w^a x^b  satisfies  y^e = x
```

`y` is an ordinary RSA signature: anybody with `(N, e)` verifies it in one
exponentiation. The message hash is squared before signing so that it lies in
the group of squares, which is what the derivation above needs.

**Correctness proofs.** Each share carries a non-interactive Chaum-Pedersen
proof that `log_{x⁴}(x_i²) = log_v(v_i)` — that it was made with the exponent the
verification key commits to. That is what lets a *single bad share* be
identified and dropped rather than merely condemning the whole certificate, and
it is exactly what the `sign` attacker produces. The collector does not pay for
it on the happy path: verifying one proof costs a full-width exponentiation
(10.0 ms measured) while verifying the *combined* signature costs one with the
small public exponent (0.049 ms), so it combines optimistically, checks the
result against the public key, and only then falls back to the proofs, drops
what fails them and retries.

**Two keys, and why.** The fast path (§10.2) needs to prove that **all** `3f+1`
replicas prepared, and a combined `2f+1` signature proves five signers and no
more — a faulty collector could present one as a full certificate and the
replicas would skip the commit phase on the strength of a plain quorum. So the
dealer deals a **second, `n`-of-`n` key**, and a `FULL-PREPARE-CERTIFICATE`
carries a signature under that one: it cannot be produced at all without a share
from every replica, which is precisely the statement the fast path has to make.
A `PREPARE` therefore carries two shares, one per key, and a `COMMIT` carries
the quorum share alone. (The specification offered the alternative of keeping
one key and treating the extra shares' validity as the fast-path condition; that
was rejected because the *certificate* then no longer carries the proof, only
the collector's word for it.)

**Two statements, and why they must differ.** The two keys are dealt from the
same safe primes, so they share the modulus `N` *and* the exponent `e`: their
public keys are identical, and only their sharing polynomials differ. An RSA
signature is the **unique** `e`'th root of the message in the group of squares,
so a combined signature under one key is bit for bit the combined signature
under the other over the *same message* — verification cannot tell them apart,
because verification never sees a polynomial. Had both keys signed
`PREPARED(...)`, a genuine `2f+1` quorum signature would *be* the `n`-of-`n`
signature over it, and a faulty collector holding only a quorum of shares could
present it as a `FULL-PREPARE-CERTIFICATE` — exactly the forgery the second key
was introduced to prevent.

The separation is therefore made at the **message**, not at the key. The quorum
key signs `PREPARED(epoch, view, seq, digest)`; the `n`-of-`n` key signs a
domain-separated `ALL-PREPARED(epoch, view, seq, digest)`, and
`verifyFullSig` checks a full certificate against that one. A quorum of shares
can produce a signature over `PREPARED` and nothing else, so it can never verify
as a full certificate. (Dealing the two keys over *different moduli* would work
too, at the cost of a second safe-prime pair; the distinct statement costs
nothing and also survives a dealer that reuses a modulus.)
`internal/node/threshold_test.go` asserts it: a `2f+1` signature over `PREPARED`
does not verify under the full key over `ALL-PREPARED`, and a replica rejects a
`FULL-PREPARE-CERTIFICATE` built from one.

The `ALL-PREPARED` signature is also what a replica that committed on the fast
path holds as its prepare proof, and it is what the `P` set of its `VIEW-CHANGE`
carries, so `validPrepareProof` accepts either statement's signature: "all
`3f+1` prepared" is strictly the stronger claim than "`2f+1` prepared", and the
two statements differ, so neither can stand in for the other by accident.

**Certificate size**, mean gob-encoded bytes of the certificates `n1` issued in
set 1:

| certificate | ed25519 votes | threshold signature |
| --- | --- | --- |
| `PREPARE-CERT` / `COMMIT-CERT` (`2f+1`) | 1380 | **923** |
| `FULL-PREPARE-CERT` (`3f+1`) | 1898 | **1155** |

The signature part is constant — 256 bytes — however large the quorum; what
remains is the header and the embedded pre-prepare, which carries the client's
request and does not shrink. So the saving is 33% and 39% here and would grow
with `n`, which is the specification's point.

**Cost.** Measured on this machine, per operation on the 2048-bit modulus:

| operation | time |
| --- | --- |
| produce one share (including its proof) | 11.7 ms |
| verify one share's proof | 10.0 ms |
| combine `2f+1` shares | 0.49 ms |
| verify a combined signature | 0.049 ms |

Producing shares dominates, and it is paid by every replica on every vote —
three exponentiations, two of them for the proof. Set 10, fifty transfers, real
binary, three runs each:

| | throughput | average latency | set elapsed |
| --- | --- | --- | --- |
| shipped default (ed25519 votes) | 81, 81, 81 replies/s | 106 ms | 0.62 s |
| `--threshold-signatures` | 8.8, 9.0, 8.7 replies/s | 1.08 s | 5.5 s |

That is an order of magnitude, and it is the honest headline: **the certificate
gets smaller and the protocol gets slower**, because RSA share generation is
expensive and ed25519 is not. The whole `testcases.csv` run goes from 41 s to
46 s and `demo.csv` from 7 s to 11 s.

That order of magnitude is why it is off by default: a bonus feature may not
change what a plain run prints, and a set that takes nine times as long has
changed it. **Nothing but the durations changes**, though — every balance in
both test files, every completed view change and every reply count is identical
with it on and off — so `--threshold-signatures` is a clean A/B, and a replica
accepts whichever form it is sent, so the two are interoperable per certificate.
The certificate accounting line of `PrintLog` (`certificates-issued`,
`authentication`, `mean-encoded-size`, `bad-shares-dropped`) is printed only
with the flag on, for the same reason.

The tests keep to ed25519 votes (`testTune` sets it off) because three
exponentiations per vote across every set of every run would multiply the
suite's cost by an order of magnitude for no extra coverage;
`internal/driver/threshold_test.go` is where whole sets are run with it on, and
`internal/node/threshold_test.go` holds the two-statement separation above.

**Security caveat.** The dealer is *trusted*, as Shoup's scheme assumes: it knows
`d` and hands out the shares. Worse, for this simulation the dealer is
deterministic and **its two safe primes are compiled into the binary**
(`internal/tsig/primes.go`), so that the driver and the seven replica processes
derive identical keys without a key-distribution round and without spending
minutes each on a safe-prime search — searching for these two took 13 s and
2 m 25 s. That is the same shortcut `internal/keys` takes for the ed25519
identities and it has the same consequence, stated plainly: **the factorisation
of this modulus is in the source tree, so the private exponent is public and the
scheme as deployed here provides no secrecy at all.** A real deployment would
run distributed key generation, or use a dealer that is destroyed afterwards,
and would never ship `p` and `q`. `crypto/rsa` is used for the key type and the
public-key verification, but not for generation: it does not produce safe
primes, which the scheme requires.

### 10.4 The SmallBank benchmark

The specification's fourth bonus part. SmallBank (Cahill, Röhm and Fekete, TODS
2009) models a retail bank: every customer holds a **checking** and a **savings**
balance, six transaction types touch them, and the accesses are skewed so that a
small hot set receives most of them.

The point of running it here is that it is **not a separate system**. An
operation is an ordinary signed client request; the leader orders it; the
replicas execute it against the same key-value datastore that holds the ten CSV
clients' balances, under the keys `acctN:checking` and `acctN:savings`. So every
measured operation goes through pre-prepare, prepare, commit (or the fast path),
execution and reply, with the same signatures, the same view-change timers and
the same exactly-once table.

| transaction | effect |
| --- | --- |
| `Balance(N)` | read-only: the customer's total holdings. Takes the read-only path (§4) and falls back to consensus if it cannot gather `2f+1` matching replies |
| `DepositChecking(N, V)` | checking += V |
| `TransactSavings(N, V)` | savings += V, signed; a withdrawal that would overdraw the savings account is refused |
| `Amalgamate(N1, N2)` | everything `N1` holds moves into `N2`'s checking; `N1` is left at zero |
| `SendPayment(N1, N2, V)` | V moves from `N1`'s checking to `N2`'s, if it is there |
| `WriteCheck(N, V)` | V leaves checking, **with a one unit penalty** when it exceeds the customer's total holdings — SmallBank's bounced cheque |

**Money is not conserved by a SmallBank run, on purpose.** The two deposits add
money from outside the bank and the bounced cheque destroys it; only `Balance`,
`Amalgamate` and `SendPayment` conserve. The report therefore prints each
replica's totals and states the property that does hold — **the seven rows must
agree with each other** — rather than claiming an invariant the workload breaks.
`TestTheConservingMixConservesMoney` runs the conserving subset and requires the
total to be exactly what the accounts were funded with.

**Running it.** Either as a subcommand or from the per-set prompt:

```powershell
.\pbftbank.exe bench --ops 200 --accounts 100 --hot 10 --skew 0.9 --clients 10
```

```
set 3> bench 200
```

`--checking`, `--savings`, `--max-amount`, `--seed` and six `--mix-*` weights
tune the rest; `--threshold-signatures` and `--fast-path` are accepted too,
which is what the comparisons below use. The accounts are funded by the
per-set flush rather than by a warm-up workload: every replica is handed the
identical instruction, so they all start from the identical datastore, which is
what an initial snapshot is, and the funding stays out of the measurement. The
run flushes the cluster like any test set, so a CSV set run afterwards is
unaffected.

**Measured**, 200 operations over 100 accounts (10 hot taking 90% of accesses),
10 concurrent closed-loop clients, real binary, seven honest replicas:

| configuration | throughput | mean | median | p99 | failure rate |
| --- | --- | --- | --- | --- | --- |
| `--threshold-signatures --fast-path` | 15.1 ops/s | 629 ms | 681 ms | 1431 ms | 10.0% |
| `--fast-path` alone | 61.1 ops/s | 34 ms | 21 ms | 34 ms | 12.0% |
| shipped defaults (neither) | 62.8 ops/s | 41 ms | 30 ms | 44 ms | 11.5% |

The failure rate is the workload's own: `SendPayment` and `TransactSavings` are
refused when the account cannot cover them, and with 90% of accesses landing on
ten accounts that `Amalgamate` keeps emptying, one operation in eight is
refused. No operation went unanswered in any run.

Two things in that table need explaining rather than averaging away.

* **`Balance`'s p99 is about 3 s** in every configuration, against a mean of
  ~110 ms. That is the read-only path meeting the case the specification
  describes: with ten clients writing to ten hot accounts, a read-only multicast
  sometimes cannot gather `2f+1` *matching* replies, because the replicas are at
  different points of the same total order. The client then waits out its timer
  and resubmits through consensus. It is the intended behaviour and the
  benchmark is what makes it visible.
* **The fast path looks free in that table** and is not. The `Balance` fallbacks
  dominate the wall clock — a closed-loop client blocked for 3 s issues nothing
  else — so they swamp the difference. Removing the read-only type
  (`--mix-balance 0`) leaves a write-only workload where the comparison is
  clean:

| configuration (write-only mix) | throughput | mean | median | p99 |
| --- | --- | --- | --- | --- |
| ed25519 votes, `--fast-path` | **336.9 ops/s** | 29 ms | 27 ms | 63 ms |
| ed25519 votes, shipped default | 214.2 ops/s | 46 ms | 42 ms | 86 ms |

That is the fast path's real effect on a seven-honest-replica workload: **57%
more throughput and a third off the latency**, which is what removing one of the
four linear hops buys. It is a better measurement than any of the CSV sets can
give, because set 10 — the only long one — cannot take the fast path at all
(§10.2).

### 10.5 The baseline test

The rule the four sections above work to is that a bonus feature may not change
the output of a plain run. `internal/driver/baseline_test.go` is what enforces
it. `tests/baseline/testcases.txt` and `tests/baseline/demo.txt` are the reports
this program produced before the bonus work, with explicit corrections for
set 7's view-change timer and the overlapping equivocation cases. The test runs
both CSV files on the shipped defaults and compares its report against them
**line for line**.

It compares both deployments: the in-process driver every time, and a built
binary's `run --auto` when it is told where one is (`-baseline.bin`, or the
`PBFTBANK_BIN` environment variable). Everything that describes the protocol has
to match exactly — every per-transaction result line, every `PrintDB` row, the
`PrintStatus` tables, the `PrintView` contents, the per-sequence `PrintLog` rows
with their vote counts, the per-replica counters, the pending lists, and the
money-conservation and agreement verdicts.

The following differences are normalised first because they are properties of
the machine or the schedule rather than of the protocol:

| normalised | why |
| --- | --- |
| elapsed times, per-transaction latencies, throughput | wall-clock measurements |
| the `alive=` field of the `PrintLog` header | the baseline has it wrong for all seven replicas in every set — see below. `TestThePrintLogHeaderReportsTheSetsLiveness` checks the corrected field directly instead |
| the order of one replica's recorded events, and which peers' `VIEW-CHANGE` messages it had logged | the events come from several goroutines, and a replica stops recording view-changes once it has entered the new view. The block is compared as a sorted multiset, with the sender of a `VIEW-CHANGE` and the trigger that started one (own timer, or `f+1` peers already moving) folded together |
| the consensus order of set 10 of `testcases.csv` and set 5 of `demo.csv` | those are the two sets in which a client submits more than one request in a segment. The stagger fixes the arrival order of each client's *first* request; its later ones follow its own previous reply and race with everybody else's, and three consecutive runs ordered them three different ways. For those two sets the sequence numbers are masked, the log rows and status lines are compared as sorted multisets, and the mid-flight balance a reply reports is masked with them — it moves with the order. What each request did, and the datastore every replica ends with, still have to match exactly |
| the number of view-change rounds in a set that starts rounds and completes none | this historical normalization covers round counters and diagnostics. Corrected set 7 waits at target view 2 with only four valid senders; its changed proposal events, votes and request logs have explicit corrected expectations. Replies, datastores, statuses, log rows and pending lists remain checked |
| positive attempt counts on answered requests | a reply can race with the next timeout. Reply counts, outcomes, balances, views and request paths remain checked; zero or malformed attempt counts remain visible |
| old-view arrival histories at the declared equivocation targets | for the recoverable overlapping cases, either the lower pre-prepare or the conflicting higher certificate can arrive first. Only recognized events and their attributable rejection counts are adjusted. Final logs/statuses, the exact prepared-certificate union, NEW-VIEW proposals and unrelated rejections remain strict. Before comparing the union, the test checks five actual view-change records with distinct registered senders, consistent prepared counts, and unchanged view/watermark metadata |

The `NO REPLY` lines are compared without their attempt count and without the
retry rule's verdict, which names the silence it measured in milliseconds; the
baseline predates the rule and names nothing (§7.1).

**The `alive=` field was wrong.** `PrintLog`'s header printed `alive=false` for
all seven replicas in every set of every run, live ones included. It was reading
the flag that stops a replica making progress, and the driver sets that flag on
every replica before it collects the logs, so what the header described was the
collection rather than the set. The flush now records the liveness it installed
in a field of its own and the header prints that: a replica in the set's live
list says `alive=true`, one left out says `alive=false`. A dedicated test checks
this field independently of the saved baseline.

---

## 11. Known limitations

* **Checkpointing requires both an enabled period and a complete certificate.**
  `--checkpoint-period` defaults to 0. With a positive period, a lagging replica
  still needs five matching authenticated checkpoints before recovery. In set
  4, `n6` receives only four checkpoint senders and remains stale; lowering the
  period does not change this. A validated certificate in a later view change
  can supply the missing evidence. Completed consensus logs are retained, as
  the handout requires.
* **A replica that catches up by state transfer has no log for the sequence
  numbers it skipped.** It installs the state, marks whatever entries it does
  hold as executed, and continues; `PrintStatus` shows `X` for instances it
  never received, because a checkpoint moves the state and cannot invent a log
  the replica never saw. It also sends no replies for those requests, which is
  harmless — the replicas that executed them normally already did.
* **Threshold signatures cost an order of magnitude in throughput.** They are
  implemented and switched on by `--threshold-signatures` (§10.3), and the
  certificate really does become
  constant-size — but producing a 2048-bit share with its correctness proof
  takes about 12 ms, and every replica pays it on every vote. Set 10 drops from
  81 to 9 replies per second, which is why the flag is off by default; nothing
  but the timings differs between the two.
* **A replica that misses a `FULL-PREPARE-CERTIFICATE` stalls until the view
  change.** On the fast path the certificate is the only message that carries
  the instance past `PP`, so a replica that loses it has no second chance the
  way a missed prepare certificate is covered by the commit certificate. Both
  transports can eventually drop a send after their bounded retries. Retained
  fast votes in `VIEW-CHANGE` now preserve the value even when the new view
  excludes the only replica that received the full certificate.
* **The benchmark's accounts are funded by the flush, not through consensus.**
  Every replica is handed the identical instruction and applies it before the
  run starts, so it is an initial snapshot rather than an unordered write -- but
  the funding is not itself ordered by the protocol. Warming up through
  consensus would order two hundred deposits before every run and measure
  nothing extra.
* **Client faults are not modelled.** The spec only asks for faulty replicas,
  and says explicitly that no access control is needed. Replicas do verify every
  client signature and reject bad ones.
* **Case 7 cannot form a valid view-change quorum.** Its five live replicas
  include the invalid-signature replica n3, leaving four valid senders. Honest
  replicas wait at their target instead of repeatedly advancing on timers with
  fewer than five valid view-change messages. The old baseline's n3 leadership
  in view 3 belonged to the earlier timer behavior and has been corrected.
* The single-set deadline (90 s) is a safety net so a pathological set cannot
  hang the run; it was never hit on the supplied test files.

---

## 12. Results on the supplied test files

The table below records the earlier disjoint-pair equivocation run. Its odd-slot
gap narrative for sets 5/6 predates the 2026-09-11 overlapping-pair change and
does not describe the current allocation. Fresh captures and the refreshed
Project 2 report document the new behavior; old benchmark measurements remain
historical measurements of their original builds.

`pbftbank run --tests tests/testcases.csv --auto` (seven real processes over TCP):

| set | attack | outcome | view changes | final balances (A..J) |
| --- | --- | --- | --- | --- |
| 1 | none, 7 live | all 5 replied; every replica `E` | 0 | `9 9 9 9 14 10 10 10 10 10` on all 7 |
| 2 | none, 5 live (exact quorum) | `(F,G,12)` correctly fails; other 4 succeed; read `(J)` = 21 with 5 replies | 0 | `10 10 10 10 10 10 9 0 10 21` on n1–n5 |
| 3 | `n2` crash | all 4 transfers execute; `n2` stays `PP` and keeps 10 each; read `(H)` = 14 with exactly 5 replies | 0 | `9 11 8 12 7 13 6 14 10 10` on n1, n3–n6 |
| 4 | `n1` time + dark(n6) | no view change; n1–n5 execute; `n6` stays `X` and stale | 0 | `9 10 10 10 11 10 10 10 10 10` on n1–n5 |
| 5 | `n1` equivocation(n6,n7) | gaps at the odd sequence numbers stall execution, timers fire, `n2` takes over and fills 1,3,5,7 with no-ops; all execute | 1 (view 2) | `9 9 9 9 10 10 11 11 11 11` on all 7 |
| 6 | `n1` time + dark(n6) + equivocation(n7) | same as set 5; `n6` also catches up under the honest new leader | 1 (view 2) | `9 9 9 9 14 10 10 10 10 10` on all 7 |
| 7 | `n3` sign, 5 live | only 4 valid replicas — **no agreement**; every instance stays `PP`, all clients give up | 0 completed (4–5 rounds attempted) | `10` everywhere |
| 8 | `n1` equivocation(n5,n6), 6 live | neither subset reaches a quorum, everything stalls at `PP`, `n2` takes over with an empty `O` and re-orders the four requests | 1 (view 2) | `9 11 8 12 7 13 6 14 10 10` on n1–n6 |
| 9 | `n1`,`n2` crash | two consecutive view-change rounds (view 2 dies with the crashed `n2`), `n3` leads view 3 and everything executes; `n1`,`n2` stay `PP` | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 10 10` on n3–n7 |
| 10 | `n7` dark(n1,n2), 50 transfers | all 50 execute on all 7 replicas | 0 | `10` everywhere (the workload is a closed ring) |

Money is conserved (100 units) on every live replica in every set, and every
honest live replica that was not kept in the dark ends each set with an
identical datastore.

### The two invariants each set is checked against

The last line of every set's report is

```
money conserved on every live replica: true; honest live replicas agree: true (4 comparable replicas, reference n3)
```

**Conservation** is per replica and needs no reference: every live replica's ten
balances must still add up to 100, whatever else it did.

**Agreement** compares datastores, so it needs a replica to compare against, and
not every replica may serve. A Byzantine one may hold anything, and one that a
Byzantine node keeps in the dark legitimately falls behind, because
checkpointing is off unless it is asked for (§10.1). The **reference is
therefore
the first live replica that is
honest, answering and not an in-dark target**, and every other replica meeting
the same three conditions is compared against it — which is why the report names
the reference and counts the replicas the comparison was drawn from. Set 10 is
the set that makes this matter: its first two live replicas, `n1` and `n2`, are
the in-dark targets of `n7`, so the comparison runs over `n3`..`n6`. Taking the
first live replica as the reference and merely excluding it from the comparison
compared nothing at all there, and the set reported agreement however far apart
the replicas were.

A set can also leave fewer than two comparable replicas, at which point there is
nothing to compare. The report then says
`honest live replicas agree: n/a (1 comparable replica)` rather than claiming a
check that never ran. None of the supplied sets is in that position — the
smallest comparison set is the four replicas of sets 4, 7 and 10.

Set 7 attempts four or five rounds rather than one per client timer because the
replica timer doubles across consecutive rounds and is only cleared by catching
up (§5.1); a set that can never agree therefore backs off instead of spinning.
The outcome — no agreement, everything `PP`, five give-ups, no view installed —
is unchanged.

**Set 7 takes about 27 s**, the same as it did under the fixed four-attempt
budget, and for a completely different reason. Its four transfers are abandoned
together 12 s in: the fourth attempt and the end of the first 12 s silent window
fall due at the same moment. The trailing read-only row `(H)` accounts for the
rest, and it is worth saying exactly why.

* The read is a **separate submission segment** (§7): a read-only row is issued
  only after every transfer written above it has finished, so its clock starts
  at 12 s, not at 0.
* It is then the one request in the set that *does* draw replies. Four of the
  five live replicas answer the read-only multicast immediately — only `n3`'s
  signature is bad — which is one short of the `2f+1` matching replies a
  read-only request needs. Those four replies are perfectly good evidence that
  the cluster is alive, so they **restart the hub's silence clock** at the
  moment the read is issued, and the twelve-second window then has to run again
  from there.

That is the retry rule working, not failing: the replicas really were answering.
A set with no trailing read finishes in the 12 s its transfers take.

The read's give-up lands on a boundary between the two halves of the rule, and
the boundary is worth recording rather than hiding. Its own replies arrive a
millisecond or two *after* it was dispatched, so at the expiry twelve seconds
later the hub has been silent for 12 s minus that millisecond — just short of
the window — and the request takes one more retransmission cycle, giving up at
15 s of silence and five attempts. In ten measured runs it ended at 27.08 s
eight times and at 24.08 s twice, the latter when those replies happened to land
on the other side of the same millisecond. Both are correct; the cost of the tie
is one retransmission cycle, and it exists because the shipped floor
(4 attempts x 3 s) and the shipped window (4 x 3 s) come due at the same
instant. Set 7's view-change round count follows the duration: 5 rounds at
27 s, 4 at 24 s.


### 12.1 Set 10 under load

Set 10 is the set that notices how busy the machine is, and it used to notice
badly. Fifty transfers are in flight at once, so a replica's pending set stays
non-empty for the whole burst; on a machine with nothing else to do the burst
takes about 130 ms, and on a loaded one it takes seconds.

**What went wrong.** With the timer armed once and never restarted (§5.1), a
loaded run deposed the leader 1.2 s into a burst it was working through
perfectly well. That first view change was spurious but survivable. What
followed was not: the new view was installed, its leader was equally starved,
the back-off had been cleared by the installation, so 1.2 s later the next
round started, and so on. Each round also *forgot* what the round before it had
prepared, because a slot re-proposed by a new view lost its prepared status and
so vanished from the P set of the next view-change — so the O sets came back
empty and the sequence-number space grew without anything ever executing.

**The residue the timer fix left behind, and what the retry rule does with it.**
Fixing the timer stopped the storm but left one thing that still looked like a
lost request and was not. Four attempts at three seconds is a twelve-second
budget, and a machine oversubscribed eight or sixteen times running a
race-instrumented cluster delivers a small fraction of its usual throughput, so
the budget expired while the replicas were still working through the backlog.
The old README recorded the workaround — repeating the run with
`--max-retries 20` gave 50/50 in six of six — which is the same thing as saying
the budget, not the protocol, was the problem. §7.1 replaced it with the
progress rule.

**The deterministic A/B.** A loaded machine cannot be asked to reproduce the
interesting regime on demand, so the stall hook is used to produce it exactly:
all seven replicas are squeezed in four cycles of *mute for 1.2 timeouts, run
for 0.4*, which is a cluster that is slow but visibly working. The same squeeze
is then run twice, once with the client budget capped at its attempt floor —
which is precisely the old rule — and once with the progress rule.
`TestTheProgressRuleBeatsAFixedBudget` is that test; four consecutive runs:

| | fixed budget | progress rule |
| --- | --- | --- |
| run 1 | 39/50 in 2.60 s, 2 rounds | **50/50** in 1.36 s, 1 round |
| run 2 | 37/50 in 4.70 s, 3 rounds | **50/50** in 1.37 s, 1 round |
| run 3 | 39/50 in 3.17 s, 2 rounds | **50/50** in 1.38 s, 1 round |
| run 4 | 39/50 in 3.16 s, 2 rounds | **50/50** in 1.37 s, 1 round |

The progress rule answers every request, and it does so in **less than half the
wall time**. That second part is not a bonus, it is the mechanism: a client that
abandons a request the replicas are still ordering leaves the request in their
pending sets, so their view-change timers keep running for work nobody is
waiting for any more, and the extra rounds are what stretch the fixed-budget
runs to three and four seconds.

**The loaded runs.** These are `--sets 10` against the *race-instrumented*
binary — itself about an order of magnitude slower than the ordinary one — with
eight busy-loop processes of twelve threads each competing for twelve cores,
six runs per arm. **The machine was shared with two other Go projects
throughout, so the absolute load is heavier than the table above this section
was measured at and the two are not comparable.**

| arm | replied, per run | worst | median |
| --- | --- | --- | --- |
| fixed four-attempt budget | 0, 0, 0, 0, 49, 0 | 0/50 | 0/50 |
| progress rule | 0, 50, 27, 43, 29, 36 | 0/50 | 32/50 |

The progress rule is better in five of the six pairs and never worse. It does
not reach 50/50, and the reason is worth recording rather than explaining away:
**at this load the cluster genuinely stops**. A separate diagnostic run under
four busy-loop processes, with the replicas' own counters read out of
`PrintLog`, ended the ninety-second set having executed **2 of 50** requests
across ten view-change rounds, with six of the seven replicas showing
`executed=0`. There were no replies because there were no executions; a client
that reports "no reply" there is reporting the truth. The rule promises not to
abandon a cluster that is still answering — which is what the deterministic A/B
above measures — and it cannot promise to rescue one that has stopped.

Measured on this machine, process deployment and the shipped defaults — which
switch none of the three bonus features on. Set 10 runs its 50 transfers in
**0.15-0.21 s**, all fifty replied; with `--threshold-signatures` the same set
takes **5.4 s, 9 replies/s at 1.08 s average latency** (§10.3). The whole
`testcases.csv` run takes about 39 s, 24 s of which is set 7 waiting out the
retry rule; `demo.csv` takes about 8 s. With threshold signatures on those are
46 s and 11 s.

Per-set elapsed on the shipped defaults, three consecutive runs of the real
binary: 0.08, 0.08, 0.08, 0.68, 1.39, 1.45, 24.08, 1.28, 3.66, 0.15 s. The
pre-bonus run that §10.5 compares against gave 0.08, 0.08, 0.08, 0.68, 1.35,
1.48, 27.08, 1.29, 3.67, 0.21 s.

---

## 13. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. The
protocol itself follows Castro and Liskov's PBFT paper and the linear-PBFT
description in the project specification and the course lecture notes. No code
was taken from any existing PBFT implementation.
