# CSE 535 Project 2 — Linear PBFT banking application (C++23)

**2026-09-10 repair note:** the C++ implementation now includes the protocol,
state-transfer, membership, timer and client-isolation repairs described in
[PROJECT2-CPP-FIXES.md](../../reports/PROJECT2-CPP-FIXES.md). That report records
the current validation. Timing and benchmark measurements retained below are
historical unless explicitly identified as a new measurement.

Go and C++ now share request-latency boundaries, stagger origins and full-precision
elapsed calculations. See [PROJECT2-TIMING.md](../../reports/PROJECT2-TIMING.md) for
the metric definitions and the shared-trace comparison runner.

A C++23 port of the linear-PBFT banking application: seven replicas
(`n1`..`n7`, so `f = 2`), ten clients (`A`..`J`, ten units each), signed
messages, the leader as collector in both linear phases, a read-only fast path,
PBFT view change with no-op gap filling and optimistic recovery evidence, and
the five Byzantine behaviours the assignment asks for. All four bonus parts are implemented and all
four are opt-in: checkpointing with state transfer, SBFT's optimistic phase
reduction, Shoup threshold signatures, and the SmallBank benchmark — see §15.

It is a port of the Go implementation in `../../project2`, which is the
behavioural reference: same protocol decisions, same timers, same CSV handling,
same Print functions, same expected results. Section 12 lists every place the
C++ deliberately differs and why.

Only the C++23 standard library, the OS API (Winsock2, `CreateProcessW`) and
three small vendored libraries are used; see §11.

---

## 1. Building and running (Windows 11, no Visual Studio)

The toolchain is the winlibs MinGW-w64 GCC 16.2 in
`C:\Users\huixu3\tools\mingw64\bin`, which also ships CMake 4.4 and Ninja 1.13.

In Git Bash:

```bash
export PATH="/c/Users/huixu3/tools/mingw64/bin:$PATH"
cd /c/Users/huixu3/code/distributed_systems/cpp/project2
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

In PowerShell:

```powershell
$env:PATH = "C:\Users\huixu3\tools\mingw64\bin;" + $env:PATH
cd C:\Users\huixu3\code\distributed_systems\cpp\project2
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

The binary is `build\pbftbank_cpp.exe`. It is called that, rather than
`bank.exe`, so it cannot be confused with the neighbouring projects' binaries or
with the Go `pbftbank.exe`; nothing in the code depends on the name, because
`run` locates the replica executable with `GetModuleFileNameW`. It is linked
`-static`, so it runs without the MinGW runtime DLLs.

### Run the official test file, prompting between sets (the default)

```powershell
.\build\pbftbank_cpp.exe run --tests tests\testcases.csv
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
  bench [ops]        run the SmallBank benchmark (default 200 operations)
  quit               stop
```

`printall` is a **replay**. When a set finishes, the driver renders that set's
whole report — the `=== Set N ===` summary and then every print function, in the
`--auto` order — into a buffer, and it does that in every mode, at the moment
`--auto` would have printed it. `printall` writes that buffer out unchanged, so
what it prints is byte for byte the block `--auto` printed for the same set: no
second rendering, no second measurement, nothing that can drift. It prints
`no set has completed yet` if it is somehow reached before a set has run.

The individual print commands — `printdb`, `printstatus`, `printlog`,
`printview`, `printcheckpoints` — are the other thing: each one asks the
replicas **now**. So the two can legitimately disagree, and after a `bench` at
the prompt they will: the benchmark flushes all seven replicas and re-seeds
their datastores, so `printdb` shows the benchmark's cluster while `printall`
still shows the report of the set that ran before it. That is the intended
reading — `printall` is the record of a set, the print commands are the state of
the deployment.

The prompt reads its commands from standard input, so the command works piped:

```bash
printf 'printall\nquit\n' | build/pbftbank_cpp.exe run --tests tests/demo.csv --sets 1
```

### Run everything without prompting

```powershell
.\build\pbftbank_cpp.exe run --tests tests\testcases.csv --auto
.\build\pbftbank_cpp.exe run --tests tests\demo.csv      --auto
```

In `--auto` mode every set is followed by `PrintDB`, `PrintStatus` for every
sequence number seen, `PrintView`, and `PrintLog` for all seven replicas —
plus `PrintCheckpoints`, but only when `--checkpoint-period` switched
checkpointing on (§15).

`--auto --summary` shortens that block to what the set did and the datastore it
left behind: the `=== Set N ===` header, the per-transaction result lines, the
counts and the two verdicts, and the `PrintDB` table — no `PrintStatus`, no
`PrintView`, no `PrintLog`, no `PrintCheckpoints`. It is the whole test file at
a glance, about 290 lines instead of about 3,250:

```powershell
.\build\pbftbank_cpp.exe run --tests tests\testcases.csv --auto --summary
```

It is a filter on the one report, not a second one. The report of a set is
rendered once, when the set finishes, as an ordered list of (section, text)
pairs; `--summary` selects two of those sections out of that list and prints
them as they were rendered. So a line that appears in both reports is not merely
the same line, it is the same bytes, and the short report cannot fall out of
step with the long one because there is nothing to keep in step. Without the
flag the `--auto` output is what it has always been, which §15.5's baseline test
pins. `--summary` on its own does nothing: the prompt prints these sections one
command at a time, and its `printall` is the whole block.

### Run the SmallBank benchmark

```powershell
.\build\pbftbank_cpp.exe bench --ops 200
```

Same seven replicas, same consensus path; §15.4.

### Flags

| flag | default | meaning |
| --- | --- | --- |
| `--tests` | `tests/testcases.csv` | test file |
| `--auto` | off | run every selected set without prompting |
| `--summary` | off | with `--auto`, print only the summary block and `PrintDB` for each set |
| `--sets 1,5` | all | run only these sets |
| `--verbose` | off | print protocol events as they happen |
| `--in-process` | off | run the replicas as event loops in this process instead of as processes (handy for debugging) |
| `--replica-timeout` | `1200ms` | replica view-change timer |
| `--client-timeout` | `3s` | client retransmission timer |
| `--attack-delay` | `150ms` | `ta`, the delay of the timing attack |
| `--max-retries` | `4` | the **floor** of the retry rule: transmissions a request must have had before it may be abandoned (§8) |
| `--stall-window` | `0` (= four client timers) | how long the hub must go without a reply for *any* client before it may abandon a request |
| `--max-attempts` | `20` | hard cap on the transmissions of a single request |
| `--stagger` | `10ms` | delay between successive request submissions |

The four bonus features are **off unless they are asked for**, so that a plain
run produces exactly the output the plain protocol produces — §15 is what each
of them costs and what it changes.

| flag | default | meaning |
| --- | --- | --- |
| `--checkpoint-period <n>` | `0` (off) | checkpoint every *n*th executed request (§15.1) |
| `--fast-path` | off | skip the commit phase when all 3f+1 replicas prepared (§15.2) |
| `--fast-path-wait` | `100ms` | with `--fast-path`, how long the collector waits for the last prepares |
| `--threshold-signatures` | off | one Shoup threshold signature per certificate instead of 2f+1 votes (§15.3) |
| `bench` subcommand | — | the SmallBank benchmark (§15.4) |

Durations accept the Go spellings (`1200ms`, `3s`, `1.5s`) and a bare number of
milliseconds.

### Starting a replica by hand

`run` normally spawns these itself, but a replica can be started directly:

```powershell
.\build\pbftbank_cpp.exe node --id n3 --listen 127.0.0.1:9403 `
  --peers n1=127.0.0.1:9401,n2=127.0.0.1:9402,n3=127.0.0.1:9403,n4=127.0.0.1:9404,n5=127.0.0.1:9405,n6=127.0.0.1:9406,n7=127.0.0.1:9407 `
  --client 127.0.0.1:9400 --verbose
```

All sockets bind to `127.0.0.1` only, so no run triggers a firewall prompt.
Replicas use TCP `9401`..`9407` and the driver uses `9400`. These are distinct
from the Go binaries' `9100`..`9107` on purpose: both implementations can run at
the same time on this machine.

`run` additionally passes `--exit-with-parent` to the replicas it spawns; see
§10.1. A replica started by hand as above does not get that flag and lives until
Ctrl+C.

### Tests

```bash
ctest --test-dir build --output-on-failure
```

The original fourteen CTest entries and their historical runtimes are listed
below. The repair report above records the current suites and validation:

| test | what it covers | time |
| --- | --- | --- |
| `unit` | codec round trips and bounds checking, the canonical signing encoding, the PKI, the CSV parser and the attack grammar | 0.1 s |
| `protocol` | the replica state machine driven message by message, including the four view-change rules of §5.1 one at a time | 1.8 s |
| `retry` | the four ways a request can end under the progress-aware retry rule, and what the attempt counter means across the read-only fallback (§8) | 2.1 s |
| `flush` | messages held back from one set and delivered into the next; see §9 | 1.2 s |
| `integration` | both CSV files replayed end to end in one process, plus the set-7, agreement-check and failure-handling regressions | 49 s |
| `viewchange` | set 10 run against the stall hook (§9.1.1): a slow leader must not be deposed, a view change that does fire must not cost a request, and the progress rule against a fixed budget under the same squeeze | 14 s |
| `baseline` | both CSV files on the shipped defaults, compared line for line with the report the plain two-phase protocol produced before any bonus feature existed (§15.5) | 46 s |
| `report` | the prompt's `printall` against the block `--auto` prints for the same set — byte for byte, and with a `bench` flushing the cluster in between — and the sections `--auto --summary` keeps and drops | 4.4 s |
| `checkpoint` | the whole test file at a small checkpoint period, recovery requiring five checkpoint signers, and `PrintCheckpoints` (§15.1) | 23 s |
| `fastpath` | full certificates from both ends, the safety condition, the cross-view bookkeeping, and which sets can take the fast path at all (§15.2) | 23 s |
| `tsig` | Shoup's scheme on its own: shares and their proofs, any *t* of *n* combining to the same signature, a corrupted share found and dropped (§15.3) | 1.6 s |
| `threshold` | whole sets with the scheme on, a sign attacker losing only its own share, and the certificate sizes (§15.3) | 7.1 s |
| `bench` | the SmallBank workload generator and measurement, then the benchmark end to end against seven replicas (§15.4) | 3.4 s |
| `process` | seven real replica processes over TCP, and the shutdown guarantee | 17 s |

The `process` suite **skips cleanly** (it reports a message and passes) when any
of `9400`..`9407` is already bound, because a sibling run may legitimately hold
them. The `baseline` suite additionally holds the *real seven-process
deployment* to the same baseline when `PBFT_BASELINE_BIN=1` is set; that case is
opt-in because it needs the loopback ports and doubles the suite's runtime.

The integration suite multiplies every protocol timer by the environment
variable `PBFT_TIME_SCALE` (default `1`). Raise it when the machine is loaded:

```bash
PBFT_TIME_SCALE=3 ctest --test-dir build --output-on-failure
```

All the timers move together, so the ratios in §8 — and with them the behaviour
each set exercises — are unchanged.

The Release build with `-Wall -Wextra -Wpedantic -Wshadow -Wconversion` is
warning-free in project code (the warning flags are not applied to the vendored
C, and doctest is included as a system header). ThreadSanitizer is not available
on MinGW; §2 explains what replaces it.

---

## 2. Architecture

| directory | responsibility |
| --- | --- |
| `src/common` | the binary codec and the canonical signing encoding, hashing, the event loop, the socket shim, the process shim |
| `src/msg` | every wire message plus the driver's control messages |
| `src/keys` | the simulated PKI: deterministic ed25519 key pairs, sign / verify / corrupt |
| `src/transport` | the `Transport` interface plus two implementations: `TcpTransport` (real) and `MemTransport` (in-process, used by the tests) |
| `src/node` | the replica state machine: normal case, view change, execution, Byzantine behaviours, the four print functions |
| `src/client` | the ten closed-loop clients and their timers |
| `src/testcase` | the CSV parser, including the attack grammar |
| `src/driver` | starts the cluster, flushes and configures it per set, dispatches the transactions, and renders the print functions |
| `test` | the doctest suites |
| `third_party` | vendored monocypher and doctest |

Replicas are **processes**, not threads: `pbftbank_cpp run` spawns seven
`pbftbank_cpp node` children with `CreateProcessW`, kills them when it exits or
on Ctrl+C, and never shares memory with them. Everything, including the
administrative "flush" and "print" commands, travels over TCP.

### Single-threaded state machines

Each replica and the client hub own **one event loop** (`src/common/loop.hpp`):
a mutex-protected task queue plus a timer heap, drained by a single thread that
sleeps with `wait_until(next deadline)`. Network readers, timers and the
driver's control calls only *post* into it. A handler therefore runs to
completion with exclusive access to the state it belongs to, and **no protocol
state needs a lock**. This is what replaces ThreadSanitizer, which MinGW does
not have: there is essentially no shared mutable state to race on.

Three consequences worth calling out, because they are where this port departs
from the Go structure rather than from its behaviour:

* **The timing attack is a scheduled event, not a sleeping thread.** A leader
  running the `time` attack schedules the send as a loop timer, tagged with the
  replica's own flush counter, so a delayed send left over from the previous set
  is dropped before it reaches the wire. That guard is local to the sender; what
  protects a *receiver* from every other stale message is the flush epoch inside
  the message body (§9).
* **The in-dark filter and the equivocation split live in the replica's send
  path**, per target: `send()` drops a message addressed to a node listed in
  `dark(...)`, and the equivocating leader picks the low or the high pre-prepare
  for each peer as it walks the peer list.
* **The client hub drives the whole submission plan itself.** The Go version
  blocked one goroutine per client inside `Submit`. Here the driver hands the
  hub a *segment* of rows and waits on one future; inside the loop each client
  is closed-loop, and different clients are concurrent, exactly as before.

### Transport

`Transport` is a virtual interface with one method that matters, `send(to,
envelope)`, and a sink that the owner installs to receive envelopes.

* `MemTransport` delivers into the target endpoint's sink, which posts into the
  target's loop. All seven replicas plus the hub therefore run inside one
  process in the integration tests, exercising exactly the same replica code as
  the process deployment.
* `TcpTransport` runs a listener thread, a reader thread per accepted connection
  and a writer thread per directed peer pair. Each writer owns a persistent
  connection, reconnects with a short backoff and drops the oldest queued
  message when a peer is unreachable, so the state machine is never blocked by
  the network. Frames are a `uint32` little-endian length plus a one byte frame
  tag; administrative requests share the framing with their own tag and are
  answered on the connection they arrived on.

---

## 3. Message formats and the signing scheme

### Keys — a simulated key-distribution step

Every replica and client owns an ed25519 key pair derived deterministically from
its identity:

```
seed = first 32 bytes of SHA-512("pbftbank:" + identity)     // identity is "n3", "A", ...
key  = crypto_ed25519_key_pair(seed)
```

Any process can therefore compute any other participant's public key without a
key-distribution round, which is what lets the seven replica processes and the
client process start in any order. **In a real deployment the key pairs would be
generated independently and only the public keys distributed, signed by an
authority, during system initialisation**; the derivation stands in for that
step, and nothing else in the code would change, because the protocol only ever
asks `src/keys` for "the public key of n3" and "a signature by me".

Identity membership is fixed separately from signature verification. Only
`n1` through `n7` count as replica voters, reply senders, view-change senders,
checkpoint signers or state-transfer peers. Client identities are `A` through
`J`; a valid client signature cannot count as a replica vote. Deriving a key
for another string does not add a participant to either registry.

### Canonical encoding

Signatures are computed over a hand-rolled deterministic encoding of the message
body, excluding the signature field itself (`common::SignEnc`). Every field is
length-prefixed and integers are big-endian 64 bit, so no two distinct field
sequences can produce the same bytes — `{sender:"AB", receiver:"C"}` and
`{sender:"A", receiver:"BC"}` sign differently. It is deliberately separate from
the wire codec: the wire format may change, the bytes a signature covers may
not.

Every body begins with the message name and the **flush epoch** of the test set
it belongs to (§9), so the epoch is covered by the signature and cannot be
rewritten by whoever relays the message.

| message | signed body |
| --- | --- |
| `REQUEST` | `"REQUEST"`, epoch, client, type, sender, receiver, amount, timestamp |
| `PRE-PREPARE` | `"PRE-PREPARE"`, epoch, view, seq, digest, from |
| `PREPARE` | `"PREPARE"`, epoch, view, seq, digest, from |
| `PREPARE-CERT` | `"PREPARE-CERT"`, epoch, view, seq, digest, from, number of prepares |
| `COMMIT` | `"COMMIT"`, epoch, view, seq, digest, from |
| `COMMIT-CERT` | `"COMMIT-CERT"`, epoch, view, seq, digest, from, number of commits |
| `REPLY` | `"REPLY"`, epoch, view, timestamp, client, from, result, balance, read-only flag |
| `VIEW-CHANGE` | `"VIEW-CHANGE"`, epoch, new view, min-s, checkpoint digest, from, checkpoint signer list, P entries, and the signed vote/pre-prepare bodies of each FastP entry |
| `NEW-VIEW` | `"NEW-VIEW"`, epoch, view, from, the (from, view) of every view-change in V, and the (view, seq, digest) of every pre-prepare in O |

A certificate's own signature covers only its header; the messages it carries
are verified individually, so a forged member of a certificate is caught even
though the collector signed the envelope.
Prepare and full certificates carry votes only. A recipient must already have
accepted a local pre-prepare matching the certificate's view, sequence number
and digest; a certificate cannot create or replace that proposal. Every `O`
entry must use the new view. Missing view-change evidence is rejected without
dereferencing it.

The request **digest** is the first 32 bytes of SHA-512 over the request's
signed body, rendered as hex, so it is the request's identity independent of who
relays it.

Every message is verified on receipt and dropped if it does not verify;
`PrintLog` reports the count as `invalid-signatures-dropped`, and the messages
dropped for carrying another set's epoch as `foreign-epoch-drops`.

### Wire codec

The wire type is a single `Envelope` with one `shared_ptr` per message kind and
a tag byte. Encoding is a hand-written binary codec (`common::Writer` /
`common::Reader`): fixed-width little-endian integers, length-prefixed strings
and vectors. Decoding is bounds-checked and returns `std::expected`: the reader
carries a sticky failure flag, an out-of-range read yields zero and every later
read is a no-op, and a container length prefix is validated against the bytes
actually left, so a corrupt frame can neither over-allocate nor loop. There is a
round-trip unit test for every message, including a truncation sweep that cuts
the frame at every offset.

Messages are immutable once built and are passed around as
`shared_ptr<const T>`, which lets `MemTransport` hand the very same object to
seven replica loops without copying and without a data race.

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
   senders, all matching `(v, n, d)`, **all signatures checked individually**),
   requires a matching locally accepted pre-prepare, becomes **prepared** (`P`)
   and sends a signed `COMMIT(v, n, d, i)` to the leader. Without that local
   pre-prepare it rejects the certificate; it does not obtain the request from
   the certificate. Existing request retry and view-change recovery remain
   responsible for progress after missing or reordered messages.
6. **leader → all**: with `2f+1` matching commits it multicasts a
   `COMMIT-CERTIFICATE`.
7. **replica**: verifies it and requires its own matching prepare proof from
   the current view, becomes **committed** (`C`), executes the request
   once every lower sequence number has executed (`E`), and sends a signed
   `REPLY` to the client.
8. **client**: waits for `f+1 = 3` matching replies from distinct replicas.

Message complexity per instance is linear: `O(n)` in each of the four hops.

### Read-only requests

A balance request is multicast by the client to all seven replicas. Each replica
verifies the signature, reads its state immediately, and replies. The client
waits for `2f+1 = 5` **matching** replies. If its timer expires first — because
concurrent writes made the replicas disagree, or because too few replicas
answered — it retransmits the same request to the leader as an ordinary
read-write request that goes through consensus and then waits for `f+1`. The
reply carries a `read-only` flag so a client never mixes replies from the two
paths. The per-transaction summary shows which path was used (`read-only`, or
`read-only -> consensus`).

### Exactly-once execution

Each replica keeps `applied[digest] -> {result, balance}` for every request it
has executed and `lastTS[client]`, the highest timestamp it has executed for
that client. On execution, a digest already in `applied` is **not** re-executed:
the stored reply is re-sent and the instance still reaches `E`. This is what
makes the equivocation attack harmless — the same request assigned two sequence
numbers moves money once. A request whose timestamp is below `lastTS` is
likewise not re-executed, and a retransmitted request that has already been
executed is answered from the stored reply without touching the log.

---

## 5. View change

The ordinary path uses PBFT view change. With checkpointing disabled, `min-s`
is 0 and the P set is never truncated; §15.1 describes the checkpoint extension.
Optimistic mode also carries the separate `FastP` evidence described in §15.2.

* Every replica keeps a set of **pending** requests: requests it has seen (from
  a client, from a relay, or inside a pre-prepare) that it has not executed. A
  normal-view timer runs while that set is non-empty.
* **An ordinary request timer runs on backups**, for the earliest request still waiting to
  execute, which is PBFT's rule and matters more than it looks; §5.1 says why.
  It is started when the pending set becomes non-empty, stopped when the set
  empties, and **restarted whenever a pending request is executed and others
  remain**. So the timer measures how long the leader has gone without executing
  anything, not how long the replica has had work outstanding.
  A stable primary does not initiate a view change merely because its own
  pending request waited too long; it still joins after the `f+1` remote
  view-change messages described below.
* When the timer expires the replica stops accepting messages of view `v`
  (except view-change and new-view), and multicasts a signed
  `VIEW-CHANGE(v+1, 0, P, i)`, where `P` holds, for every sequence number it
  prepared, the pre-prepare and the `2f+1` prepares that prove it.
* **PBFT liveness rule**: a replica that sees valid view-change messages from
  `f+1 = 3` distinct other replicas for views above its own joins the smallest
  target. Those senders may name different higher views; its own timer need not
  have fired.
* A target round's timer starts only after the replica has **five valid
  view-change messages for that target**. Sending its own message is not enough.
  If that round times out without progress, the replica moves to the next target
  and **doubles** the timeout (`1.2 s, 2.4 s, 4.8 s, 9.6 s, ...`), with no
  eight-second cap. Each target must meet the same five-message threshold.
  It goes back to `1.2 s` when the replica **has caught up** — when its pending
  set empties — and not merely when a new view is installed; §5.1 says why.
* The P set a replica puts in its view-change message is built from **what it
  prepared**, in the highest view in which it prepared it, and not from the
  current status of the log entry. A new view that re-proposes a slot resets that
  entry to `PP`, but the certificate from the earlier view keeps travelling in
  every later `VIEW-CHANGE` until a stable checkpoint covers the slot. This is
  what makes PBFT's intersection argument hold across *consecutive* view changes.
* The leader of `v+1`, once it holds `2f+1` valid view-change messages
  (including its own), computes `max-s`, the highest prepared sequence number in
  any of them, and builds `O`: for every `n` in `1..max-s` a
  `PRE-PREPARE(v+1, n, d)` taking the request from the P-set entry with the
  **highest view** for that `n`, and a **no-op** request where no entry exists.
  With fast mode enabled it also considers `FastP` using the selection rule in
  §15.2. It multicasts `NEW-VIEW(v+1, V, O)`.
* A backup verifies the new leader's signature, that `V` holds `2f+1` valid
  distinct view-change messages for `v+1`, and then **recomputes `O` from `V`**
  and compares it entry by entry with the one it was sent. It then enters `v+1`
  and processes every pre-prepare in `O` normally, sending its prepares to the
  new leader.
* After the new-view, the new leader also pre-prepares (with fresh sequence
  numbers above `max-s`) any pending request it knows about that `O` did not
  cover; the other replicas forward their own pending requests to it. Duplicates
  are filtered by digest, and the exactly-once rule catches whatever slips
  through.
* **Installing NEW-VIEW starts a progress watchdog on every replica, including
  the new primary**, even if `O` and the pending set are empty. It ends only
  after a fresh ordered client request executes. A no-op, duplicate, or stale
  entry does not satisfy it; removing such a request preserves its deadline
  and back-off. Entering the next view-change round clears the watchdog and
  returns to that round's five-message timer rule. A flush clears both modes.

A sequence number already executed keeps status `E` when a new view re-proposes
it; the replica still votes so the new leader can make progress, and execution
is idempotent.

### 5.1 Why the timer and the back-off are worded that way

The timer rules above work together to keep a
*spurious* view change — one called against a leader that is alive, honest and
working, because the machine took it off the CPU — from costing a request.
`test/test_node.cpp` pins them one at a time and `test/test_viewchange.cpp` is
the end-to-end regression; §14.1 has the measurements.

**The timer is restarted by execution, not by arrival.** An earlier version
armed the timer once, when the pending set became non-empty, and let it run to
expiry however much progress the leader made in the meantime. Set 10 submits
fifty transfers over half a second and the pending set is never empty while the
burst is in flight, so that timer measured "time since the first request of the
burst" and fired 1.2 s in — while the leader was executing steadily. On a loaded
machine the burst takes longer than 1.2 s and a healthy leader was deposed every
time.
This ordinary request rule applies to backups. The post-NEW-VIEW watchdog also
covers the new primary, but once a fresh client request executes the primary
has no ordinary request timer, even when other requests remain pending.
`test/test_protocol_validation.cpp` checks both roles, an empty NEW-VIEW,
no-op/duplicate/stale execution, and the unchanged quorum-paced round timer.

**The timer is *not* restarted by a pre-prepare or a certificate**, tempting as
that is. A leader that keeps producing pre-prepares is not necessarily making
progress: the equivocating leader of sets 5 and 8 produces them forever and
nothing ever executes, and those sets depend on the view change firing. Execution
is the only evidence that cannot be faked by a leader that is ordering but not
delivering.

**The P set is built from what was prepared, not from the current status.** This
is the rule that actually loses requests when it is wrong, and it is only visible
once there are *two* view changes. A slot prepared in view 1 and re-proposed by
view 2 has its log entry reset to `PP`; if the P set is read off that entry's
status, the view-1 certificate has disappeared by the time the replica sends its
view-change for view 3. It then reports nothing prepared, the new leader's `O`
set comes back empty, `max-s` collapses to 0, and everything the first round had
agreed on is thrown away and re-ordered from scratch. Beyond the liveness cost
this breaks PBFT's intersection argument, which assumes a correct replica that
prepared something keeps saying so until a checkpoint retires it. The certificate
is therefore snapshotted on the log entry when it is formed
(`Instance::prepared_view` and friends) and survives re-proposal.

**The back-off is cleared by catching up, not by installing a view.** Every round
of the storm in §14.1 *did* install its new view, so clearing the back-off there
put the timeout straight back to 1.2 s, the next round fired 1.2 s later, and the
rounds fed themselves. Clearing it on the first execution in the new view is not
enough either: the timeout drops back to its shortest value while the backlog is
still there and the cluster oscillates between working and deposing. An empty
pending set is the evidence that the current timeout is long enough for this
cluster.

**A request that will never execute still has to leave the pending set.** An
instance whose request is refused at execution time for carrying a stale
timestamp — the client has already moved on — used to stay pending, which kept
the timer running for a request that could never complete: an endless supply of
view changes.

**What happens after a spurious view change.** The new leader replays `O`, then
pre-prepares, at fresh sequence numbers above `max-s`, every pending request it
knows about that `O` did not cover; every other replica forwards its own pending
requests to the new leader as it installs the view; and the clients broadcast to
all seven replicas on every retransmission, so a request that reached only the
deposed leader is re-injected anyway. Duplicates are filtered by digest and by
the exactly-once table. The result is that a view change costs latency and
re-ordering, and cannot cost a request.

Client completion is not a barrier requiring all seven replicas to catch up.
After the others finish, a lagging backup can enter a later view change alone;
one `VIEW-CHANGE` cannot make the stable primary join it. The injected-stall
regression therefore requires all 50 successful client outcomes, at least
`f+1` replicas that executed all 50 requests, and matching executed prefixes at
every replica. It replays each prefix to check that replica's balances and
execution count. The separate slow-primary test still requires all seven final
datastores to match.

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
| `time` | while the node is the leader of the current view, every outgoing message is delayed by `ta` (default 150 ms) before it hits the wire, as a scheduled event in the node's own loop. |
| `equivocation(ni, ...)` | while the node is leader it signs the same request at `n` and `n+1`, sends `n` to the listed replicas and `n+1` to the other backups, then advances the attack's base by **one**. Four requests produce `(1,2), (2,3), (3,4), (4,5)`. The primary keeps and votes for the higher branch in its local log; the lower branch is an outgoing conflicting proposal only. The normal sequence counter remains the highest issued slot. |

The overlapping attack cursor resets on a flush or an installed new view and
initializes above the recovered highest slot. Retransmitting the same pending
request does not allocate another pair. Both slots must fit the admission
window. Honest replicas still reject a different digest for the same view and
slot. Prepare certificates contain no pre-prepare or client request. A
higher-branch certificate arriving before the next lower proposal cannot
create a slot or prevent that lower proposal from being accepted. Before
NEW-VIEW, n6 and n7 therefore retain the four low proposals at status `PP`
and carry no prepared certificates for these requests in their VIEW-CHANGE.
An installed NEW-VIEW can subsequently replay the safe higher-branch values
with their new-view proposals and prepare them normally.
`test/test_node.cpp` covers both delivery orders, all four pairs, duplicate
requests, primary votes, reset/recovery and the window boundary.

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
change — confirmed by set 4 and demo set 2, which finish in view 1 (measured
average latency 436 ms and 499 ms, exactly the expected `3 × ta` plus
processing).

---

## 7. The print functions

All four are driver commands that fetch structured data from the replicas over
the control channel and render it; nothing is scraped from replica stdout.

* **`PrintDB`** — one row per replica: its current view, the balance of each of
  the ten clients, and the total (which must stay at 100).
* **`PrintStatus(seq)`** — the status of that sequence number at each of the
  seven replicas, with the required labels `PP` / `P` / `C` / `E` / `X`. In
  `--auto` mode the driver prints one line per sequence number that any replica
  has a log entry for.
* **`PrintLog(node)`** — the replica's header (identity, liveness, view, current
  leader, Byzantine configuration), its counters (executed, pre-prepares sent,
  view-changes sent, new-views sent, invalid signatures dropped, in-dark drops,
  other rejects), one line per sequence number with the request metadata
  (`seq`, `view`, `status`, digest, the request, client, timestamp, votes
  collected, size of the prepare certificate it holds), the requests still
  pending, and the ordered event trace (pre-prepares, rejections,
  attacks applied, timer expiries, view changes, executions).

  `alive=` is the liveness the **flush installed for this set**, not the flag
  that gates progress: the driver quiesces every replica before it collects the
  logs, so the second one is false for all seven by then and said nothing about
  the set that had just run.

  Three of the lines and one of the columns appear only when the feature they
  belong to was switched on: the `path=` column of a per-sequence row and the
  `fast-path-wait=` counter line (`--fast-path`), the
  `certificates-issued=… authentication=…` line (`--threshold-signatures`), and
  the `checkpoint-period=…` line (`--checkpoint-period`). A plain run prints the
  rows the two-phase protocol always printed.
* **`PrintView`** — every `NEW-VIEW` message exchanged during the current set,
  deduplicated across replicas, with **all** of its parameters: the view, the
  new leader, which replicas accepted it, the full `V` set (each `VIEW-CHANGE`
  with its sender, target view, `min-s`, every prepared certificate and each
  `fast-vote` entry from `FastP` (sequence, vote view, digest and request) it
  carries) and the full `O` set (every pre-prepare, no-ops included). It then
  lists the view-change **rounds** that were observed, including rounds that
  produced no new-view because the designated leader was faulty — that is the
  only place the failed round of set 9 (view 2, led by the crashed `n2`) is
  visible. The `checkpoint-certificate=` column of a `VIEW-CHANGE` appears only
  with `--checkpoint-period`, for the same reason as the `PrintLog` columns
  above.
* **`PrintCheckpoints`** — a fifth print function, added with checkpointing
  (§15.1): each replica's period, how far it has executed, its latest stable
  checkpoint, every sequence number it holds `CHECKPOINT` messages for with how
  many of them matched and who signed them, and any state it fetched from a
  peer. It is a prompt command at all times and part of `--auto` only when
  checkpointing is on; with it off the command says so rather than printing an
  empty report.

`printall` is not a sixth print function, and it does not call the five above.
When a set completes, `Driver::render` runs all of them once, into a buffer of
(section, text) pairs — the summary, `PrintDB`, `PrintStatus`, `PrintView`,
`PrintCheckpoints` when checkpointing is on, and `PrintLog` for all seven
replicas, in the `--auto` order. That is where every one of those sections is
measured, in every mode, and everything printed for the set afterwards is a
selection out of that buffer:

| what prints | which sections |
| --- | --- |
| `--auto` | all of them |
| `--auto --summary` | the summary and `PrintDB` |
| the prompt, when a set finishes | the summary |
| `printall` | all of them, again |

So `printall` is the `--auto` block for that set byte for byte, and the rule
about `PrintCheckpoints` applies to it because the section is only rendered into
the buffer when `--checkpoint-period` switched checkpointing on. The five print
functions remain prompt commands in their own right, and those *do* ask the
replicas when they are typed; §1 has what that means after a `bench`.

---

## 8. Timers and other tunables

| quantity | value | why |
| --- | --- | --- |
| replica view-change timer | 1200 ms base; ordinary pending-request timer on backups; all replicas have a post-NEW-VIEW watchdog until fresh execution; a target round needs five valid VCs before its timer starts; failed rounds double without an eight-second cap | measures lack of progress, and gives a quorum-supported target time to install a new view — see §5.1 |
| client timer | 3000 ms | gives ordinary recovery time before the next request retransmission; client abandonment separately uses the rule below |
| `ta` (timing attack) | 150 ms | one eighth of the replica timer |
| client retry rule | floor of 4 transmissions, a stall window of 4 client timers (12 s), a cap of 20 transmissions | bounds sets that can never reach a quorum (set 7) so the run terminates, without abandoning a request merely because *this* request is slow — see below |
| submission stagger | 10 ms | see below |
| single-set deadline | 90 s across all read/write segments | cancels active requests and delayed starts, drains the segment, and marks later unissued rows `SKIPPED` |

All of these are flags on `pbftbank_cpp run`.

### The client retry rule

A client uses hub-wide reply progress and an attempt cap to decide whether a
timer expiry retransmits or abandons its request:

* **the floor** — a request is never abandoned before it has been transmitted
  four times (`--max-retries`);
* **the evidence** — and not until the hub has gone a whole stall window without
  accepting a valid reply *for any client, from a registered replica* (`--stall-window`,
  four client timers by default). The hub hosts all ten clients, so a reply for
  somebody else is evidence that the replicas are executing and signing, and a
  request queued behind that work has not failed, it is waiting. The heartbeat
  is recorded before the reply is matched against anything, so a reply for
  another client and a late reply for an already-abandoned request both count;
* **the backstop** — a cap of twenty transmissions (`--max-attempts`), because a
  cluster could answer nine clients forever and never the tenth.

The attempt counter counts transmissions rather than expiries, and a read-only
request that falls back to consensus keeps the attempts it has already made
instead of starting a second budget.

`NO REPLY` is a local abandonment, not a replica response. That client stays
halted until the next reset: its queued rows and rows in later segments are
`SKIPPED`, with zero attempts and an unsigned descriptive request. Other clients
can continue. A replica response such as `FAILED (insufficient funds)` completes
the request and allows that client's next row. The set deadline can end waiting
before the retry floor is reached; it covers the entire set, not each segment
separately.

The rule replaced a fixed budget of four expiries, which is a statement about
one request's latency: under load the replicas were still executing the backlog
when the budget ran out and the report claimed lost requests where there was
only slowness. The `viewchange` suite runs one stall-hook squeeze under both
rules. In the historical comparison, the fixed budget answered 24 of set 10's
50 transfers over three view-change rounds in 5.6 s, the progress rule 50 of 50 over one round in
1.4 s. It is *faster*, because an abandoned request stays in the replicas'
pending sets and keeps their view-change timers running for work nobody is
waiting for.

Set 7 still terminates through the retry rule even though it cannot reach a
quorum. Its four valid view-change senders cannot start the round timer for
target view 2, so the honest replicas wait there instead of repeatedly rotating.
No new view is installed. The historical 24.2-second run predates this repair;
it is not a current timing expectation.

### How transactions are submitted

Clients are closed-loop: a client issues its next request only after the
previous one receives a matching reply quorum. Local `NO REPLY` halts that client
until reset. Different clients run in parallel, as the spec asks.
To make the leader's arrival order match the order written in the test file —
which matters for set 2, where `(H, I, 11)` only succeeds if `(G, H, 1)` ran
first — a client's **first** request in a segment is delayed by
`row index × 10 ms`. Its later requests follow its previous reply immediately,
so the stagger does not distort the 50-transaction throughput test.

**Deviation worth flagging:** a read-only row is issued only after every
transfer listed above it in the same set has completed. Nothing in the spec
requires this, but with fully concurrent submission the value a trailing `(E)`
returns would be a race, and the test files clearly intend the trailing read to
observe the finished state (set 1's `(E)` is meant to return 14). Transfers
among themselves are still fully concurrent.

---

## 9. Flushing between sets

Before each set the driver sends `flush` to all seven replicas and resets the
client hub. A flush clears the log, the datastore (back to 10 units each), the
executed/timestamp tables, the pending set, all view-change state, the
statistics and the event trace; it sets the view back to 1 and the sequence
counter back to 0; and it installs the set's liveness and Byzantine
configuration. The clients' timestamp counters, view estimates and halted state
are reset too. A submission is pinned to its reset generation; delayed starts
also carry a segment identity, so an expired segment cannot start a later one.
Every set is therefore completely independent.

### 9.1 The flush epoch

A flush cannot reach into the network. When it happens, a message of the set
that is ending may still be sitting in a TCP writer queue, waiting on a
delayed-send timer inside the timing attack, halfway through a reader thread, or
about to be retransmitted by a timer that fires a moment later. Delivered after
the flush, such a message would be indistinguishable from part of the new set —
and it would be acted on: a `VIEW-CHANGE` for view 2 would push the replicas out
of view 1, a `PRE-PREPARE` would occupy a sequence number, and a `REPLY` would
answer a client's new request, because the clients' timestamps restart at the
flush and the old and the new request therefore carry the same timestamp value.

So the flush assigns an **epoch**, and the epoch is checked on the receiving
side. Precisely:

* The driver draws a fresh, strictly increasing epoch for each set and hands it
  to all seven replicas, in the `flush` control message, and to the client hub.
* Every replica and every client stamps that epoch into **every message body it
  signs** — requests, pre-prepares, prepares, commits, both certificates,
  view-changes, new-views and replies — so it is covered by the signature and by
  the request digest (§3), and cannot be altered in transit.
* Every replica checks the epoch of every message it receives, before anything
  else, and again on each message nested inside a certificate, a view-change or
  a new-view. The client hub checks the epoch of every reply. A message from
  another set is dropped and counted; `PrintLog` shows the total as
  `foreign-epoch-drops`.
* Separately from that, each replica and the hub keep a local flush counter that
  makes their own loop timers and delayed sends no-ops once the set they were
  armed in has ended. The epoch covers what arrives; the counter covers what was
  scheduled.

What the epoch does **not** cover: the no-op request a new leader fills a gap
with, which is not signed by any client and travels only inside a pre-prepare
that does carry the epoch; and the driver's own control messages, which are
answered synchronously on the connection they arrived on and are not part of the
protocol. Nothing else in the design depends on the network being quiet at the
moment of a flush.

`test/test_flush.cpp` holds a message back from one set and delivers it into the
next: a quorum of `VIEW-CHANGE` messages for view 2, a `PRE-PREPARE` for
sequence 1, and the three `REPLY` messages that would answer a client's request
with the timestamp the client is about to reuse. Each is dropped and counted,
and the set that is starting finishes exactly as documented.

### 9.1.1 The stall hook

`SetConfig` carries one fault injector that is not a Byzantine behaviour and that
no test file can ask for: the **stall hook**. A replica configured with it stops
sending for `stall_ms`, queueing everything it would have sent, releases the
queue in order, sends freely for `stall_run_ms`, and stalls again, up to
`stall_cycles` times. `stall_after_sends` says how many messages it may send
before the first stall.

It exists because the failure in §14.1 is a scheduling failure, and the way to
study a scheduling failure is to schedule it. A stalled replica is not crashed
and not uniformly slow: it is absent for a while and then catches up, and — this
is the part that matters — **its timers keep running while it is absent**,
because a timer callback is a wakeup rather than work. That asymmetry is exactly
what an oversubscribed machine does to a replica, and it is what the `time`
attack cannot express. `test/test_viewchange.cpp` uses it to reproduce the storm
on demand, and `test/test_threshold.cpp` uses it the other way round — to fix
which replicas the leader can hear from, and so turn a race into a certainty
(§15.3). Nothing on the command line turns it on.

### 9.2 A replica that is not in the set

A replica that is not in the set's `Live` list drops every protocol message,
sends nothing, and runs no timers — it simply does not participate. The
integration tests assert that such a replica's datastore is untouched at the end
of every set.

---

## 10. When something goes wrong

The seven replicas are separate processes, so the run has to survive one of them
going away, and it must never stop without saying why.

### 10.1 Replicas leave with their driver

Two independent mechanisms, because a stale cluster holding `9401`..`9407` makes
**every later run** fail at start-up with a bind error that looks nothing like
the original crash:

* **A job object.** Every child is created suspended, assigned to a job object
  with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, and then resumed. When the driver
  goes away for any reason its handles close, the job closes, and Windows kills
  the group. This is the primary mechanism and it needs no cooperation from the
  child.
* **A pipe on standard input.** The driver holds the write end;
  `pbftbank_cpp node --exit-with-parent` shuts down as soon as that pipe reports
  end of file. This is what the `replicas leave with their driver` test drives,
  because it can be triggered without killing anything.

Children are only ever killed by handle or PID, never by image name: sibling
projects build and run on this machine at the same time.

### 10.2 The rest

* **A replica that stops answering is a result, not a fatal error.** If a replica
  does not answer the inspection calls at the end of a set, the driver prints
  `! replica did not answer the inspection calls: nX: ...` in that set's report,
  leaves it out of the consistency and conservation checks, and finishes the set.
* **A set that cannot even be set up does not abort the run.** If the flush at
  the start of a set fails, the driver prints `!! set N could not be run: ...`
  where the report would have been, runs the remaining sets, and only then exits
  non-zero naming the sets it skipped.
* **No silent exit.** Every path out of `pbftbank_cpp run` prints why first, and
  every one of them stops the replicas on the way out; the Ctrl+C handler closes
  the cluster before leaving with status 130.

---

## 11. Third-party code

All three are vendored in `third_party/` with their licence files, as the course
policy on citing libraries requires. Nothing else is used: no Boost, no gRPC, no
protobuf. Networking, serialization, threading and process control are written
by hand on the standard library and the OS API.

| library | version | licence | used for |
| --- | --- | --- | --- |
| [Monocypher](https://monocypher.org/) | 4.0.2 | CC0 1.0 / BSD-2-Clause (`third_party/monocypher/LICENCE.md`) | ed25519 signatures (`crypto_ed25519_key_pair`, `crypto_ed25519_sign`, `crypto_ed25519_check`) and SHA-512 (`crypto_sha512`) |
| [libtommath](https://github.com/libtom/libtommath) | 1.3.0 | Unlicense / public domain (`third_party/libtommath/LICENSE`) | the multi-precision arithmetic behind Shoup's threshold RSA signatures (§15.3). Cut down from the release's 154 sources to the 104 the link actually pulls, plus the five headers; built as its own static library with warnings off and included as a system header |
| [doctest](https://github.com/doctest/doctest) | 2.4.12 | MIT (`third_party/doctest/LICENSE.txt`) | every test suite |

---

## 12. Where this port deliberately differs from the Go version

Behaviour is identical on every test set; these are implementation choices the
port had to make.

1. **SHA-512 truncated to 32 bytes instead of SHA-256**, both for the request
   digest and for the key-derivation seed. Monocypher does not ship SHA-256 and
   the project may not add another dependency. Nothing in the protocol depends on
   which hash it is: both sides of every digest comparison are this code, and the
   seed only has to be a deterministic 32-byte function of the identity. The C++
   and Go binaries consequently have different keys and different digests and
   cannot interoperate — they were never meant to.
2. **A hand-written binary codec instead of `net/rpc` + gob.** Same framing
   discipline, bounds-checked decoding through `std::expected`, and the same
   `Envelope` shape. The administrative channel is a request/response frame on
   the same connection rather than an RPC method.
3. **One event loop per replica instead of one mutex per replica.** Same
   serialisation guarantee — a message is processed atomically — reached by
   construction rather than by locking. The consequences are described in §2.
4. **The client hub owns the submission plan** rather than blocking a goroutine
   per client inside `Submit`; the closed-loop rule, the stagger and the
   read-only segmentation are unchanged (§2, §8).
5. **A job object rather than only a stdin pipe** for reaping the replica
   processes. The pipe is kept as well, and `--exit-with-parent` still exists and
   still works (§10.1).
6. **The driver writes through a sink callback** rather than an `io.Writer`, so
   the tests can capture the report into a string without a file.
7. **No race detector run.** Go's `-race` has no MinGW equivalent; the
   single-threaded design in §2 and the `_GLIBCXX_ASSERTIONS` Debug build are
   what stand in for it. The integration suite's `PBFT_TIME_SCALE` plays the role
   the Go suite's race-build time scaling played.
8. **The n-of-n threshold key signs a different statement from the 2f+1 key**
   (§15.3). Both keys are dealt over the same modulus, and an RSA signature is
   the unique *e*'th root of the message in Q_N, so a genuine 2f+1 signature
   over the prepare statement *is* the n-of-n signature over that same
   statement: a faulty collector holding a plain quorum of shares could present
   its combined signature as a full certificate, and every replica would skip
   the commit phase on the strength of five votes. The full key here signs an
   `ALL-PREPARED` statement instead of `PREPARED`, which costs nothing — the two
   keys never have to agree on anything — and makes the claim the fast path
   rests on actually true. The consequence is that `valid_prepare_proof` has to
   accept *either* statement's signature for certificate evidence, because a
   fast-path recipient may hold only the full certificate for that slot. Every
   voter also retains its own separate `FastP` evidence (§15.2–§15.3).
   `test/test_threshold.cpp` and `test/test_fastpath.cpp` check both halves.
   This started as a departure from the Go version, which signed the same
   statement under both keys; the Go original has since taken the same fix
   (`bc30291`), so the two now agree and this entry records the reasoning rather
   than a live difference.
9. **`Driver::Config::first_epoch`.** The flush epoch is inside every signed
   body and therefore inside every request digest, so a report only reproduces a
   standalone run's digests if its sets are numbered the way a standalone run
   numbers them. The baseline test (§15.5) is the only caller; everything else
   draws from a process-wide counter, which keeps epochs unique across the
   several drivers a test may build over one cluster.
10. **Every signed message body carries the set's flush epoch** (§9). Both ports
   now use this guard: recipients recognise and drop messages from earlier sets.
   It protects against the C++ port's queued TCP writers and scheduled delayed
   sends, while reset generations separately protect local submission work.

---

## 13. Known limitations

* **The bonus features are off by default**. In the ordinary protocol, a replica
  that a Byzantine leader keeps in the
  dark (set 4, `n6`) never catches up and shows `X` and a stale datastore, and
  certificates carry `2f+1` individual signatures. Checkpoint recovery requires
  five matching checkpoint signers, which set 4 does not expose to `n6`.
  `--threshold-signatures` replaces the individual signature list; see §15.
* **Nothing is garbage-collected, even with checkpointing on.** The
  specification requires the data of completed instances to be kept, so
  `PrintLog` and `PrintStatus` still answer below a checkpoint and every
  snapshot is retained. Stale pre-prepares from an abandoned view are kept for
  the same reason, which is why set 8 still shows `PP` entries at sequence
  numbers 5–8 after the view change re-ordered the same requests at 1–4.
* **The threshold-signature dealer is trusted and its safe primes are compiled
  in**, so the private exponent is public and the scheme as deployed here keeps
  no secrets at all. It is a simulation of a trusted dealer, not a deployment of
  one; §15.3 and `src/tsig/primes.hpp` say so in those words.
* **Client faults are not modelled.** The spec only asks for faulty replicas, and
  says explicitly that no access control is needed. Replicas do verify every
  client signature and reject bad ones.
* **A `sign`-attacking replica's messages do not count toward a quorum.** This
  includes its locally recorded view-change message. Set 7 has only four valid
  senders, so its honest replicas wait for target view 2; the former n3 view-3
  leadership and repeated rotations were consequences of the repaired timer and
  validation bugs. No new view is installed in the corrected case.
* Monocypher's ed25519 is portable C with no assembly, so verification is
  several times slower than Go's optimised implementation in the historical
  set-10 measurements: 143 ms here against 108 ms in Go. The other supplied sets
  were dominated by timers in those measurements.

---

## 14. Historical results on the supplied test files

`pbftbank_cpp run --tests tests/testcases.csv --auto`, seven real processes over
TCP, measured on this machine before the 2026-09-10 repair. Timings below are
historical; the set-7 row and explanation now describe the corrected behavior
without asserting a new runtime. The repair report records current validation.
The equivocation rows also predate the overlapping-pair change: in those
historical captures, four requests occupied eight slots. Current attack routing
uses five slots as described in section 6; the old timings and odd-slot no-op
pattern below are retained only as historical measurements.

| set | attack | outcome | view changes | final balances (A..J) | elapsed |
| --- | --- | --- | --- | --- | --- |
| 1 | none, 7 live | all 5 replied; every replica `E`; read `(E)` = 14 with 5 replies | 0 | `9 9 9 9 14 10 10 10 10 10` on all 7 | 100 ms |
| 2 | none, 5 live (exact quorum) | `(F,G,12)` correctly fails; other 4 succeed; read `(J)` = 21 with 5 replies | 0 | `10 10 10 10 10 10 9 0 10 21` on n1–n5 | 112 ms |
| 3 | `n2` crash | all 4 transfers execute; `n2` stays `PP` and keeps 10 each; read `(H)` = 14 with exactly 5 replies | 0 | `9 11 8 12 7 13 6 14 10 10` on n1, n3–n6 | 99 ms |
| 4 | `n1` time + dark(n6) | no view change; n1–n5 execute; `n6` stays `X` and stale (only four checkpoint signers are visible to it, §15.1) | 0 | `9 10 10 10 11 10 10 10 10 10` on n1–n5 | 713 ms |
| 5 | `n1` equivocation(n6,n7) | gaps at the odd sequence numbers stall execution, timers fire, `n2` takes over and fills 1,3,5,7 with no-ops; all execute | 1 (view 2) | `9 9 9 9 10 10 11 11 11 11` on all 7 | 1.34 s |
| 6 | `n1` time + dark(n6) + equivocation(n7) | same as set 5; `n6` also catches up under the honest new leader | 1 (view 2) | `9 9 9 9 14 10 10 10 10 10` on all 7 | 1.50 s |
| 7 | `n3` sign, 5 live | only 4 valid replicas — **no agreement**; replied 0, no reply 5; honest replicas wait for five valid VCs for target view 2 | 0 completed; target 2 waits for a quorum | `10` everywhere | — |
| 8 | `n1` equivocation(n5,n6), 6 live | neither subset reaches a quorum, everything stalls at `PP`, `n2` takes over with an **empty `O`** and re-orders the four requests at 1–4 | 1 (view 2) | `9 11 8 12 7 13 6 14 10 10` on n1–n6 | 1.29 s |
| 9 | `n1`,`n2` crash | two consecutive view-change rounds (view 2 dies with the crashed `n2`), `n3` leads view 3 and everything executes; `n1`,`n2` stay `PP` | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 10 10` on n3–n7 | 3.70 s |
| 10 | `n7` dark(n1,n2), 50 transfers | all 50 execute on all 7 replicas | 0 | `10` everywhere (the workload is a closed ring) | 164 ms |

Set 7's four honest live replicas cannot collect five valid view-change
messages. The target-2 round timer therefore never starts, and the honest
replicas do not advance to further targets. No new view is installed; no
transaction reaches agreement and the balances remain unchanged. The old
five-round run is not the corrected behavior.

Money is conserved (100 units) on every live replica in every set, and every
honest live replica that was not kept in the dark ends each set with an identical
datastore. The `honest live replicas agree` line of each set's report is that
second claim: the driver picks a **reference replica that is live, honest and not
a target a Byzantine replica kept in the dark**, and compares every other replica
of that same description against it. Picking the reference any other way makes
the check quietly vacuous — taking the first live replica made it so in set 10,
where the first live replica `n1` is one of the two that `n7` keeps in the dark,
so every comparison was skipped as a legitimate difference and the line said
`true` whatever the replicas held. `test/test_integration.cpp` corrupts one
replica's reported balances (moving a unit, so the conservation check is not the
one that fires) and asserts the line says `false`, and that doing the same to a
replica in the dark still says `true`.

Historically, set 10 ran 50 transfers in 164 ms — **around 200–350 replies/s at 10–30 ms
average latency**. Under the timing attack (set 4) the average latency is about
440 ms, the expected `3 × ta` plus processing. The whole `testcases.csv` run
took **38.7 s**, including the old 24.2-second set-7 run. `demo.csv` took
**8.9 s**. These are retained measurements, not timings of the repaired build.

`demo.csv`:

| set | outcome | view changes | final balances (A..J) | elapsed |
| --- | --- | --- | --- | --- |
| 1 | 5 transfers and 5 reads, 5 live | 0 | `9 11 9 11 9 11 9 11 9 11` on n1–n5 | 190 ms |
| 2 | `n1` time + dark(n6) | 0 | `9 11 9 11 9 11 9 11 9 11` on n1–n5 | 526 ms |
| 3 | `n1` equivocation(n6,n7) | 1 (view 2) | `9 11 9 11 9 11 9 11 9 11` on all 7 | 1.40 s |
| 4 | `n1`,`n2` crash | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 9 11` on n3–n7 | 3.65 s |
| 5 | `n7` dark(n1,n2), 20 transfers | 0 | `10` everywhere | 103 ms |

### 14.1 Historical set-10 load experiments

The experiments and before/after comparisons in this subsection predate the
2026-09-10 repairs. Current timeout and abandonment behavior is specified in
§5 and §8; the numbers here have not been remeasured.

Set 10 is the set that notices how busy the machine is, and it used to notice
badly. Fifty transfers are in flight at once, so a replica's pending set stays
non-empty for the whole burst; on a machine with nothing else to do the burst
takes about a fifth of a second, and on a heavily loaded one it takes seconds.

**What went wrong.** With the timer armed once and never restarted (§5.1), a
loaded run deposed the leader 1.2 s into a burst it was working through perfectly
well. That first view change was spurious but survivable. What followed was not:
the new view was installed, its leader was equally starved, the back-off had been
cleared by the installation, so 1.2 s later the next round started, and so on.
Each round also *forgot* what the round before it had prepared, because a slot
re-proposed by a new view lost its prepared status and so vanished from the P set
of the next view-change — so the `O` sets came back empty and the sequence-number
space grew without anything ever executing.

**Measurements.** `--sets 10` against the seven-process deployment, with N
busy-loop processes of twelve threads each competing for twelve cores, six runs
per row, the two binaries alternating inside one load window so both see the same
machine.

The unloaded case is the set-10 row of the table above: 50/50 with no view
change, before and after alike.

| load | before | after |
| --- | --- | --- |
| 4 × 12 threads | 50/50, 0 rounds in 6 of 6, bursts 0.34–1.6 s | 50/50, 0 rounds in 6 of 6, bursts 0.38–1.9 s |
| 8 × 12 threads | 50/50, 0 rounds in 6 of 6, bursts 0.37–0.71 s | 50/50, 0 rounds in 6 of 6, bursts 0.61–0.78 s |
| 16 × 12 threads | 50/50, 0 rounds in 6 of 6, bursts 1.0–1.5 s | 50/50, 0 rounds in 6 of 6, bursts 1.3–1.6 s |
| 32 × 12 threads | **0–7 of 50**, 9–18 rounds, views 2–14, every run running out the clients' budget at ~63 s | 19–50 of 50, 0–5 rounds, views 1–5; **50/50 in view 1** in 2 of 6, 9.5–55.6 s |

This port is several times faster than the race-instrumented Go binary the same
experiment was run against, so it takes about four times the load to reach the
same place: at four, eight and sixteen busy-loop processes both binaries finish
in view 1, and the interesting row is the last one. There the storm is
unmistakable — the old binary answered nothing in a minute across up to eighteen
rounds and reached view 14 — and it is gone: the rounds no longer feed
themselves, so the worst observed outcome went from "3 of 50 across ten rounds"
to "the cluster keeps executing, more slowly, across a handful".

What is left in the partial runs after the fix is not a lost request. Four
attempts at 3 s is a twelve-second budget per request, and a machine
oversubscribed thirty-two times delivers a small fraction of its usual
throughput, so clients give up while the replicas are still working through the
backlog: in those runs the replicas had executed 20, 26 and 20 of the transfers
and were still holding pending requests when the clients stopped asking. That
is the failure mode the progress-aware retry rule of §8 was written for, and it
is what the rule now prevents: a client only gives up once the whole hub has
gone twelve seconds without hearing from anybody, so a cluster that is slow but
working keeps its requests. Repeating that load before the rule existed, with
the budget widened by hand to `--max-retries 20`, gave 50/50 in view 1 in 9.7 s
once and twice ran into the 90 s per-set deadline at 25/50 and 28/50 over eight
rounds. At thirty-two
times oversubscription a replica really does go whole timeouts without being
scheduled, so those view changes are not spurious and no timer rule should
prevent them; the set deadline of §8, which the supplied files never approach,
is what ends those runs. Which load level a given machine falls off at is a
property of that machine, not of the protocol. What the protocol now guarantees
is that falling off costs latency and view changes rather than agreement or
requests — and that a leader which is merely slow is not deposed at all, which is
what the four lighter loads show.

---

## 15. The bonus features

All four are **off unless they are asked for**. That is the rule the whole of
this section works to: a bonus feature may not change the output of a plain run,
and §15.5 is the test that enforces it. Each of them changes what the replicas
send and how long a set takes, so leaving any of them on would break it.

### 15.1 Checkpointing — `--checkpoint-period <n>`

After executing every *n*th request a replica multicasts a signed
`CHECKPOINT(n, d, i)`, where *d* digests its state — the whole datastore and the
per-client last-reply table, in a canonical sorted encoding. No leader is
involved. The last-reply table is inside the digest on purpose: a replica that
installs somebody else's state inherits the exactly-once table with it, so a
retransmission it never saw executed cannot be executed twice.

Stability and state recovery both require the checkpoint proof described in
PBFT §§4.3–4.4:

* a checkpoint is **stable** at *n* when the replica holds `2f+1` matching
  `CHECKPOINT`s, which is what a `VIEW-CHANGE` carries as `min-s`. That is a
  point no honest replica can be talked out of;
* a **state transfer** starts only after collecting `2f+1 = 5` matching,
  correctly signed checkpoints from distinct replicas above the receiver's
  execution point. The response handler requires that same proof before
  installing state, authenticates the donor, and checks the state digest.
  A valid donor signature alone cannot substitute for the checkpoint proof.
  Requests go to all known certificate signers so an unavailable donor does
  not prevent another signer from supplying the state.

Transfer attempts expire and retry if a request or response is dropped, and
newly learned donors are reconsidered. Reset, quiesce and shutdown cancel old
attempts. Installation validates canonical snapshot shape, replaces every table
exactly, and verifies the reconstructed digest. Saved snapshots remain frozen;
the restored client timestamp/reply table answers the latest retry without
executing it again.

`VIEW-CHANGE` then carries `min-s` and its certificate `C`, and `P` only above
`min-s`; a `min-s` without a certificate is rejected, and so is a `P` entry at or
below a certified one. `NEW-VIEW`'s `O` covers `min-s+1..max-s`, and a replica
below `min-s` adopts the certificates in `V`, sees `2f+1` checkpoints ahead of
itself and fetches the state — otherwise it would have a hole no `O` set
re-proposes.

Two guards keep the supplied results intact. A **crashed** replica records
checkpoints but never installs a state, because that would advance the protocol
further than the messages it is withholding; without it the crashed `n2` of
set 3 would end with the real balances. And a replica that already holds
committed instances up to a checkpoint does not fetch it, so a replica whose
commit certificate is merely in flight does not skip executions it was about to
perform — and with them the replies its clients are counting.

Nothing is garbage-collected: the specification forbids discarding completed
instances, so `PrintLog` and `PrintStatus` still answer below a checkpoint and
every snapshot is retained so a peer catching up later can be served.

**Certificate availability.** In the supplied set 4, `n7` is offline and `n1`
does not send to `n6`, so `n6` sees only four checkpoint signers and remains
behind even with checkpointing enabled. Recovery waits for five matching
signatures. A test variant with `n7` live supplies that fifth signer and verifies
that `n6` restores the agreed state at the checkpoint boundary. Reducing the
checkpoint period does not reduce the required certificate size.

The digest is the first 32 bytes of SHA-512 rather than SHA-256, for the reason
§12 already gives for the request digest: Monocypher ships no SHA-256 and both
sides of every comparison are this code. No new dependency.

### 15.2 The optimistic fast path — `--fast-path`

SBFT's phase reduction. The collector waits up to `--fast-path-wait` (100 ms)
for `PREPARE`s from **all** `3f+1` replicas instead of stopping at the `2f+1`
quorum. With all seven it multicasts a `FULL-PREPARE-CERTIFICATE`, and a replica
that verifies one goes straight to `C` and then `E`, sending no `COMMIT` at all;
short of seven the wait expires and the ordinary certificate and commit phase
run exactly as before.

Fast recovery must survive selective delivery: the only honest full-certificate
recipient may be absent from the next view-change quorum. Keeping just that
recipient's ordinary `P` certificate would lose the decision. Every fast voter
therefore retains its latest own vote for each slot across views and carries it,
with its pre-prepare, in a separate signed `FastP` set. Certificate recipients
also retain their ordinary prepared proof in `P`.

For a matching digest, three distinct `FastP` reporters give a recovery score
equal to their third-highest vote view. Votes may come from different views.
New-view selection compares this score with the highest ordinary prepared view;
ordinary certificate evidence wins a tie. The score remains fast evidence and
is never relabeled as an ordinary prepared certificate. Threshold mode verifies
each fast report's full-key share. `PrintView` displays the evidence as
`fast-vote` lines, separately from `prepared` lines.

A `FULL-PREPARE-CERT` still needs `3f+1` distinct valid prepares or the n-of-n
threshold signature; a five-vote quorum cannot authorize skipping the commit
phase. Full certificates are rejected when fast mode is disabled. This recovery
rule extends the optimistic bonus; ordinary PBFT's `P`-only view change does not
by itself cover selective full-certificate delivery.

Which sets can take it is narrower than "no Byzantine replicas": all seven have
to be live and each has to vote in the view that orders the request.

| set | takes it | why |
| --- | --- | --- |
| 1 | yes | seven live, none faulty |
| 2 | no | five live: two votes can never arrive |
| 3 | no | the crashed `n2` sends no prepare |
| 4 | no | the leader keeps `n6` in the dark, so `n6` never sees a pre-prepare to vote on |
| 5, 6 | yes, after the view change | `n1` is faulty only *as leader*, so once `n2` takes over all seven vote |
| 7 | no | five live, one of them signing everything wrongly |
| 8 | no | six live |
| 9 | no | `n1` and `n2` are crashed and never vote |
| 10 | **no** | seven live and only `n7` faulty — but its in-dark attack targets `n1`, which is the collector, so its prepare never arrives |

**Historical cost measurements.** A fallback costs the wait, which is why the feature is off:
set 1 (four consensus instances, so mostly stagger) is unmoved at 99–114 ms
against 98–100 ms, but sets 2 and 3 go from 91–92 ms to 192–210 ms and set 10
from 254–265 ms to 681–759 ms. The CSV sets are the wrong place to see the gain
— the one set with fifty operations is the one set that cannot take it — so the
benchmark measures it instead: on a write-only mix, **294.6 ops/s at 33.2 ms
against 224.5 ops/s at 43.9 ms** without it (§15.4).

`PrintLog` shows a `path=` column (`fast`, `normal`, `-`) and a fast-path
counter line, both only when the feature is on.

### 15.3 Threshold signatures — `--threshold-signatures`

Shoup's practical threshold RSA scheme (Eurocrypt 2000) in `src/tsig`, over
libtommath. A `PREPARE` no longer carries the replica's ed25519 signature: it
carries **shares** of a threshold signature over the statement the vote makes —
prepared for `(seq, digest)` in `(epoch, view)` — and the collector combines
`2f+1` of them into a single ordinary RSA signature that goes into the
certificate instead of the `2f+1` votes. The ed25519 key is untouched and still
signs requests, pre-prepares, certificate envelopes, replies, view-changes,
new-views, checkpoints and state transfers.

Each share carries a Chaum–Pedersen proof that it was made with the exponent its
verification key commits to, which is what lets **one bad share be identified
and dropped** rather than condemning the certificate — exactly what the sign
attacker produces. The collector does not pay for the proofs on the happy path:

| | cost |
| --- | --- |
| produce a share with its proof | 19.5 ms |
| verify one share's proof | 16.8 ms |
| combine `2f+1` shares | 2.2 ms |
| verify the combined signature | 0.06 ms |

Verifying the combined signature is two orders of magnitude cheaper than
verifying one proof, so the collector combines optimistically, checks the
result, and only then verifies proofs and retries without the shares that fail.

That optimism is also why the end-to-end test of a sign attacker has to put the
attacker's share **into the collector's hands**: a collector that reached its
quorum out of five good shares never looks at the sixth, so nothing is dropped
and nothing is counted, and the run is correct in every other respect. Which
five arrived first is a race, and it is one the test lost 9 times in 150 runs
with two other suites running beside it. `test/test_threshold.cpp` settles it
with the stall hook of §9.1.1 rather than with a longer wait: `n6` and `n7` hold
everything they send, so the leader cannot reach `2f+1` prepares without `n5`'s
among them, the four good shares it is then left with are one short of the
threshold, and the sixth share — the one that lets it finish and report the drop
— is what the stall releases.

The fast path gets a **second, n-of-n key** rather than reusing the quorum one: a
combined `2f+1` signature proves five signers and no more. The two keys share a
modulus and differ in their sharing polynomial *and* in the statement they sign:
the quorum key signs `PREPARED`, the full key `ALL-PREPARED` over the same
`(epoch, view, seq, digest)`. §12 item 8 explains why sharing the modulus makes
the second difference necessary rather than decorative.

**Its consequence for the view change.** A full-certificate recipient may have
the n-of-n signature without an ordinary quorum certificate; that signature is
what the `P` set of its `VIEW-CHANGE` carries. Each voter's own report also
travels through the separate `FastP` recovery mechanism (§15.2).
`valid_prepare_proof` therefore accepts
either statement's signature — "all `3f+1` prepared" is strictly the stronger
claim than "a quorum prepared", and because the two statements differ neither
stands in for the other by accident. Without that branch a `NEW-VIEW` that
re-proposes such a slot is rejected entry and all, and the first view change
after a threshold fast-path commit cannot complete. `test/test_fastpath.cpp`
pins that, and `test/test_threshold.cpp` pins the other direction: a quorum
signature still cannot pass as a full certificate.

**Historical measurements**, on set 1:

| | with a threshold signature | with ed25519 votes |
| --- | --- | --- |
| mean encoded `2f+1` certificate | 547 bytes | 1069 bytes |
| mean encoded full certificate | 677 bytes | 1513 bytes |

The signature part is a constant 256 bytes however large the quorum; what is
left is the embedded request. The cost is throughput: every replica pays 19.5 ms
on every vote, so **set 10 drops from 208 replies/s at 28 ms to 12.1 replies/s
at 798 ms**. That is why it is off by default. Nothing else changes: every
balance, every completed view change and every reply count is identical either
way, and a replica accepts a certificate in whichever form it arrives.

**The security caveat, stated plainly.** The dealer is trusted, it is
deterministic, and its safe primes are compiled into the binary, so that all
seven replica processes and the driver derive identical keys without a key
distribution round and without spending minutes each on safe-prime search. That
is the same shortcut §3 takes for the ed25519 identities and it has the same
consequence: **the factorisation of the modulus is in the source tree, the
private exponent is public, and the scheme as deployed here provides no secrecy
whatever.** It is a simulation of a trusted dealer, not a deployment of one. A
real system would run distributed key generation, or use a dealer that is
destroyed afterwards, and would never ship *p* and *q*.

### 15.4 The SmallBank benchmark — `pbftbank_cpp bench`, or `bench` at the prompt

Six SmallBank transaction types (Cahill, Röhm and Fekete, TODS 2009) — Balance,
DepositChecking, TransactSavings, Amalgamate, SendPayment, WriteCheck — are
request types the replicas execute against **the same key-value datastore** that
holds the ten CSV clients' balances, under the keys `acctN:checking` and
`acctN:savings`. A benchmark operation is an ordinary signed request that goes
through pre-prepare, prepare, commit or the fast path, execution and reply, with
the same signatures, timers and exactly-once table. Nothing about it is a side
channel. `Balance` takes the read-only path, which is where it belongs.

`src/bench` holds the workload — the mix, the hot-set skew, the deterministic
generator and the measurement; `src/node/smallbank.cpp` holds the state machine.
Accounts are funded by the per-set flush, so every replica starts from the
identical datastore and the funding stays out of the measurement.

The benchmark uses the same halt-on-`NO REPLY` client rule as CSV sets. Remaining
operations assigned to that client are counted as `skipped`, both overall and
per transaction type. They are excluded from `issued`, hot-set measurements,
latencies and the failure-rate denominator.
`issued = succeeded + failed + unanswered`; `issued + skipped` equals the number
of planned operations.
Throughput counts answered operations. A set deadline cancels and drains the
workload before the benchmark returns.

Money is **deliberately not conserved**: the two deposits add money and a
bounced cheque destroys it. The report therefore prints each replica's totals and
states the property that does hold — the seven rows must agree with each other —
instead of claiming an invariant the workload breaks. The conserving subset
(Amalgamate and SendPayment only) is tested separately and comes out exactly at
what the accounts were funded with.

**Historical measurements**, 200 operations over 100 accounts with ten hot taking 90% of the
accesses and ten concurrent closed-loop clients:

| configuration | throughput | mean latency |
| --- | --- | --- |
| shipped defaults | 276 ops/s | 35 ms |
| `--threshold-signatures` | 14.7 ops/s | 663 ms |
| write-only mix (`--mix-balance 0`) | 224.5 ops/s | 43.9 ms |
| write-only mix, `--fast-path` | 294.6 ops/s | 33.2 ms |

The 14–16% failure rate is the workload's own: SendPayment and TransactSavings
are refused against accounts that Amalgamate keeps emptying.

### 15.5 The baseline test

`test/test_baseline.cpp` runs both supplied CSV files on the shipped defaults and
compares the **whole report, line for line**, against
`tests/baseline/{testcases,demo}.txt` — the output of the plain two-phase run,
saved before any of the features above existed, with explicit corrected
expectations where a protocol repair changes the case. It runs the in-process driver,
and with `PBFT_BASELINE_BIN=1` it runs the built binary's `run --auto` and holds
the real seven-process deployment to the same baseline.

Almost everything is compared literally: every per-transaction result line, every
`PrintDB` row, the `PrintStatus` tables, the `PrintView` contents, the
per-sequence `PrintLog` rows and their vote counts, the per-replica counters, the
pending lists and the money-conservation and agreement verdicts. The following
differences are normalized to account for measurement and message scheduling.

| normalised | why |
| --- | --- |
| elapsed times, per-transaction latencies, throughput | wall-clock measurements of this machine on this day |
| the `alive=` field | the baseline gets it wrong for all seven replicas in every set (§7); the corrected field is checked directly by "the PrintLog header reports the set's liveness" |
| the order of a replica's recorded events, whether it had logged any peer's `VIEW-CHANGE`, and what each `VIEW-CHANGE` in a `NEW-VIEW`'s `V` set carried | events are recorded from several loops; a replica stops recording view-changes once it enters the new view; a new leader takes whichever `2f+1` arrived first, each carrying whatever its sender had prepared when its own timer fired. The events block is compared as a sorted multiset and the `V` set as the sorted union of the prepared certificates it contains — which is what `O` is built from, and `O` is compared literally |
| the consensus order of a set where a client submits several requests in one segment | the stagger fixes the arrival order of each client's *first* request; its later ones follow its own previous reply and race. Set 10 of `testcases.csv` and set 5 of `demo.csv` are the two. Sequence numbers are masked, log rows and status lines compared as sorted multisets, and the mid-flight balance masked with them — what each request *did*, and the datastore every replica ends with, still match exactly |
| the number of view-change rounds in a set that starts rounds and completes none | this historical normalization covers round counters and view-change diagnostics; corrected set 7 waits at target 2 because it has only four valid senders. Its changed proposal events, collected votes and request logs require an explicit corrected expectation; replies, datastores, statuses and pending lists remain checked |
| positive attempt counts on answered requests | a completed reply may race with a client timeout; reply counts, outcomes, balances, views and paths remain checked. Zero and malformed attempt counts are not normalized, and the retry tests independently verify budgets |
| view-change quorum membership in recoverable overlapping equivocation cases | compare the union of certified prepared entries because the first five valid VIEW-CHANGE senders can differ. Require five actual records from distinct registered senders, consistent prepared counts, and unchanged view/watermark metadata. Local PRE-PREPARE events, certificate rejections, prepared counts, reject counters, final logs/statuses and NEW-VIEW proposals remain strict; the removed certificate-adoption histories are not normalized away |

The retry rule's `(no replica has answered any client for 12.0s)` suffix is
normalised away with the `NO REPLY` attempt count, for the same reason as the
other timings. When the two reports do differ, both normalised forms are written
to `build/baseline-<file>.{want,got}.txt`, because the normalised form is not
something a reader can reconstruct by hand.

---

## 16. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. The
protocol itself follows Castro and Liskov's PBFT paper and the linear-PBFT
description in the project specification and the course lecture notes. No code
was taken from any existing PBFT implementation.

Monocypher, libtommath and doctest are vendored third-party libraries and are
credited in §11. The threshold signature scheme follows Victor Shoup's
"Practical Threshold Signatures" (Eurocrypt 2000); the benchmark follows
SmallBank (Cahill, Röhm and Fekete, TODS 2009).

These are study materials (the course ran in Fall 2025), not submissions.
