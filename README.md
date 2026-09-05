# CSE 535 Project 2 — Linear PBFT banking application (C++23)

A C++23 port of the linear-PBFT banking application: seven replicas
(`n1`..`n7`, so `f = 2`), ten clients (`A`..`J`, ten units each), signed
messages, the leader as collector in both linear phases, a read-only fast path,
the original PBFT view change with no-op gap filling, and the five Byzantine
behaviours the assignment asks for.

It is a port of the Go implementation in `../../project2`, which is the
behavioural reference: same protocol decisions, same timers, same CSV handling,
same Print functions, same expected results. Section 12 lists every place the
C++ deliberately differs and why.

Only the C++23 standard library, the OS API (Winsock2, `CreateProcessW`) and two
small vendored libraries are used; see §11.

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
  quit               stop
```

### Run everything without prompting

```powershell
.\build\pbftbank_cpp.exe run --tests tests\testcases.csv --auto
.\build\pbftbank_cpp.exe run --tests tests\demo.csv      --auto
```

In `--auto` mode every set is followed by `PrintDB`, `PrintStatus` for every
sequence number seen, `PrintView`, and `PrintLog` for all seven replicas.

### Flags

| flag | default | meaning |
| --- | --- | --- |
| `--tests` | `tests/testcases.csv` | test file |
| `--auto` | off | run every selected set without prompting |
| `--sets 1,5` | all | run only these sets |
| `--verbose` | off | print protocol events as they happen |
| `--in-process` | off | run the replicas as event loops in this process instead of as processes (handy for debugging) |
| `--replica-timeout` | `1200ms` | replica view-change timer |
| `--client-timeout` | `3s` | client retransmission timer |
| `--attack-delay` | `150ms` | `ta`, the delay of the timing attack |
| `--max-retries` | `4` | client timeouts before it records "no reply" |
| `--stagger` | `10ms` | delay between successive request submissions |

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

Five CTest entries, all green:

| test | what it covers | time |
| --- | --- | --- |
| `unit` | codec round trips and bounds checking, the canonical signing encoding, the PKI, the CSV parser and the attack grammar | 0.05 s |
| `protocol` | the replica state machine driven message by message | 0.2 s |
| `flush` | messages held back from one set and delivered into the next; see §9 | 1.2 s |
| `integration` | both CSV files replayed end to end in one process, plus the set-7 and failure-handling regressions | 44 s |
| `process` | seven real replica processes over TCP, and the shutdown guarantee | 12 s |

The `process` suite **skips cleanly** (it reports a message and passes) when any
of `9400`..`9407` is already bound, because a sibling run may legitimately hold
them.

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
| `VIEW-CHANGE` | `"VIEW-CHANGE"`, epoch, new view, min-s, from, and (seq, view, digest) for every entry of P |
| `NEW-VIEW` | `"NEW-VIEW"`, epoch, view, from, the (from, view) of every view-change in V, and the (seq, digest) of every pre-prepare in O |

A certificate's own signature covers only its header; the messages it carries
are verified individually, so a forged member of a certificate is caught even
though the collector signed the envelope.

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
   multicasts a `PREPARE-CERTIFICATE`: the five signed prepares plus the
   originating pre-prepare, so a replica that missed the pre-prepare can adopt
   the request from the certificate.
5. **replica → leader**: verifies the certificate (five prepares, distinct
   senders, all matching `(v, n, d)`, **all signatures checked individually**),
   becomes **prepared** (`P`) and sends a signed `COMMIT(v, n, d, i)` to the
   leader.
6. **leader → all**: with `2f+1` matching commits it multicasts a
   `COMMIT-CERTIFICATE`.
7. **replica**: verifies it, becomes **committed** (`C`), executes the request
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

The view-change routine is the original PBFT one. Checkpointing is not
implemented, so `min-s` is always 0 and the P set is never truncated.

* Every replica keeps a set of **pending** requests: requests it has seen (from
  a client, from a relay, or inside a pre-prepare) that it has not executed. A
  timer runs while that set is non-empty.
* When the timer expires the replica stops accepting messages of view `v`
  (except view-change and new-view), and multicasts a signed
  `VIEW-CHANGE(v+1, 0, P, i)`, where `P` holds, for every sequence number it
  prepared, the pre-prepare and the `2f+1` prepares that prove it.
* **PBFT liveness rule**: a replica that sees `f+1 = 3` valid view-change
  messages for views above its own joins the smallest of them even if its own
  timer has not fired.
* After sending a view-change the replica arms its timer again. If no new-view
  arrives it moves to `v+2`, `v+3`, ... — this is how consecutive view changes
  happen when the next leader is also faulty. The timer **doubles** on each
  consecutive round (`1.2 s, 2.4 s, 4.8 s, 8 s` and then stays at the 8 s cap)
  and resets once a new view is installed.
* The leader of `v+1`, once it holds `2f+1` valid view-change messages
  (including its own), computes `max-s`, the highest prepared sequence number in
  any of them, and builds `O`: for every `n` in `1..max-s` a
  `PRE-PREPARE(v+1, n, d)` taking the request from the P-set entry with the
  **highest view** for that `n`, and a **no-op** request where no entry exists.
  It multicasts `NEW-VIEW(v+1, V, O)`.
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

A sequence number already executed keeps status `E` when a new view re-proposes
it; the replica still votes so the new leader can make progress, and execution
is idempotent.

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
| `equivocation(ni, ...)` | while the node is leader it takes **two** sequence numbers per request, `n` and `n+1`, signs a pre-prepare for each with the same digest, sends `n` to the listed replicas and `n+1` to everybody else, and keeps both instances locally so it still collects prepares for whichever subset reaches a quorum. Its counter therefore advances by two per request. |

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
  pending, and the ordered event trace (pre-prepares, adoptions, rejections,
  attacks applied, timer expiries, view changes, executions).
* **`PrintView`** — every `NEW-VIEW` message exchanged during the current set,
  deduplicated across replicas, with **all** of its parameters: the view, the
  new leader, which replicas accepted it, the full `V` set (each `VIEW-CHANGE`
  with its sender, target view, `min-s` and every prepared certificate it
  carries) and the full `O` set (every pre-prepare, no-ops included). It then
  lists the view-change **rounds** that were observed, including rounds that
  produced no new-view because the designated leader was faulty — that is the
  only place the failed round of set 9 (view 2, led by the crashed `n2`) is
  visible.

---

## 8. Timers and other tunables

| quantity | value | why |
| --- | --- | --- |
| replica view-change timer | 1200 ms, doubling per consecutive round, capped at 8 s | long enough that the 450 ms worst case of the timing attack never trips it, short enough that a set needing two consecutive view changes still finishes in under 4 s |
| client timer | 3000 ms | more than twice the replica timer, so one view change completes before the client gives up on an attempt |
| `ta` (timing attack) | 150 ms | one eighth of the replica timer |
| client retry bound | 4 timeouts | bounds sets that can never reach a quorum (set 7) so the run terminates |
| submission stagger | 10 ms | see below |
| single-set deadline | 90 s | a safety net; it was never hit on the supplied files |

All of these are flags on `pbftbank_cpp run`.

### How transactions are submitted

Clients are closed-loop: a client does not issue its next request until the
previous one has finished. Different clients run in parallel, as the spec asks.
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
configuration. The clients' timestamp counters and view estimates are reset too.
Every set is therefore completely independent.

### The flush epoch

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

Both are vendored in `third_party/` with their licence files, as the course
policy on citing libraries requires. Nothing else is used: no Boost, no gRPC, no
protobuf. Networking, serialization, threading and process control are written
by hand on the standard library and the OS API.

| library | version | licence | used for |
| --- | --- | --- | --- |
| [Monocypher](https://monocypher.org/) | 4.0.2 | CC0 1.0 / BSD-2-Clause (`third_party/monocypher/LICENCE.md`) | ed25519 signatures (`crypto_ed25519_key_pair`, `crypto_ed25519_sign`, `crypto_ed25519_check`) and SHA-512 (`crypto_sha512`) |
| [doctest](https://github.com/doctest/doctest) | 2.4.12 | MIT (`third_party/doctest/LICENSE.txt`) | the unit, protocol, flush, integration and process test suites |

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
8. **Every signed message body carries the set's flush epoch** (§9). The Go
   version relies on the network being quiet when the driver flushes between
   sets; here the epoch makes that assumption unnecessary, because a message of
   the previous set is recognised and dropped by whoever receives it. It changes
   no outcome — no set of either CSV file drops a single message this way — but
   it closes a race that the port's queued TCP writers and scheduled delayed
   sends would otherwise leave open.

---

## 13. Known limitations

* **No checkpointing.** It is listed as a bonus in the spec. The consequences are
  visible and expected: a replica that a Byzantine leader keeps in the dark
  (set 4, `n6`) never catches up, so it shows `X` and a stale datastore; and
  stale pre-prepares from an abandoned view are never garbage-collected, which is
  why set 8 still shows `PP` entries at sequence numbers 5–8 after the view
  change re-ordered the same requests at 1–4.
* **No threshold signatures.** Certificates carry `2f+1` individual signatures,
  so a certificate is `O(n)` bytes rather than constant.
* **Client faults are not modelled.** The spec only asks for faulty replicas, and
  says explicitly that no access control is needed. Replicas do verify every
  client signature and reject bad ones.
* **A `sign`-attacking replica can build a `NEW-VIEW` that nobody accepts.** It
  verifies other replicas' view-change messages correctly, so it can reach a
  quorum locally and install its own view (visible as `n3` sitting in view 3 at
  the end of set 7), but its own signature is corrupt so no honest replica
  accepts it. That is faithful Byzantine behaviour, not a bug; the driver's
  "view changes completed" counter only counts views a quorum of replicas
  actually installed.
* Monocypher's ed25519 is portable C with no assembly, so verification is
  several times slower than Go's optimised implementation. It shows in set 10:
  143 ms here against 108 ms in Go. Nothing else is measurably affected, because
  every other set is dominated by timers.

---

## 14. Results on the supplied test files

`pbftbank_cpp run --tests tests/testcases.csv --auto`, seven real processes over
TCP, measured on this machine. Every row matches the Go implementation.

| set | attack | outcome | view changes | final balances (A..J) | elapsed |
| --- | --- | --- | --- | --- | --- |
| 1 | none, 7 live | all 5 replied; every replica `E`; read `(E)` = 14 with 5 replies | 0 | `9 9 9 9 14 10 10 10 10 10` on all 7 | 100 ms |
| 2 | none, 5 live (exact quorum) | `(F,G,12)` correctly fails; other 4 succeed; read `(J)` = 21 with 5 replies | 0 | `10 10 10 10 10 10 9 0 10 21` on n1–n5 | 112 ms |
| 3 | `n2` crash | all 4 transfers execute; `n2` stays `PP` and keeps 10 each; read `(H)` = 14 with exactly 5 replies | 0 | `9 11 8 12 7 13 6 14 10 10` on n1, n3–n6 | 99 ms |
| 4 | `n1` time + dark(n6) | no view change; n1–n5 execute; `n6` stays `X` and stale | 0 | `9 10 10 10 11 10 10 10 10 10` on n1–n5 | 747 ms |
| 5 | `n1` equivocation(n6,n7) | gaps at the odd sequence numbers stall execution, timers fire, `n2` takes over and fills 1,3,5,7 with no-ops; all execute | 1 (view 2) | `9 9 9 9 10 10 11 11 11 11` on all 7 | 1.34 s |
| 6 | `n1` time + dark(n6) + equivocation(n7) | same as set 5; `n6` also catches up under the honest new leader | 1 (view 2) | `9 9 9 9 14 10 10 10 10 10` on all 7 | 1.50 s |
| 7 | `n3` sign, 5 live | only 4 valid replicas — **no agreement**; replied 0, no reply 5; every instance stays `PP` on n1–n5 and `X` on n6–n7 | 0 completed (6 rounds attempted) | `10` everywhere | 27.2 s |
| 8 | `n1` equivocation(n5,n6), 6 live | neither subset reaches a quorum, everything stalls at `PP`, `n2` takes over with an **empty `O`** and re-orders the four requests at 1–4 | 1 (view 2) | `9 11 8 12 7 13 6 14 10 10` on n1–n6 | 1.29 s |
| 9 | `n1`,`n2` crash | two consecutive view-change rounds (view 2 dies with the crashed `n2`), `n3` leads view 3 and everything executes; `n1`,`n2` stay `PP` | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 10 10` on n3–n7 | 3.70 s |
| 10 | `n7` dark(n1,n2), 50 transfers | all 50 execute on all 7 replicas | 0 | `10` everywhere (the workload is a closed ring) | 143 ms |

Money is conserved (100 units) on every live replica in every set, and every
honest live replica that was not kept in the dark ends each set with an identical
datastore.

Set 10 runs 50 transfers in 143 ms — **350 replies/s at ~10 ms average
latency**. Under the timing attack (set 4) the average latency is 436 ms, the
expected `3 × ta` plus processing. The whole `testcases.csv` run takes **39.8 s**,
27.2 s of which is set 7 waiting for the clients' retry budget to run out
(Go: 41 s, of which 27 s). `demo.csv` takes **9.2 s** (Go: 7 s).

`demo.csv`:

| set | outcome | view changes | final balances (A..J) | elapsed |
| --- | --- | --- | --- | --- |
| 1 | 5 transfers and 5 reads, 5 live | 0 | `9 11 9 11 9 11 9 11 9 11` on n1–n5 | 190 ms |
| 2 | `n1` time + dark(n6) | 0 | `9 11 9 11 9 11 9 11 9 11` on n1–n5 | 526 ms |
| 3 | `n1` equivocation(n6,n7) | 1 (view 2) | `9 11 9 11 9 11 9 11 9 11` on all 7 | 1.40 s |
| 4 | `n1`,`n2` crash | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 9 11` on n3–n7 | 3.66 s |
| 5 | `n7` dark(n1,n2), 20 transfers | 0 | `10` everywhere | 110 ms |

---

## 15. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. The
protocol itself follows Castro and Liskov's PBFT paper and the linear-PBFT
description in the project specification and the course lecture notes. No code
was taken from any existing PBFT implementation. Monocypher and doctest are
vendored third-party libraries and are credited in §11.

These are study materials (the course ran in Fall 2025), not submissions.
