# CSE 535 Project 2 — Linear PBFT banking application

A from-scratch Go implementation of the linear variant of PBFT (normal case
operation plus the original PBFT view-change routine), driving a replicated
banking application with seven replicas (`n1`..`n7`, so `f = 2`) and ten
clients (`A`..`J`, each starting with 10 units).

Only the Go standard library is used (`crypto/ed25519`, `crypto/sha256`,
`net/rpc`, `encoding/gob`, `encoding/csv`).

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
  quit               stop
```

### Run everything without prompting

```powershell
.\pbftbank.exe run --tests tests\testcases.csv --auto
.\pbftbank.exe run --tests tests\demo.csv      --auto
```

In `--auto` mode every set is followed by `PrintDB`, `PrintStatus` for every
sequence number seen, `PrintView`, and `PrintLog` for all seven replicas.

### Useful flags

| flag | default | meaning |
| --- | --- | --- |
| `--tests` | `tests/testcases.csv` | test file |
| `--auto` | off | run every selected set without prompting |
| `--sets 1,5` | all | run only these sets |
| `--verbose` | off | print protocol events as they happen |
| `--in-process` | off | run the replicas as goroutines instead of processes (handy for debugging) |
| `--replica-timeout` | `1200ms` | replica view-change timer |
| `--client-timeout` | `3s` | client retransmission timer |
| `--attack-delay` | `150ms` | `ta`, the delay of the timing attack |
| `--max-retries` | `4` | client timeouts before it records "no reply" |
| `--stagger` | `10ms` | delay between successive request submissions |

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

`gofmt -l .` is empty.

### The race detector

**The suite is race-clean.** The detector needs cgo and a C compiler; on this
machine that is the MinGW-w64 GCC in `C:\Users\huixu3\tools\mingw64\bin`, which
has to be on `PATH` for `CGO_ENABLED=1` to find it:

```powershell
$env:PATH = "C:\Users\huixu3\tools\mingw64\bin;" + $env:PATH
$env:CGO_ENABLED = "1"
C:\Users\huixu3\tools\go\bin\go.exe test -race -count=3 ./...
```

The integration tests stretch every protocol timer by a constant factor when
they are built with the detector (`internal/driver/timescale_race_test.go`).
The detector instruments every memory access, and the in-process cluster runs
all seven replicas and all ten clients inside one instrumented process, so
without that factor set 10's fifty concurrent transfers trip the view-change
timer while the leader is still working through the burst. All the timers move
together, so the ratios in §7 — and with them the behaviour each set exercises
— are unchanged.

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
   multicasts a `PREPARE-CERTIFICATE`: the five signed prepares plus the
   originating pre-prepare, so a replica that missed the pre-prepare can adopt
   the request from the certificate.
5. **replica → leader**: verifies the certificate (five prepares, distinct
   senders, all matching `(v, n, d)`, all signatures valid), becomes
   **prepared** (`P`) and sends a signed `COMMIT(v, n, d, i)` to the leader.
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
  consecutive round (`1.2s, 2.4s, 4.8s, 8s` and then stays at the 8s cap) and
  resets once a new view is installed.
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
change — confirmed by set 4 and demo set 2, which finish in view 1.

---

## 7. Timers and other tunables

| quantity | value | why |
| --- | --- | --- |
| replica view-change timer | 1200 ms, doubling per consecutive round, capped at 8 s | long enough that the 450 ms worst case of the timing attack never trips it, short enough that a set needing two consecutive view changes still finishes in under 4 s |
| client timer | 3000 ms | more than twice the replica timer, so one view change completes before the client gives up on an attempt |
| `ta` (timing attack) | 150 ms | one eighth of the replica timer |
| client retry bound | 4 timeouts | bounds sets that can never reach a quorum (set 7) so the run terminates |
| submission stagger | 10 ms | see below |

All of these are flags on `pbftbank run`.

### How transactions are submitted

Clients are closed-loop: a client does not issue its next request until the
previous one has finished. Different clients run in parallel, as the spec asks.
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
* **`PrintLog(node)`** — the replica's header (identity, liveness, view, current
  leader, Byzantine configuration), its counters (executed, pre-prepares sent,
  view-changes sent, new-views sent, invalid signatures dropped, in-dark drops,
  other rejects, foreign-epoch drops), one line per sequence number with the request metadata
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
  envelope: the pre-prepare and prepares inside a prepare certificate, the
  commits inside a commit certificate, the view-change messages inside a
  new-view, and the prepared certificates inside a view-change's `P` set. The
  no-op request the new leader uses to fill a gap carries the epoch as well, so
  no-op digests do not repeat across sets.

  The epoch is *not* a defence against a Byzantine replica: a faulty node signs
  with its own key and can stamp the current epoch on anything it likes. It
  separates sets, which is all it is for.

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

## 10. Known limitations

* **No checkpointing.** It is listed as a bonus in the spec. The consequences
  are visible and expected: a replica that a Byzantine leader keeps in the dark
  (set 4, `n6`) never catches up, so it shows `X` and a stale datastore; and
  stale pre-prepares from an abandoned view are never garbage-collected, which
  is why set 8 still shows `PP` entries at sequence numbers 5–8 after the view
  change re-ordered the same requests at 1–4.
* **No threshold signatures.** Certificates carry `2f+1` individual signatures,
  so a certificate is `O(n)` bytes rather than constant.
* **Client faults are not modelled.** The spec only asks for faulty replicas,
  and says explicitly that no access control is needed. Replicas do verify every
  client signature and reject bad ones.
* **A `sign`-attacking replica can build a `NEW-VIEW` that nobody accepts.** It
  verifies other replicas' view-change messages correctly, so it can reach a
  quorum locally and install its own view (visible as `n3` sitting in view 3 at
  the end of set 7), but its own signature is corrupt so no honest replica
  accepts it. That is faithful Byzantine behaviour, not a bug; the driver's
  "view changes completed" counter only counts views a quorum of replicas
  actually installed.
* The single-set deadline (90 s) is a safety net so a pathological set cannot
  hang the run; it was never hit on the supplied test files.

---

## 11. Results on the supplied test files

`pbftbank run --tests tests/testcases.csv --auto` (seven real processes over TCP):

| set | attack | outcome | view changes | final balances (A..J) |
| --- | --- | --- | --- | --- |
| 1 | none, 7 live | all 5 replied; every replica `E` | 0 | `9 9 9 9 14 10 10 10 10 10` on all 7 |
| 2 | none, 5 live (exact quorum) | `(F,G,12)` correctly fails; other 4 succeed; read `(J)` = 21 with 5 replies | 0 | `10 10 10 10 10 10 9 0 10 21` on n1–n5 |
| 3 | `n2` crash | all 4 transfers execute; `n2` stays `PP` and keeps 10 each; read `(H)` = 14 with exactly 5 replies | 0 | `9 11 8 12 7 13 6 14 10 10` on n1, n3–n6 |
| 4 | `n1` time + dark(n6) | no view change; n1–n5 execute; `n6` stays `X` and stale | 0 | `9 10 10 10 11 10 10 10 10 10` on n1–n5 |
| 5 | `n1` equivocation(n6,n7) | gaps at the odd sequence numbers stall execution, timers fire, `n2` takes over and fills 1,3,5,7 with no-ops; all execute | 1 (view 2) | `9 9 9 9 10 10 11 11 11 11` on all 7 |
| 6 | `n1` time + dark(n6) + equivocation(n7) | same as set 5; `n6` also catches up under the honest new leader | 1 (view 2) | `9 9 9 9 14 10 10 10 10 10` on all 7 |
| 7 | `n3` sign, 5 live | only 4 valid replicas — **no agreement**; every instance stays `PP`, all clients give up | 0 completed (6 rounds attempted) | `10` everywhere |
| 8 | `n1` equivocation(n5,n6), 6 live | neither subset reaches a quorum, everything stalls at `PP`, `n2` takes over with an empty `O` and re-orders the four requests | 1 (view 2) | `9 11 8 12 7 13 6 14 10 10` on n1–n6 |
| 9 | `n1`,`n2` crash | two consecutive view-change rounds (view 2 dies with the crashed `n2`), `n3` leads view 3 and everything executes; `n1`,`n2` stay `PP` | 1 completed, 2 rounds | `9 11 9 11 9 11 9 11 10 10` on n3–n7 |
| 10 | `n7` dark(n1,n2), 50 transfers | all 50 execute on all 7 replicas | 0 | `10` everywhere (the workload is a closed ring) |

Money is conserved (100 units) on every live replica in every set, and every
honest live replica that was not kept in the dark ends each set with an
identical datastore.

Measured on this machine, process deployment: set 10 runs 50 transfers in
108 ms — **462 replies/s at ~4 ms average latency**. Under the timing attack
(set 4) the average latency is 397 ms, which is the expected `3 × ta` plus
processing. The whole `testcases.csv` run takes about 41 s, 27 s of which is
set 7 waiting for the clients' retry budget to run out. `demo.csv` takes
about 7 s.

---

## 12. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. The
protocol itself follows Castro and Liskov's PBFT paper and the linear-PBFT
description in the project specification and the course lecture notes. No code
was taken from any existing PBFT implementation.
