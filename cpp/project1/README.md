# CSE 535 Project 1 — Stable-Leader Paxos Banking Application (C++23)

A Multi-Paxos ("stable leader") replicated banking service in C++23, with five
replicas (2f + 1, f = 2) and ten clients A..J that each start with 10 units and
submit transfer transactions `(sender, receiver, amount)`.

This is a **port of a verified Go implementation** of the same project (the
sibling directory `../../project1`), not a redesign: the same protocol
decisions, the same tuned timer values, the same CSV handling, the same Print
functions and the same measured results. Where the C++ version deliberately
differs — always in structure, never in protocol — it is listed in §10.

The standard library plus the OS API only. The one third-party component is
doctest, used for the tests (§12).

---

## 1. Build and run (Windows 11, no Visual Studio)

The toolchain is GCC 16.2 (MinGW-w64, winlibs) with the CMake and Ninja that
ship with it. In Git Bash:

```bash
export PATH="/c/Users/huixu3/tools/mingw64/bin:$PATH"
cd /c/Users/huixu3/code/distributed_systems/cpp/project1
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

In PowerShell:

```powershell
$env:PATH = "C:\Users\huixu3\tools\mingw64\bin;$env:PATH"
cd C:\Users\huixu3\code\distributed_systems\cpp\project1
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

The binary is `build\paxosbank_cpp.exe` — a name unique to this project, so it
is never confused with the Go `paxosbank.exe` or with the sibling course
projects. It is linked `-static`, so it runs without the MinGW runtime DLLs.

### Run the supplied test files

```powershell
# interactive: prompts before each set, and lets you call the print functions
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv

# non-interactive: runs every set back to back and dumps all four print
# functions after each set
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto
.\build\paxosbank_cpp.exe run --tests tests\demo.csv      --auto

# the same run, cut down to the results and the datastore of each set
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto --summary

# only some sets
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto --sets 1,2,3

# checkpointing is off unless a period is given (§8)
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto --checkpoint-period 3

# the SmallBank benchmark, against five freshly started replicas (§9)
.\build\paxosbank_cpp.exe bench --ops 2000 --accounts 100 --hot 10 --skew 0.9

# full protocol trace (every message, on the replicas' stderr)
.\build\paxosbank_cpp.exe run --tests tests\testcases.csv --auto --verbose
```

`run` spawns the five replicas as child processes and kills them on exit,
including on Ctrl+C and including if the driver is killed outright (§3).

### Interactive commands

```
next              run the next set of transactions
skip              skip the next set without running it
printdb [--all]   print the datastore of every node          (PrintDB)
                  --all also shows the SmallBank keys
printlog <node>   print a node's log, e.g. "printlog n1"     (PrintLog)
printstatus <s>   status of sequence number s at every node  (PrintStatus)
printstatus all   status of every sequence number
printview         the new-view messages exchanged            (PrintView)
printcheckpoints  the checkpoints every node holds          (PrintCheckpoints)
printall          replay the last set's report               (§6)
bench [k=v ...]   run the SmallBank benchmark               (§9)
state             compact per-node status table
help              show the command list
quit              stop the run and shut the nodes down
```

Simulated disconnection and `LF` stop a node's protocol participation, while
`printdb`, `printlog`, `printstatus`, and `state` can still inspect its retained
state. Disconnection marks come from the node's reported status; an unavailable
control query is shown as an error rather than an assumed offline state.

If a control operation fails, automatic mode stops with a nonzero exit status.
At the prompt, the current set stays pending so it can be inspected and retried
with `next`. An interrupted `LF` retries the same node and resumes at that row
without resubmitting earlier transactions. `skip` abandons the remaining rows;
it does not undo transactions already submitted. A benchmark cannot run while
a partially executed set is paused, because reconnecting nodes would change
that set's failure configuration.

### Starting nodes by hand (multi-machine demo)

The driver just runs the binary with the flags below, so the same replicas can
be started manually in five terminals (replace the loopback addresses with real
host addresses to run across machines):

```powershell
.\build\paxosbank_cpp.exe node --id n1 --listen 127.0.0.1:9301 `
  --peers n1=127.0.0.1:9301,n2=127.0.0.1:9302,n3=127.0.0.1:9303,n4=127.0.0.1:9304,n5=127.0.0.1:9305 `
  --client 127.0.0.1:9300
```

**Ports.** Replicas use `127.0.0.1:9301..9305`, the client process listens on
`127.0.0.1:9300`, and the process smoke test uses `9330..9335`. These are
deliberately different from the Go implementation's `9000..9005`, so both can
run at the same time on one machine. Use `--base-port` and `--client-port` on
`run` to move them. Everything binds to loopback only, so no firewall prompt
ever appears.

### Flags

| subcommand | flag | default | meaning |
|---|---|---|---|
| `node` | `--id` | — | this replica's id, `n1`..`n5` |
| | `--listen` | the peer entry for `--id` | address to listen on |
| | `--peers` | — | comma separated `id=host:port` for every replica |
| | `--client` | `127.0.0.1:9300` | address of the client process |
| | `--verbose` | off | log every protocol message |
| | `--checkpoint-period` | 0 (off) | executed requests between checkpoints |
| `run` | `--tests` | `tests/testcases.csv` | CSV test input file |
| | `--auto` | off | run every selected set without prompting |
| | `--summary` | off | with `--auto`: per set, print only the results and PrintDB (§6) |
| | `--sets` | all | comma separated set numbers to run |
| | `--verbose` | off | protocol trace on the replicas |
| | `--base-port` | 9301 | TCP port of n1; n2..n5 follow |
| | `--client-port` | 9300 | TCP port the clients listen on |
| | `--client-timeout` | 1000 (ms) | client timer duration |
| | `--client-sends` | 5 | transmissions before a client gives up |
| | `--checkpoint-period` | 0 (off) | executed requests between checkpoints (§8) |
| `bench` | `--ops` | 1000 | operations to measure |
| | `--accounts` | 100 | SmallBank accounts |
| | `--hot` | 10 | how many of them make up the hot set |
| | `--skew` | 0.9 | share of account picks landing in the hot set |
| | `--concurrency` | 10 | clients submitting in parallel (at most 10) |
| | `--initial` | 1000 | funding per account, in checking and in savings |
| | `--seed` | 1 | workload seed |
| | `--printdb` | off | print the whole datastore afterwards |

### Tests

```bash
cmake --build build
ctest --test-dir build --output-on-failure
```

One CTest entry per doctest suite. Measured on the development machine:

```
 1/12 codec ..........  0.07 s
 2/12 clock ..........  0.14 s
 3/12 testcase .......  0.10 s
 4/12 replica ........  0.11 s
 5/12 client .........  0.42 s
 6/12 integration .... 21.17 s
 7/12 abandoned ...... 10.85 s
 8/12 checkpoint ..... 18.46 s
 9/12 smallbank ......  1.08 s
10/12 baseline ....... 19.13 s
11/12 report .........  4.28 s
12/12 smoke ..........  2.92 s
100% tests passed out of 12
```

A Release build with `-Wall -Wextra -Wpedantic -Wshadow -Wconversion` on all
project targets is warning-free, and so is a Debug build (which additionally
defines `_GLIBCXX_ASSERTIONS`).

### The baseline of the default run

`tests/baseline/testcases.txt` and `tests/baseline/demo.txt` are the `--auto`
output of the two supplied files as it stood before any optional feature was
written, and `test/test_baseline.cpp` runs both of them through the in-process
driver in `--auto` mode and compares. This is the guard on the rule that an
optional feature must never change what the required run prints.

A Paxos run is not reproducible line for line — the sequence numbers the
concurrent clients get, which replica wins an election, how many rounds that
takes, which node an `LF` fails and every duration all vary — so the comparison
is of the report's *shape*:

* the **skeleton**: the ordered list of section headers across the whole run,
  which catches an added, removed, renamed or moved section;
* the **line shapes**: every body line with its varying parts (numbers, client
  letters, node numbers, results, status cells) masked out, which catches a
  changed line format.

Both of those are exactly reproducible between runs. The comparison drops the
two lines the process driver prints before the first set (`loaded …`,
`started …`), which the in-process driver has no equivalent for, and ignores
the `note:`/`WARNING:` diagnostics a loaded machine can produce — the
integration suite is what asserts that the replicas really do agree. The test
also checks *itself*: `the baseline comparison catches a change` feeds the
comparison a section inserted in the middle, a changed line format, a dropped
section and an addition in the wrong place, and requires each to be rejected.

---

## 2. Architecture

One static library `paxoscore` and one binary with two subcommands, mirroring
the Go packages:

| directory | role |
|---|---|
| `src/common` | `codec` (binary serialization), `net` (Winsock/BSD shim + framing), `proc` (child processes + job object), `eventloop` (task queue + timer heap) |
| `src/msg` | wire types: `Ballot`, `Txn`, `Request`, `LogEntry`, `Envelope`, and the control-plane snapshot types, each with `encode`/`decode` |
| `src/transport` | `Transport`/`Inbox` interfaces with two implementations: `TcpTransport`/`TcpServer` (real) and `MemNet` (in-process, used by the tests) |
| `src/node` | `Replica` — the Paxos and banking state machine; `Node` — the same state machine inside an event loop; `Ctrl` — the control plane |
| `src/client` | the ten clients, one state record and one timer each, in one hub loop |
| `src/testcase` | CSV parser |
| `src/driver` | `Cluster` (with `MemCluster` and `ProcCluster`), `Runner` — set orchestration, the interactive prompt, and the aggregated print functions |
| `test` | doctest suites: codec, testcase, replica, client, integration, smoke |
| `third_party/doctest` | vendored doctest 2.4.12 |

**Concurrency model — single-threaded state machines.** Each replica and the
client hub own an `EventLoop`: a mutex-guarded task queue plus a timer heap,
drained by exactly one thread that waits on a condition variable until the next
deadline. Inbound network messages, the 20 ms tick, the client timers and the
control-plane requests all merely *post* into that queue; a control request is a
task carrying a `std::promise` for its reply. There is therefore exactly one
writer of replica state at any instant, and no handler blocks on I/O. This is
the port's main defence against data races, because MinGW ships neither TSan nor
ASan. (The Go version used a mutex-guarded state machine instead; the visible
behaviour is the same, see §8.)

`Replica` itself contains no threading at all: every entry point takes the
current time and every outbound message goes through a sender callback. The
same class is driven by the event loop in production and directly by the unit
tests, which is why the protocol tests need no timing at all.

**Control plane.** `SetLive`, `BeginSet`, `Status`, `DB`, `Log`, `SeqStatus`,
`Views` and `Shutdown` travel over the same TCP port as the protocol messages
but as request/reply frames, and are deliberately *out of band*: they work even
while a replica is disconnected, so the driver can inspect a failed node.

**Disconnection.** "Failed" means the node process keeps running but drops every
inbound and outbound message and stops its timers. On reconnect it resumes as a
backup — it never assumes it is still the leader — and immediately sends a
`SYNC` to everyone.

---

## 3. Wire format and process control

**Framing.** Every connection speaks length-prefixed frames: a `uint32`
little-endian length followed by the payload. The payload's first byte is a
frame tag — `0` protocol envelope, `1` control request, `2` control reply — so
protocol traffic and the control plane share one port without a second listener.

**Codec.** A hand-written `Writer`/`Reader` pair over `std::vector<std::byte>` /
`std::span<const std::byte>`: fixed-width little-endian integers,
length-prefixed strings and vectors, a message-type tag byte. `Reader` is
bounds-checked with a sticky failure flag, refuses absurd length prefixes, and
rejects unknown message tags; `TcpServer` also caps a frame at 16 MB. Every
message type has a round-trip unit test (`test/test_codec.cpp`).

**TCP transport.** One persistent connection per directed peer pair, lazily
connected and reconnected, with a writer thread per destination and a bounded
drop-oldest queue (8192 frames). A send therefore never blocks the state
machine and never reports failure — like a real network it may silently drop.
One reader thread per accepted connection decodes frames and posts envelopes
into the owning node's event queue.

**Child processes.** `ProcessGroup` creates the replicas with `CreateProcessW`
inside a job object carrying `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, so every
child dies when the driver dies for *any* reason — this is the one place the
port improves on the Go version, which had to chase orphaned replicas. Children
are addressed only by handle, never by image name, because sibling course
projects run on the same machine. A `posix_spawn` path behind `#ifndef _WIN32`
keeps the code portable.

---

## 4. Message formats

All messages travel in one `Envelope`; only the fields relevant to the kind are
populated.

| kind | fields | meaning |
|---|---|---|
| `REQUEST` | from, req{client, ts, txn} | client request `<REQUEST, t, τ, c>`; also used when a backup relays to the leader |
| `PREPARE` | from, ballot | `<PREPARE, b>` |
| `ACK` | from, ballot, entries, chk_seq | promise `<ACK, b, AcceptLog>`; entries are `(AcceptNum, AcceptSeq, AcceptVal)` triples, and `chk_seq` is the sender's latest checkpoint (§8.4) |
| `NEW-VIEW` | from, ballot, entries, chk_seq | `<NEW-VIEW, b, AcceptLog>`, one entry per sequence number above `chk_seq` |
| `ACCEPT` | from, ballot, seq, req | `<ACCEPT, b, s, m>` |
| `ACCEPTED` | from, ballot, seq, req | `<ACCEPTED, b, s, m, n>` |
| `COMMIT` | from, ballot, seq, req | `<COMMIT, b, s, m>` |
| `REPLY` | from, ballot, ts, client, result | `<REPLY, b, τ, c, r>`, `r` ∈ {success, failed} |
| `NACK` | from, ballot, high | rejection carrying the higher ballot the sender has promised. Also sent to a *client* (populating `client` instead of `ballot`) by a backup the client addressed directly: `high` is that backup's current view, so the message reads "I am not the leader; the leader of view `high` is". See §5.11 |
| `SYNC` | from, from_seq | catch-up request: "send me committed instances from from_seq" |
| `SYNC-RESP` | from, ballot, entries | the committed instances the peer has, plus its current view |
| `CHECKPOINT` | from, seq, digest | `<CHECKPOINT, n, d>`: the state up to `n` hashes to `d` (§8.1) |
| `STATE-REQUEST` | from, seq | "send me your state; I am behind sequence number `n`" (§8.3) |
| `STATE-RESPONSE` | from, ballot, seq, digest, balances, replies | the whole datastore and last-reply table as of the sender's execution point |

`NACK` and `SYNC`/`SYNC-RESP` are additions to the spec's message set; the
reasons are in §5.3 and §5.5. The three checkpointing messages are the spec's
first bonus part and are never sent unless it is switched on (§8).

---

## 5. Protocol decisions

These are ported unchanged from the Go implementation.

### 5.1 Election timer — spec strategy 2

A replica starts its election timer for the first request it is waiting to
execute — whether the request arrived from the client directly, was relayed by
another node, or arrived inside an `ACCEPT`/`COMMIT`/`NEW-VIEW`. The timer belongs
to that request: duplicate arrivals and completion of other requests leave its
deadline unchanged. When its request finishes, the replica stops the timer and,
if requests remain, starts a fresh timer for the oldest pending arrival. The new
owner starts with zero failed-attempt backoff. State transfer and removal of a
superseded pending request follow the same rule. A disconnected replica stops
its timer; reconnecting starts a fresh wait for its oldest pending request. At
startup no leader exists, so the first request starts a timer and its expiry can
trigger an election.

On expiry, the replica proposes `PREPARE(highestRoundSeen + 1, self)` — unless
it has seen a `PREPARE` in the last `tp` ms, in which case it stands down for
this round and lets the other candidate finish. A leader whose own timer expires
never proposes against itself; it simply restarts the timer.

### 5.2 Prepare acceptance

A replica promises to a `PREPARE` if the ballot is higher than any it has
promised **and** it is not currently defending a live leader. "Defending" means
it has an outstanding request *and* its own election timer has not expired yet.
A prepare received while defending is buffered, and the highest buffered prepare
is answered the moment the timer expires.

An **idle** replica therefore promises immediately. This is what stops a fresh
election from deadlocking when nobody's timer is running because nobody is
holding a request (for example after an `LF` between two transactions).

Once a replica's timer has expired it remains "stalled" while retrying that
request, so retries do not immediately make it defend the unresponsive leader
again. Completion of the timed request clears the stalled state and gives the
next pending request a fresh wait. Following a new view also clears the stalled
state. A leader that promises to a higher ballot steps down.

### 5.3 Duplicate and stale leaders

An `ACCEPT` (or `PREPARE`) whose ballot is lower than the receiver's promised
ballot is answered with a `NACK` carrying that higher ballot. An old leader that
reconnects therefore learns in one round trip that it is no longer the leader,
instead of retransmitting into the void. A replica also adopts the leader of any
higher ballot it sees on any message.

### 5.4 Retransmission

While it is the leader, a replica re-sends, every 200 ms, an `ACCEPT` for every
uncommitted instance above its execution point and a `COMMIT` for every
committed one. This is what lets an instance accepted by only a minority during
a set with no quorum complete once enough replicas reconnect — correct Paxos
behaviour, and exactly what set 6 of `testcases.csv` depends on. The loop is
naturally quiet: once everything is executed there is nothing above the
execution point to resend.

### 5.5 Catch-up — active pull (`SYNC`)

Every replica broadcasts `SYNC(lastExecuted + 1)` to its peers every 500 ms, and
immediately (rate-limited to 100 ms) whenever it notices a gap below a sequence
number it has just heard about, and on reconnect. A peer answers with
`SYNC-RESP` only if it actually holds committed instances at or above the
requested sequence number, so a converged system generates no catch-up traffic
at all. A replica also catches up passively from the `NEW-VIEW` of any leader
elected after it fell behind.

Why pull rather than the alternatives:

* *Purely passive (wait for the next new-view).* Cheapest, but a replica that
  falls behind stays behind for as long as the current leader survives, which in
  this workload can be several test sets, and makes recovery latency unbounded.
* *Leader push (leader tracks each backup's progress).* Fast, but it makes the
  leader stateful about every backup and adds a failure mode when the leader's
  idea of a backup's progress is stale.
* *Active pull (chosen).* The replica that is behind is the one that knows it is
  behind, so no other node keeps state about it, and any peer — not just the
  leader — can answer. It costs four small messages per replica per 500 ms and
  bounds recovery by that period. With five replicas and no checkpointing that
  is a very cheap price for recovery that does not depend on the leader being
  alive or on a view change happening.

Committed values are safe to adopt unconditionally, so `SYNC-RESP` needs no
ballot check; it also carries the responder's current view, so a reconnecting
replica learns who the leader is without waiting for the next `ACCEPT`.

### 5.6 Exactly-once semantics

Every replica keeps a table `client -> (last timestamp, last reply)`, consulted
twice:

* when a `REQUEST` arrives — a request whose timestamp is not newer than the
  stored one is answered by re-sending the stored reply, and is never proposed
  again;
* when an instance is executed — a request whose timestamp is not newer than the
  stored one is executed as a no-op, so the transfer is applied exactly once
  even if the same client request ends up committed at two different sequence
  numbers (which happens when a new leader both recovers a request into its
  new-view and re-proposes it because a pending copy was relayed to it).

Timestamps are per-client and strictly increasing for the whole run.

### 5.7 Timer values (tuned; identical to the Go implementation)

| timer | value | where |
|---|---|---|
| replica tick | 20 ms | `node::Config::tick` |
| election timer `t` | 300 ms + backoff + 0..199 ms jitter | `node::Config::election_timeout` |
| prepare quiet period `tp` | 150 ms | `node::Config::prepare_quiet` |
| leader retransmission | 200 ms | `node::Config::retransmit` |
| catch-up probe | 500 ms | `node::Config::sync_every` |
| promise grace window | 60 ms | `node::kPromiseGrace` |
| client timer | 1 s | `run --client-timeout` |
| client gives up after | 5 transmissions (1 + 4 retries) | `run --client-sends` |
| settle after applying a live-node list | 300 ms | `driver::Options::settle_after_live` |
| convergence wait per set | 20 s cap, 3 stable polls of 150 ms | `driver::Options::converge_timeout` |

The backoff adds `100 ms × min(failed attempts, 8)`, so repeated failed
elections (a set with no quorum) back off instead of flooding the network. The
jitter breaks symmetry when several replicas' timers expire together.

The *promise grace window* is a recovery optimisation, not a safety
requirement: after the (f+1)-th promise arrives the candidate waits up to 60 ms
for the remaining promises before building its new-view. A quorum of three out
of five can legitimately exclude both replicas that hold a value accepted by a
minority, in which case the new leader would fill that sequence number with a
no-op; collecting the extra AcceptLogs makes that much less likely.
Correctness does not depend on it, because a replica still holding an unexecuted
request re-relays it to every new leader (§5.8).

Clients give up after four timeouts and record `no reply` for that transaction,
so a set with no quorum (set 5 of `testcases.csv`, live `[n1, n2]`) terminates
in about five seconds instead of hanging. A stale reply arriving after a client
gave up is matched by timestamp and ignored.

### 5.8 Relaying and re-proposal

A replica that is not the leader relays a request it is holding to the leader it
knows about, and re-relays everything still outstanding on every catch-up tick
and whenever it learns of a new leader. A newly elected leader proposes every
outstanding request that is not already somewhere in its log. Together these are
what make the interdependent sets work: the two transactions of set 5 complete
during set 6, and the last two transactions of set 8 complete during set 9.

### 5.9 `LF` handling

On an `LF` row the driver first waits for every transaction issued so far in the
set to finish (replied or given up), then asks every connected replica whether
it is the leader (falling back to the leader most recently reported to any
client), disconnects that node, and continues with the rest of the set. The node
stays failed until the end of the set; the next set's live-node list decides
whether it comes back. If no leader exists at that moment the row is a no-op and
the driver says so.

### 5.10 Result of a transfer

`success` if the sender's balance is at least the amount at execution time,
otherwise `failed`; no-ops and duplicates change nothing. The total money in the
system is always 100, and the integration test asserts it after every set.

### 5.11 Per-client leader hints

Each of the ten clients keeps its **own** belief about who the leader is, as the
spec requires: it starts at n1, and every message that client receives updates
it from the ballot the message carries — the `REPLY` to its own request, and the
redirect below. A ballot lower than the one a client has already recorded is
ignored, so a replica that has fallen behind cannot send a client back to a
leader that has already been replaced. The only state shared between clients is
the timestamp counter, plus a copy of the last leader seen that the driver
reports and uses as its `LF` fallback (§5.9) but that no client routes by.

When a client's timer expires it stops trusting its hint and broadcasts the
request to all five replicas, which is how it discovers a leader that has died.
A stale hint pointing at a live replica costs nothing — that replica relays the
request (§5.8) and the leader's reply comes straight back — and the backup also
answers the client with a `NACK` carrying its current view, so the client
repairs its hint immediately. A request *relayed* by a peer is not redirected:
the client never addressed that replica, so its hint is not the stale one.

### 5.12 Abandoned requests always end in a reported state

A client gives up on a request after five transmissions (§5.7), but the request
itself does not go away: a replica may still be holding it, and it may still
commit later — that is exactly what sets 5 → 6 and 8 → 9 of `testcases.csv`
depend on. Three things make sure that every request the clients ever issue
ends in an outcome somebody has reported.

* **The client keeps the timestamp.** Giving up puts the request into a
  per-client *abandoned* table keyed by its timestamp instead of forgetting it.
  Every reply the hub receives — whether that client is idle or busy with a
  later request — is matched against the table, and the first reply for an
  abandoned timestamp is recorded as the request's *late outcome*. The match is
  by timestamp, so a late reply is never mistaken for the reply to the request
  the client is waiting on now.
* **A no-op execution is reported too.** When an instance is executed as a
  no-op because the client's last replied timestamp is already *higher* than the
  instance's, the leader answers the client `<REPLY, b, τ, c, superseded>`. That
  is the case that used to be silent: the client had moved on to a newer
  request, the newer request committed at a lower sequence number and executed
  first, and the older one could then never take effect. The reply table is not
  touched by this — it must keep the newest reply — so exactly-once is
  unaffected. A request with the *same* timestamp as the stored reply is a
  duplicate rather than a superseded request, and continues to be answered from
  the reply table, as does any retransmission that reaches a replica.
* **The driver reports both.** Each set's report lists the late outcomes that
  arrived during that set, naming the set the request was issued in (usually an
  earlier one), and after the last set a final report lists any request whose
  outcome is still unknown. Both are *additions* to the report and are printed
  as such: the per-set list comes after every section the set already printed,
  the final report after the whole run, and a set with no late outcome prints
  nothing extra at all. The `N/M replied` line keeps its old meaning: replies
  that arrived before the client gave up.

  A set's late outcomes are **collected once, when that set's report is
  rendered** (§6): the driver takes the batch that has arrived since the last
  report and it becomes part of the rendered text, which is why `printall` can
  replay it and why replaying never consumes a fresh batch. A reply that lands
  *while* the report is being rendered has therefore missed it, and is reported
  by the next set's report, or — if there is no next set — by the `FINAL
  REPORT`. Every late outcome is reported exactly once either way; the run's
  boundary between the two is where the rendering of a report happened to fall,
  which is why the final report exists.

The remaining "unknown" case is a request that was still sitting unexecuted in
some replica's log when the run ended — for example the last transaction of
`demo.csv`, whose set leaves only two connected replicas. The final report names
it instead of leaving it unaccounted for.

One supporting change on the replica: a node that learns who leads the current
view relays everything it is still holding to that leader immediately, instead
of waiting for its next catch-up tick. That is what gets the abandoned request
out of a reconnected node quickly enough to be proposed, and it only ever brings
forward a relay that §5.8 was going to do anyway.

Both halves are tested deterministically in `test/test_abandoned.cpp`. The
superseded case cannot be produced by either CSV file, so it is built with the
in-memory transport's hold-back hook (`MemNet::set_hook` / `MemNet::inject`):
the test mutes the leader, lets the client abandon a request, disconnects the
leader, holds back the `ACCEPTED` messages for the sequence number that carries
the *newer* request until the reconnected node has relayed the older one, then
releases them so that the two commit in the opposite order to their timestamps.

---

## 6. The print functions

* **`PrintDB`** — the datastore (client → balance) of every replica, with the
  total, and a `*` marking replicas that are currently disconnected. Because
  disconnected replicas are shown too, you can see directly how far behind a
  node is.
* **`PrintLog <node>`** — one line per sequence number in that replica's Paxos
  log: sequence number, the ballot the value was accepted under, the A/C/E
  status, the execution result, and the client request (client, timestamp,
  transaction) or `no-op`. The header gives the replica's view, leader flag,
  execution point and pending count.
* **`PrintStatus <seq>`** — the status of that sequence number at each of the
  five replicas: `A` accepted, `C` committed, `E` executed, `X` no status.
  `printstatus all` prints the same as a table covering every sequence number
  any replica has heard of, which is what `--auto` dumps.
* **`PrintView`** — every `NEW-VIEW` message. Each replica records the new-views
  it sent or accepted, tagged with the test set during which it was exchanged;
  the driver queries all five replicas, merges by ballot (so a new-view survives
  the failure of the leader that sent it) and prints them in ballot order with
  the full AcceptLog. The new-views of the current set are listed first with
  their count, followed by the earlier ones and the total since startup. The
  startup election counts as a new-view (with an empty AcceptLog).

* **`PrintDB --all`** — the same, but every key rather than just A..J, which is
  how the SmallBank accounts the benchmark writes are inspected (§9).
* **`PrintCheckpoints`** — what each replica holds: the checkpoint in force
  (sequence number, abbreviated digest, the set it was taken in, and whether the
  replica made, verified, adopted or state-transferred it) and the earlier ones
  it has since discarded. See §8.

After each set, `--auto` dumps PrintDB, PrintView, PrintStatus-all and PrintLog
for all five nodes, in that order, preceded by the per-transaction results with
latency and send count and by the reply-count/throughput line, and followed by
the late outcomes if there are any (§5.12). `PrintCheckpoints` joins that dump,
after PrintDB, only when `--checkpoint-period` was given; the command itself is
always available at the prompt.

### One rendering, and what each mode prints of it

A set's report is **rendered when the set completes** — in every mode, including
at the interactive prompt — into an ordered list of `(section, text)` pairs:
results, PrintDB, PrintCheckpoints (only if checkpointing was asked for),
PrintView, PrintStatus-all, PrintLog for each node, late outcomes. Rendering
happens at the moment `--auto` prints, and nothing is rendered twice. What a
mode *prints* is a selection from that list:

| mode | prints |
|---|---|
| `--auto` | the whole report |
| `--auto --summary` | the results, PrintDB and the late outcomes |
| the prompt | the results and the late outcomes — the answer to `next` |
| `printall` | the whole report again, verbatim |

**`printall`** prints the stored report of the most recently completed set,
character for character: it is a *replay* of what was rendered when that set
finished, never a fresh query. It is therefore the very block `--auto` printed
for that set — the same numbers, the same log entries, the same late outcomes,
the same `*` disconnection marks — however far the deployment has moved on
since. Before any set has completed it says so in one line.

The individual print commands (`printdb`, `printlog`, `printstatus`,
`printview`, `printcheckpoints`, `state`) are the opposite: they query the live
system and show it as it is *now*. So after a `bench`, which reconnects every
replica and drives new operations through the same log, `printall` and `printdb`
legitimately disagree — the replay describes the set, the command describes the
cluster.

**`--auto --summary`** takes the same rendered report and prints three of its
sections: the transaction results with the reply-count line, PrintDB, and the
late outcomes (§5.12) — no PrintStatus, PrintView, PrintLog or PrintCheckpoints.
The set header and the final report are not per-set sections and stay. Because
it selects sections rather than rendering a second time, the results and the
datastore come out identical to the full run's, and a `printall` at the prompt
still has every section to hand. Without `--auto` the flag does nothing: at the
prompt a section is printed because it was asked for.

`test/test_report.cpp` holds all of this down from the outside: that `printall`
reproduces the block a real `--auto` run printed byte for byte, that a `bench`
between the set and the replay changes nothing in it while the same print
function asked live answers differently, and that `--summary` prints exactly the
selected sections of the rendered report, unchanged.

---

## 7. Measured results

Produced with the real binary, GCC 16.2.0 (MinGW-W64 x86_64-ucrt-posix-seh),
Release build, on the development machine.

### `paxosbank_cpp run --tests tests/testcases.csv --auto`

Balances are what every *connected* replica reports at the end of the set.

| set | live | replied | new-views | datastore at the end of the set |
|---|---|---|---|---|
| 1 | all | 5/5 | 1 | `A=7 B=6 C=9 D=11 E=14 F=8 G=12 H=8 I=12 J=13` |
| 2 | n1..n4 | 2/2 | 0 | `A=7 B=4 C=13 D=11 E=14 F=8 G=12 H=8 I=14 J=9` (n5 is behind, catches up in set 3) |
| 3 | n1,n3,n5 (exactly a quorum) | 2/2 | 0 | `A=9 B=1 C=11 D=11 E=14 F=11 G=12 H=8 I=14 J=9` |
| 4 | n1,n2,n3,n5 | 2/2 | 0 | `A=6 B=1 C=11 D=11 E=14 F=11 G=12 H=11 I=14 J=9` — `(B,F,3)` **failed**, B has 1 |
| 5 | n1,n2 | **0/2** (≈5.1 s) | 0 | unchanged: no quorum, nothing commits, both clients give up |
| 6 | all, one LF | 3/3 | **2** | `A=2 B=6 C=10 D=11 E=12 F=13 G=12 H=11 I=12 J=11` — the two set-5 transactions complete here |
| 7 | all | 3/3 | 0 | `A=6 B=6 C=10 D=11 E=12 F=11 G=11 H=12 I=12 J=9` |
| 8 | n1,n2,n3, LF after four | 4/6 | 1 | `A=9 B=8 C=8 D=13 E=9 F=11 G=9 H=14 I=10 J=9` — the last two cannot commit, only two nodes left |
| 9 | all, two LFs | 4/4 | **3** | `A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9` — the two set-8 transactions complete here |
| 10 | all | **50/50**, avg latency **1 ms**, ≈6600 txn/s | 0 | unchanged: fifty transactions whose net effect on every client is zero |

Final state after set 10, identical on all five replicas, total 100:

```
n1  A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9  (total=100)
n2  A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9  (total=100)
n3  A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9  (total=100)
n4  A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9  (total=100)
n5  A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9  (total=100)
```

This is exactly the table in the Go README §6 and the balance maps in the Go
integration test.

### `paxosbank_cpp run --tests tests/demo.csv --auto`

Final state `A..H = 10, I = 9, J = 11`: set 4 contains two `LF` rows and starts
with four connected nodes, so its last transaction `(J, I, 1)` is left with only
two connected replicas and cannot commit. Per set: 2/2, 2/2, 2/2, 3/4 replied,
with the leader failed once in set 3 and twice in set 4.

### Timing

| run | wall time |
|---|---|
| `testcases.csv --auto` | 22.1 s, 22.1 s, 24.0 s across three runs |
| `demo.csv --auto` | 11.3 s, 12.9 s |
| `ctest` (all six suites) | 24.9 s |

Almost all of it is the deliberate client give-up delay in sets 5 and 8 and the
leader-election latency after each `LF`. This matches the Go implementation
(about 25 s and about 12 s) as expected: the port keeps the same timer values,
and the run time is dominated by timeouts, not by execution speed.

---

---

## 8. Checkpointing (spec bonus 1)

Without checkpointing a promise carries a replica's whole accepted log and a
new-view carries one entry per sequence number from 1, so both grow with the
number of instances, and a replica that falls behind has to be handed every
instance it missed. The spec's first bonus part fixes both, and it is
implemented here.

### 8.1 Taking a checkpoint

Checkpointing is an optional feature, so it is **off unless it is asked for**:
`--checkpoint-period` defaults to 0, and zero or less disables it altogether
(§8.6). Given a positive period, after every `--checkpoint-period` executed
requests (the spec's number is 100; the tests use 2 and 3) the **leader** takes
the sequence number `n` of the last request whose execution is reflected in its
state, hashes that state into a digest `d`, and sends `<CHECKPOINT, n, d>` to
every replica. Precisely: the leader checkpoints as soon as its execution point
has advanced a whole period past its last checkpoint, which is the same thing as
"after every 100 committed requests" except that it also copes with several
instances becoming executable at once.

The digest is the SHA-256 of a canonical encoding of the *whole* replicated
state, not just the balances:

```
bal <key>=<amount>            one line per datastore key, in key order
rep <client>=<ts>:<result>    one line per client in the last-reply table
```

Both halves matter. The datastore is the state the spec names, and the
per-client last-reply table is what makes execution exactly-once (§5.6): two
replicas whose reply tables disagree would answer a retransmitted request
differently, so a checkpoint that did not cover it would certify a state that is
not really the same. Both maps are `std::map`, so iterating them already
produces the sorted order the encoding needs.

SHA-256 is written out in `src/common/sha256.cpp` (about a hundred lines of
FIPS 180-4 arithmetic) rather than pulled in as a dependency: the only thing the
project hashes is this state, and the digest only has to be identical on every
replica. It is checked against the published test vectors in the test suite. It
is not a security boundary — the digests are compared between cooperating
replicas to detect divergence, not to resist an adversary — so no constant-time
property is claimed.

### 8.2 Receiving one

A replica that receives `<CHECKPOINT, n, d>` does one of three things.

| its execution point | what it does |
|---|---|
| exactly `n` | recomputes its own digest and compares. Equal: install the checkpoint (`verified`). Different: log the mismatch and ask for a state transfer, because one of the two states is wrong and the leader's is the one the quorum agreed on |
| beyond `n` | installs the checkpoint without verifying (`adopted`): the state as it was at `n` cannot be recomputed any more, and every instance the checkpoint covers is executed here as well |
| before `n` | it fell behind, or was disconnected: it fetches the state instead of the log (§8.3) |

Because the leader sends the `COMMIT` for an instance before the `CHECKPOINT`
that covers it, and the transport delivers in order, the ordinary case is the
first one: every connected backup verifies the digest against a state it
computed itself.

**Installing** a checkpoint at `n` is what makes it worth having: the replica
discards every log entry at or below `n`, with the accepted/committed/executed
bookkeeping that goes with it, trims the recorded new-view messages and the
promise material it is holding to the entries above `n`, and drops the
checkpoint it held before. Nothing at or below `n` can be resurrected
afterwards: `ACCEPT`, `COMMIT`, `SYNC-RESP` and new-view entries for those
sequence numbers are ignored, since the state already contains them. What
survives is a compact record — sequence number, digest, the set it was taken in
and how it was obtained — so that `PrintLog` can still say
`checkpointed through n`, `PrintStatus` can still report those sequence numbers
as executed, and `PrintCheckpoints` can show the history.

### 8.3 State transfer

A replica that is behind a checkpoint sends `<STATE-REQUEST, n>` to whoever told
it about the checkpoint, and re-broadcasts it on its catch-up tick until it is
answered, so that a state transfer still completes if that node dies. Any
replica whose execution point is at least `n` answers with
`<STATE-RESPONSE, seq, d, balances, replies>` carrying its *whole* state — every
datastore key and the last-reply table — as of its own execution point. The
requester installs it, sets its execution point to `seq`, drops anything it was
waiting on that the transferred reply table already answers, records the
checkpoint, and carries on from `seq + 1`. Sending the state rather than only the
digest is what the spec suggests for a system this size.

The catch-up path of §5.5 feeds into this: a replica that asks for committed
instances from a sequence number a checkpoint has covered is answered with the
checkpoint instead of a `SYNC-RESP`, because those instances no longer exist
anywhere. That is the "passively wait for a checkpoint message" alternative the
spec mentions, reached from the active-pull mechanism that was already there.

### 8.4 Elections above the checkpoint

A promise now carries the sender's latest checkpoint sequence number next to its
`AcceptLog` — which, having been trimmed, holds nothing at or below it. A new
leader takes the **highest** checkpoint in its promise quorum, builds the
new-view for the sequence numbers above that one only, and puts the same number
in the `NEW-VIEW` message. If the leader itself is behind that checkpoint it
fetches the state before it can execute anything; so does a backup that receives
a new-view built above a checkpoint it does not have. This is exactly the spec's
rule, and it is what stops a new leader from having to re-propose the whole
history.

### 8.5 What it costs, and what it does not change

With checkpointing off — the default — not a single `CHECKPOINT`,
`STATE-REQUEST` or `STATE-RESPONSE` message is sent, `PrintLog` prints no
`checkpointed through` line, `--auto` prints no `PrintCheckpoints` section, and
every result in §7 is produced by exactly the code paths that produced it before
this feature existed. A promise carries the replica's whole accepted log and a
new-view still starts at sequence number 1.

Measured on the same file with
`paxosbank_cpp run --tests tests\testcases.csv --auto --checkpoint-period 3`,
all five replicas being real processes:

| | default (off) | `--checkpoint-period 3` |
|---|---|---|
| checkpoints taken, per replica | 0 | 26, the last at `n=78` |
| largest `AcceptLog` in a `NEW-VIEW` | 28 entries | 1 entry |
| instances in `PrintLog n1` at the end | 79 | 1, plus `checkpointed through 78` |
| final balances | `A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9` | the same |

The new-views are that much smaller because the highest checkpoint in the
promise quorum is never more than a period behind the execution point, so a new
leader only ever has to re-propose the handful of instances above it instead of
the whole history — which is the point of the exercise. The price is the
checkpoint traffic itself (one broadcast per period) and a state transfer,
rather than a log replay, for a replica that comes back after missing more than
a period.

`test/test_checkpoint.cpp` covers both halves: the replica's own rules (the
digest, the leader's discarding, the mismatch path, the state transfer, the
serving side, and a new-view built above the quorum's highest checkpoint) driven
directly against a `Replica`, and the cluster's behaviour driven through the real
driver — checkpoints agreeing across all five replicas, a disconnected replica
catching up by state transfer rather than by log entries, a new view after a
checkpoint starting above it, and the whole of `testcases.csv` with a period of
3 producing the same final balances.

### 8.6 Off by default, and how that is kept true

An optional feature must not change what the required run prints, so the default
run of either CSV file prints exactly the sections it printed before any of this
was written. `--checkpoint-period 0` (the default) and any negative value turn
checkpointing off in `run` and `node` alike; the driver passes the flag on to the
replicas only when it was given. `--auto` prints the `PrintCheckpoints` section
only when a period was actually asked for, while the `printcheckpoints` command
stays available at the prompt either way, since it is a print function rather
than a feature.

That property is enforced by the baseline test described under §1: it runs both
supplied files through the in-process driver with every optional feature left at
its default and compares the report's shape against `tests/baseline`, accepting
only the two sections §5.12 appends and only where they are appended.

---

## 9. The SmallBank benchmark (spec bonus 2)

The second bonus part is a standard benchmark to measure the system with.
SmallBank models a bank whose customers each have a *checking* and a *savings*
balance, and whose workload is six short transactions over a skewed set of
accounts, so that a few hot accounts take most of the traffic.

```powershell
# five replicas, 1000 operations, 100 accounts of which 10 are hot
.\build\paxosbank_cpp.exe bench

.\build\paxosbank_cpp.exe bench --ops 2000 --accounts 200 --hot 20 --skew 0.95 `
                                --concurrency 10 --initial 1000 --seed 7 --printdb
```

The same benchmark is available from the interactive prompt of `run`, against
the cluster the test sets have left behind:

```
paxos> bench ops=500 accounts=50 hot=5 skew=0.9 conc=10
```

### 9.1 The workload

| transaction | share | effect |
|---|---|---|
| `Amalgamate(a, b)` | 15 % | moves everything account `a` holds into `b`'s checking balance |
| `Balance(a)` | 15 % | reads `a`'s checking + savings |
| `DepositChecking(a, x)` | 15 % | pays `x` into `a`'s checking balance |
| `TransactSavings(a, ±x)` | 15 % | pays into or withdraws from `a`'s savings; a withdrawal that would overdraw it is refused |
| `WriteCheck(a, x)` | 15 % | pays `x` out of `a`'s checking balance, if the account as a whole covers it |
| `SendPayment(a, b, x)` | 25 % | moves `x` from `a`'s checking balance to `b`'s, if `a` has it |

Every account pick is skewed: a `--skew` share of them (0.9 by default) lands in
the hot set, the rest are spread over the remaining accounts. The `--accounts`,
`--hot`, `--skew`, `--ops` and `--concurrency` knobs are the benchmark's
parameters; `--seed` makes a run repeatable.

`--concurrency` is how many of the ten clients submit in parallel. It cannot
exceed ten, because a SmallBank transaction still has to be *issued by a client*:
the timestamps that make execution exactly-once (§5.6) are per client, and each
client is closed-loop, so ten is the concurrency the system is specified for.

### 9.2 How it fits on top of the existing system

* **Same consensus path.** A SmallBank transaction is an ordinary `msg::Txn`
  with an `op` set, carried in an ordinary `REQUEST`, given a sequence number by
  the leader and executed from the log like a transfer. Nothing about Paxos, the
  election rules, the reply table or checkpointing changes.
* **Same datastore, different keys.** The state lives in the key-value store the
  spec asks `PrintDB` to show, under `<account>:checking` and
  `<account>:savings`. `PrintDB` therefore keeps showing the ten clients A..J and
  nothing else, unless you ask for `printdb --all` (or `bench --printdb`). The
  CSV transaction path is untouched: the two workloads share a log but not a key.
* **`Balance` is a read, and the leader answers it alone.** It takes no sequence
  number, is never proposed, never enters the reply table and never starts an
  election timer; the leader answers from its own state and the reply carries the
  value. That is safe here because the leader executes every committed instance
  in order, so its own state is the most recent committed state it could serve;
  the reply is not linearizable against a concurrent write that has committed
  elsewhere but not yet reached it, which is the usual trade a leader read makes.
  A backup that is handed a `Balance` relays it to the leader as it would any
  request.
* **Money is conserved, so the run can be checked.** SmallBank's deposits and
  withdrawals move money in and out of the bank, which would make the total
  meaningless. They are modelled as transfers to and from a reserve key
  (`bank:reserve`) standing for the world outside, so that every SmallBank key
  taken together always sums to zero — the invariant the conservation test
  asserts after a run, exactly as the ten clients always sum to 100. `WriteCheck`
  refuses a cheque the account cannot cover rather than charging the classic
  overdraft penalty, for the same reason; the refusal is counted as an abort.
* **Funding is part of the run, not of the measurement.** Before measuring, the
  benchmark deposits `--initial` into every account's checking and savings
  balance through consensus, so the measured operations run against a system with
  real state. Those operations are not counted.

The benchmark waits for the replicas to converge before it reports, so
`bench --printdb` describes a settled system — and its `(total=…)` line is the
conservation check in the open: the ten clients still hold 100 between them, and
every SmallBank key including the reserve still sums to zero.

**Concurrency without threads.** The Go version gave each concurrent submitter a
goroutine pulling from a shared work queue. Keeping CONVENTIONS.md's
single-threaded design, the C++ benchmark instead deals the operations round
robin to `--concurrency` of the ten client records and submits them all: the hub
only starts a client's next request once the previous one has been answered, so
exactly `--concurrency` requests are in flight at any moment, which is the
property that matters. The difference is that a slow client is not helped out by
a fast one, so the wall clock is set by the slowest of the ten rather than by the
last operation of a shared queue.

### 9.3 Timing it

Every latency here is a fraction of a millisecond, which is below the resolution
of the clock Windows programs usually get: the system timer period is 15.6 ms by
default, and 0.5–1 ms only while some process on the machine has raised the
resolution, so an interval shorter than one tick measures as exactly zero.

On MinGW `std::chrono::steady_clock` is backed by `QueryPerformanceCounter`,
whose tick is well under a microsecond, so the per-request latency in the client
hub, the benchmark's wall clock and the per-set wall clock the driver prints all
resolve a single Paxos round without any extra machinery — this is one place
where the C++ port needs less code than the Go original, which had to reach for
`kernel32.dll` directly because the Go runtime reads the coarser interrupt-time
page instead.

`test/test_clock.cpp` pins the two properties that make that true, so they cannot
regress silently: the clock resolves an interval far below the system timer
period — it measured 18 µs on the development machine, against a 100 µs bound —
and its tick-to-duration conversion is right, checked against a 50 ms sleep. The
in-process benchmark test then asserts a positive mean, median, p99 *and* wall
clock, which is exactly what a coarse clock would fail.

Timers, timeouts and deadlines are a separate question and are unaffected: at
20 ms and above the granularity of the event loop's `wait_until` is not in doubt.

### 9.4 Measured

Five replica processes on loopback, Windows 11 / GCC 16.2 on the development
machine (shared with other work), 2000 operations over 100 accounts of which 10
are hot, at skew 0.9, each account funded with 1000 in checking and 1000 in
savings:

| `--concurrency` | wall | throughput | mean | median | p99 | abort rate |
|---|---|---|---|---|---|---|
| 10 | 0.58 s | 2757 committed ops/s | 2.85 ms | 2.85 ms | 5.67 ms | 20.4 % |
| 1 | 1.34 s | 1192 committed ops/s | 0.66 ms | 0.67 ms | 1.29 ms | 20.3 % |

```
-- SmallBank benchmark --
  100 accounts (10 hot), skew 0.90, 2000 operations, 10 client threads
  mix: amalgamate=300 balance=312 deposit=293 payment=511 savings=291 writecheck=293
  hot-set share of operations: 89.3% (asked for 90.0%)
  wall 0.58s, throughput 2756.7 committed ops/s
  latency mean 2.85 ms, median 2.85 ms, p99 5.67 ms
  committed 1591, aborted 409, no reply 0, abort rate 20.4%
```

Ten closed-loop clients get about 2.3× the throughput of one at about 4× the
latency, which is what pipelining a single leader through one log looks like: the
leader proposes out of order and batches nothing, so extra clients fill the round
trip rather than shortening it. The abort rate of about 20 % is the workload's
own: with 90 % of the picks landing on ten accounts, `SendPayment` and
`WriteCheck` regularly find the account short. No operation went unanswered in
any run, so the abort rate is entirely genuine aborts rather than lost requests.

`test/test_smallbank.cpp` covers the state effect of every transaction type and
the conservation invariant, the leader read that skips consensus (and the backup
that relays it), the generator's mix and hot-set fraction at two skews, the
argument parser, and a short benchmark through the real consensus path that
checks money is conserved and the ten banking clients are untouched.

## 10. Where the C++ version deliberately differs from the Go version

Nothing in the protocol differs. The differences are structural, and each is
either required by CONVENTIONS.md or an improvement that cannot change
behaviour:

1. **Single-threaded event loops instead of mutex-guarded state machines.** The
   Go replica took a mutex on every inbound message and every 20 ms tick; the
   C++ replica posts both into one queue drained by one thread. The ordering
   guarantees are the same (one writer at a time, messages processed in arrival
   order) and the tick period is unchanged, so the protocol behaves identically.
   The reason for the change is that MinGW has no ThreadSanitizer, so the port
   removes shared mutable state instead of trying to test for races in it.
2. **Ten client state records in one loop instead of ten goroutines.** Each
   client still has its own timer, its own leader hint and its own closed-loop
   queue, and clients of different letters still progress independently. The one
   visible consequence is that timestamps are now handed out in submission order
   rather than in whichever order ten goroutines happened to reach the counter;
   the spec only requires them to be per-client and strictly increasing.
3. **A hand-written binary codec instead of `net/rpc` + `gob`.** Same message
   set, same semantics; the frame format is documented in §3 and every type has
   a round-trip test. The control plane is a request/reply frame on the same
   port instead of a second `net/rpc` service.
4. **A Windows job object owns the replicas.** The Go driver killed its children
   explicitly, which left orphans if the driver itself was killed. Here
   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` makes the OS guarantee it.
5. **Different ports** (9301–9305 / 9300 instead of 9001–9005 / 9000), so the Go
   and C++ implementations can run side by side.
6. **`Replica` is separated from `Node`.** The state machine has no threading
   and no clock of its own, which is what lets the protocol unit tests drive it
   deterministically without any sleeping.
7. **Convergence-wait message text.** The Go version printed a Go `Duration`
   (`20s`); the C++ version prints `20000 ms`. Cosmetic.

---

## 11. Known limitations

* **Bonus parts are not implemented**, matching the Go version: there is no
  checkpointing and no SmallBank benchmark. Without checkpointing, the
  `AcceptLog` in a promise is the replica's whole accepted log and a new-view
  carries one entry per sequence number from 1; that is what the spec describes,
  but both grow linearly with the number of instances.
* **Exactly-once versus abandoned requests.** A request a client gave up on can
  still commit later (that is the point of sets 5→6 and 8→9). If the same client
  were to issue a *newer* request that commits *before* the abandoned one, the
  abandoned one would then be executed as a no-op, because its timestamp is
  older than the last reply recorded for that client. This follows directly from
  the spec's exactly-once rule and does not arise in the supplied test files.
* **No sanitizers.** MinGW provides neither ASan nor TSan, so the port relies on
  the single-threaded design, `-Wconversion`-clean code, `_GLIBCXX_ASSERTIONS`
  in Debug builds and bounds-checked decoding instead. The equivalent Go code
  was verified race-clean with `go test -race -count=3`, and the protocol logic
  here is a line-by-line port of it.
* The driver waits for the connected replicas to converge (same execution point
  and same datastore, stable for three polls) before reporting a set, so the
  print functions always describe a settled system.

---

## 12. Third-party code and licences

* `third_party/doctest` — **doctest 2.4.12**, MIT licence, © Viktor Kirilov.
  Used only by the test binary; the shipped `paxosbank_cpp.exe` does not link
  it. The licence text is kept at `third_party/doctest/LICENSE.txt`.

Nothing else. Networking, serialization, threading, timers and process control
are written by hand on the C++ standard library and the Win32/POSIX APIs. No
Boost, no gRPC, no protobuf.

---

## 13. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. All
design decisions recorded above were reviewed and are explainable by the author.
No other person's code was consulted, and no existing Paxos implementation was
copied. The protocol follows the course lecture notes, the project specification
in `docs/spec.txt`, and Lamport's *Paxos Made Simple*. The behavioural reference
for this port is the author's own Go implementation of the same project.

These are study materials (the course ran in Fall 2025), not submissions.
