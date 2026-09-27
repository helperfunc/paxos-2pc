# CSE 535 Project 1 — Stable-Leader Paxos Banking Application

A Multi-Paxos ("stable leader") replicated banking service in Go, with five
replicas (2f + 1, f = 2) and ten clients A..J that each start with 10 units and
submit transfer transactions `(sender, receiver, amount)`.

Standard library only — no third-party dependencies.

---

## 1. Build and run (Windows)

Go 1.25 is assumed to be on `PATH` (on the development machine it lives at
`C:\Users\huixu3\tools\go\bin\go.exe`).

The race detector additionally needs a C compiler, because it is built through
cgo. On the development machine that is MinGW-w64 GCC at
`C:\Users\huixu3\tools\mingw64\bin\gcc.exe`; put both directories on `PATH`
before running any `-race` command:

```powershell
$env:PATH = "C:\Users\huixu3\tools\go\bin;C:\Users\huixu3\tools\mingw64\bin;$env:PATH"
```

The exact toolchain the results below were produced with is Go 1.25.1
(windows/amd64) and GCC 16.2.0 (MinGW-W64 x86_64-ucrt-posix-seh).

```powershell
cd C:\Users\huixu3\code\distributed_systems\project1
go build -o bin\paxosbank.exe .\cmd\bank
```

### Run the supplied test files

```powershell
# interactive: prompts before each set, and lets you call the print functions
.\bin\paxosbank.exe run --tests tests\testcases.csv

# non-interactive: runs every set back to back and dumps all four print
# functions after each set
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto
.\bin\paxosbank.exe run --tests tests\demo.csv      --auto

# only some sets
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto --sets 1,2,3

# the short report: the transactions and the datastore of each set, nothing
# else (§5); it does nothing without --auto
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto --summary

# checkpointing is off unless a period is given (§6)
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto --checkpoint-period 3

# the SmallBank benchmark, against five freshly started replicas (§7)
.\bin\paxosbank.exe bench --ops 1000 --accounts 100 --hot 10 --skew 0.9

# full protocol trace
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto --verbose
```

`run` spawns the five replicas as child processes and kills them on exit,
including on Ctrl+C.

### Interactive commands

```
next              run the next set of transactions
skip              skip the next set without running it
printdb           print the datastore of every node          (PrintDB)
printlog <node>   print a node's log, e.g. "printlog n1"     (PrintLog)
printstatus <s>   status of sequence number s at every node  (PrintStatus)
printstatus all   status of every sequence number
printview         the new-view messages exchanged            (PrintView)
printcheckpoints  the checkpoints every node holds           (§6)
printdb --all     the datastore including the SmallBank keys
printall          replay the report of the last completed set, exactly as
                  --auto printed it                          (§5)
bench [k=v ...]   run the SmallBank benchmark                (§7)
state             compact per-node status table
help              show the command list
quit              stop the run and shut the nodes down
```

### Starting nodes by hand (multi-machine demo)

The driver just runs the binary with the flags below, so the same nodes can be
started manually in five terminals (replace the loopback addresses with real
host addresses to run across machines):

```powershell
.\bin\paxosbank.exe node --id n1 --listen 127.0.0.1:9001 `
  --peers n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003,n4=127.0.0.1:9004,n5=127.0.0.1:9005 `
  --client 127.0.0.1:9000
```

Ports: replicas use `127.0.0.1:9001..9005`, the client process listens on
`127.0.0.1:9000`. Everything binds to loopback only. Use `--base-port` and
`--client-port` on `run` to move them.

### Tests

```powershell
go vet ./...
gofmt -l .          # must print nothing
go test ./...
$env:CGO_ENABLED = 1
go test -race -count=3 ./...
```

The suite is race-clean: `CGO_ENABLED=1 go test -race -count=3 ./...` reports
no data race, and that includes the two driver integration tests (which run the
whole of `demo.csv` and `testcases.csv` against five in-process replicas) and
`TestProcessClusterSmoke`, which builds the binary and drives five real child
processes over TCP. The real binary was checked the same way:

```powershell
go build -race -o bin\paxosbank.exe .\cmd\bank
.\bin\paxosbank.exe run --tests tests\testcases.csv --auto
```

`TestDefaultRunMatchesBaselineTestcases` and `TestDefaultRunMatchesBaselineDemo`
additionally check that the default `--auto` report still has the shape it had
before the bonus features were written, against the saved outputs in
`tests/baseline` (§6.6).

That run produced no race report on stderr — from the driver or from any of the
five race-instrumented child replicas — and the balances of every set matched
the table in §8. A race build is roughly 50 % slower end to end (about 38 s
against about 25 s), which is the expected instrumentation overhead.

---

## 2. Architecture

Single module `paxosbank`, single binary built from `cmd/bank` with two
subcommands. The binary is always built as `paxosbank.exe` (never plain
`bank.exe`), so that it cannot be confused with — or cleaned up by name
together with — the binaries of the other course projects.

| package | role |
|---|---|
| `internal/msg` | wire types: `Ballot`, `Txn`, `Request`, `LogEntry`, `Envelope`, and the control-plane snapshot types |
| `internal/transport` | `Transport` interface with two implementations: `RPC` (net/rpc + encoding/gob over TCP) and `Mem` (in-process channels, used by the tests) |
| `internal/node` | the replica: Paxos state machine, banking state machine, and the `Ctrl` control-plane service |
| `internal/client` | the ten clients: one goroutine and one timer each, closed-loop |
| `internal/hrtime` | monotonic clock with sub-microsecond resolution, used for every measured interval (§7.3) |
| `internal/testcase` | CSV parser |
| `internal/driver` | set orchestration, the interactive prompt, process spawning, and the aggregated print functions |

**Concurrency model.** A replica is a mutex-guarded state machine. Every
inbound message (delivered on a transport goroutine) and every timer expiry
(delivered on the replica's 20 ms tick goroutine) takes `n.mu`, mutates the
state and pushes outbound messages into the transport. Both transports are
non-blocking on send — the RPC transport has a bounded queue and a writer
goroutine per destination — so a replica can send while holding its lock
without any risk of deadlock, and there is exactly one writer of replica state
at a time.

**Control plane.** `Ctrl.SetLive`, `Ctrl.Status`, `Ctrl.BeginSet`, `Ctrl.Log`,
`Ctrl.DB`, `Ctrl.SeqStatus`, `Ctrl.Views` and `Ctrl.Shutdown` are exposed on the
same TCP port as the protocol messages but are deliberately *out of band*: they
work even while a replica is disconnected, so the driver can inspect a failed
node. Simulated disconnection and `LF` stop protocol participation, but
`PrintDB`, `PrintLog` and `PrintStatus` still read the node's retained state.
`PrintDB` uses the node's actual status and balances for its offline marker;
a failed status query is reported as an error, not as an offline node.

The driver checks setup, disconnect and reconnect control replies before
submitting more transactions. A failed control call stops an automatic run
with a nonzero exit status. At the prompt it reports the error and keeps
queries available; `next` retries the failed setup or resumes at the failed
`LF`, without resubmitting earlier transactions. An `LF` retry keeps the same
target even if its first control reply was lost. Finish or `skip` an unfinished
set before running `bench`, which reconnects every node.

**Disconnection.** "Failed" means the node process keeps running but drops
every inbound and outbound message and stops its timers. On reconnect it
resumes as a backup — it never assumes it is still the leader — and immediately
sends a `SYNC` to everyone.

---

## 3. Message formats

All messages travel in one `msg.Envelope`; only the fields relevant to the kind
are populated.

| kind | fields | meaning |
|---|---|---|
| `REQUEST` | From, Req{Client, TS, Txn} | client request `<REQUEST, t, τ, c>`; also used when a backup relays to the leader |
| `PREPARE` | From, Ballot | `<PREPARE, b>` |
| `ACK` | From, Ballot, Entries, ChkSeq | promise `<ACK, b, AcceptLog>`; `Entries` is the set of `(AcceptNum, AcceptSeq, AcceptVal)` triples, and `ChkSeq` is the sender's latest checkpoint (§6.4) |
| `NEW-VIEW` | From, Ballot, Entries, ChkSeq | `<NEW-VIEW, b, AcceptLog>`, one accept entry per sequence number above `ChkSeq` |
| `ACCEPT` | From, Ballot, Seq, Req | `<ACCEPT, b, s, m>` |
| `ACCEPTED` | From, Ballot, Seq, Req | `<ACCEPTED, b, s, m, n>` |
| `COMMIT` | From, Ballot, Seq, Req | `<COMMIT, b, s, m>` |
| `REPLY` | From, Ballot, TS, Client, Result | `<REPLY, b, τ, c, r>`, `r` ∈ {success, failed, superseded}. `superseded` is sent when the instance holding that request is executed as a no-op because the client has already been answered for a newer timestamp — see §4.12 |
| `NACK` | From, Ballot, High | rejection carrying the higher ballot the sender has promised. Also sent to a *client* (populating `Client` instead of `Ballot`), by a backup that the client addressed directly: `High` is that backup's current view, so the message reads "I am not the leader; the leader of view `High` is". See §4.11 |
| `SYNC` | From, FromSeq | catch-up request: "send me committed instances from FromSeq" |
| `SYNC-RESP` | From, Ballot, Entries | the committed instances the peer has, plus its current view |
| `CHECKPOINT` | From, Seq, Digest | `<CHECKPOINT, n, d>`: the state up to sequence number `n` hashes to `d`. See §6 |
| `STATE-REQUEST` | From, Seq | "send me the state up to `n`", because the log for it has been checkpointed away |
| `STATE-RESPONSE` | From, Ballot, Seq, Digest, Balances, Replies, Floors | the whole state - datastore and reply table (latest and unacknowledged older replies, plus each client's acknowledged floor) - as of the sender's execution point |

`NACK` and `SYNC`/`SYNC-RESP` are additions to the spec's message set; the
reasons are in §4.3 and §4.5. `CHECKPOINT` is the spec's own bonus message;
`STATE-REQUEST`/`STATE-RESPONSE` carry the state transfer it implies (§6.3).

---

## 4. Protocol decisions

### 4.1 Election timer — spec strategy 2

A replica starts its election timer when it is holding a client request it has
not yet executed — whether the request arrived from the client directly, was
relayed by another node, arrived in a client broadcast, or arrived inside an
`ACCEPT`/`COMMIT`/`NEW-VIEW`. The timer belongs to that request: later arrivals,
duplicates, and completion of unrelated requests do not extend its deadline.
When the timed request finishes, the oldest remaining request receives a fresh
timeout with cleared retry backoff. It stops the timer when nothing is outstanding.
At startup no leader exists, so n1 starts an election as soon as it receives
the first request and becomes leader with ballot `(1, n1)`.

On expiry, the replica proposes `PREPARE(highestRoundSeen + 1, self)` — unless
it has seen a `PREPARE` in the last `tp` ms, in which case it stands down for
this round and lets the other candidate finish. A leader whose own timer
expires never proposes against itself; it simply restarts the timer.

### 4.2 Prepare acceptance

A replica promises to a `PREPARE` if the ballot is higher than any it has
promised **and** it is not currently defending a live leader. "Defending" means
it has an outstanding request *and* its own election timer has not expired yet.
A prepare received while defending is buffered, and the highest buffered
prepare is answered the moment the timer expires.

An **idle** replica therefore promises immediately. This matters: it is what
stops a fresh election from deadlocking in the case where nobody's timer is
running because nobody is holding a request (for example after an `LF` that
happens between two transactions).

Once a replica's timer has expired, expiry retries keep timing that request and
leave it "stalled", so new arrivals do not restore protection of an unresponsive
leader. Completion of the timed request starts a fresh wait for the next request.
Reconnection or adoption of a new view also clears the stalled state.
A leader that promises to a higher ballot steps down.

### 4.3 Duplicate and stale leaders

An `ACCEPT` (or `PREPARE`) whose ballot is lower than the receiver's promised
ballot is answered with a `NACK` carrying that higher ballot. An old leader
that reconnects therefore learns in one round trip that it is no longer the
leader, instead of retransmitting into the void until something else corrects
it. A replica also adopts the leader of any higher ballot it sees on any
message.

### 4.4 Retransmission

While it is the leader, a replica re-sends, every 200 ms, an `ACCEPT` for every
uncommitted instance above its execution point and a `COMMIT` for every
committed one. This is what lets an instance that was accepted by only a
minority during a set with no quorum complete once enough replicas reconnect —
which is correct Paxos behaviour and is exactly what set 6 of `testcases.csv`
depends on. The loop is naturally quiet: once everything is executed there is
nothing above the execution point to resend.

### 4.5 Catch-up — active pull (`SYNC`)

**What is implemented.** Every replica broadcasts `SYNC(lastExecuted + 1)` to
its peers every 500 ms, and immediately (rate-limited to 100 ms) whenever it
notices a gap below a sequence number it has just heard about, and on
reconnect. A peer answers with `SYNC-RESP` only if it actually holds committed
instances at or above the requested sequence number, so a converged system
generates no catch-up traffic at all. A replica also catches up passively from
the `NEW-VIEW` message of any leader elected after it fell behind.

**Why pull, and the trade-offs.** The alternatives considered were:

* *Purely passive (wait for the next new-view).* Cheapest, but a replica that
  falls behind stays behind for as long as the current leader survives, which
  in this workload can be several test sets. It also makes the recovery latency
  unbounded and unpredictable, which would show up as replicas disagreeing at
  the end of a set.
* *Leader push (leader tracks each backup's progress).* Fast recovery and no
  wasted messages, but it makes the leader stateful about every backup and adds
  a failure mode: if the leader's idea of a backup's progress is stale, the
  backup never gets what it needs.
* *Active pull (chosen).* The replica that is behind is the one that knows it is
  behind, so no other node has to keep state about it, and any peer — not just
  the leader — can answer. It costs a small fixed amount of background traffic
  (four small messages per replica per 500 ms with five replicas) and recovery
  is bounded by that period rather than being immediate. Given that the project
  has five replicas and no checkpointing, that is a very cheap price for
  recovery that does not depend on the leader being alive or on a view change
  happening.

Committed values are safe to adopt unconditionally, so `SYNC-RESP` needs no
ballot check; it also carries the responder's current view so a reconnecting
replica learns who the leader is without waiting for the next `ACCEPT`.

### 4.6 Exactly-once semantics

Every replica keeps a table `client -> (last timestamp, last reply)`, plus,
per client, the replies of *older* requests the client has not acknowledged
yet and the client's acknowledged *floor* (§4.12). It is consulted twice:

* when a `REQUEST` arrives — a request whose timestamp is not newer than the
  stored one is answered from the table with the reply of *that* request
  (or `superseded` if it never executed, or nothing if the client has already
  acknowledged it), and is never proposed again;
* when an instance is executed — a request whose timestamp is not newer than
  the stored one is executed as a no-op, so the transfer is applied exactly
  once even if the same client request ends up committed at two different
  sequence numbers (which happens when a new leader both recovers a request
  into its new-view and re-proposes it because a pending copy was relayed to
  it).

Timestamps are per-client and strictly increasing for the whole run.

The second rule has two cases, and they are answered differently (§4.12): the
same timestamp again is the same request, whose reply the client already has,
while an *older* timestamp is a request the client gave up on and that a newer
one has overtaken, so it can never take effect and the client is told
`superseded` — unless the table shows that the older request did execute
earlier, in which case the instance is just a second copy of it and keeps its
real result, or unless the client has already acknowledged that timestamp,
in which case the instance is recorded as `duplicate`.

### 4.7 Timer values (tuned)

| timer | value | where |
|---|---|---|
| replica tick | 20 ms | `node.Config.Tick` |
| election timer `t` | 300 ms + backoff + 0..200 ms jitter | `node.Config.ElectionTimeout` |
| prepare quiet period `tp` | 150 ms | `node.Config.PrepareQuiet` |
| leader retransmission | 200 ms | `node.Config.Retransmit` |
| catch-up probe | 500 ms | `node.Config.SyncEvery` |
| promise grace window | 60 ms | `node.promiseGrace` |
| client timer | 1 s | `run --client-timeout` |
| client gives up after | 5 transmissions (1 + 4 retries) | `run --client-sends` |

The backoff adds `100 ms × min(failed attempts, 8)`, so repeated failed
elections (a set with no quorum) back off instead of flooding the network. The
jitter is what breaks symmetry when several replicas' timers expire together.

The *promise grace window* is a recovery optimisation, not a safety
requirement: after the (f+1)-th promise arrives the candidate waits up to 60 ms
for the remaining promises before building its new-view. A quorum of three out
of five can legitimately exclude both replicas that hold a value accepted by a
minority, in which case the new leader would fill that sequence number with a
no-op; collecting the extra AcceptLogs makes that much less likely. Correctness
does not depend on it, because a replica still holding an unexecuted request
re-relays it to every new leader (§4.8), so the request is re-proposed under a
fresh sequence number if it was lost.

Clients give up after four timeouts and record `no reply` for that transaction,
so a set with no quorum (set 5 of `testcases.csv`, live `[n1, n2]`) terminates
in about five seconds instead of hanging. A stale reply arriving after a client
gave up is matched by timestamp and ignored.

### 4.8 Relaying and re-proposal

A replica that is not the leader relays a request it is holding to the leader
it knows about, and re-relays everything still outstanding on every catch-up
tick and whenever it learns of a new leader. A newly elected leader proposes
every outstanding request that is not already somewhere in its log. Together
these are what make the interdependent sets work: the two transactions of set 5
complete during set 6, and the last two transactions of set 8 complete during
set 9.

### 4.9 `LF` handling

On an `LF` row the driver first waits for every transaction issued so far in
the set to finish (replied or given up), then asks every connected replica
whether it is the leader (falling back to the leader most recently reported to
any client), disconnects that node with `Ctrl.SetLive(false)`, and continues
with the rest of the set. The node stays failed until the end of the set; the
next set's live-node list decides whether it comes back. If no leader exists at
that moment the row is a no-op and the driver says so.

### 4.10 Result of a transfer

`success` if the sender's balance is at least the amount at execution time,
otherwise `failed`; no-ops and duplicates change nothing. The total money in
the system is always 100, and the integration test asserts it after every set.

### 4.11 Per-client leader hints

Each of the ten clients keeps its **own** belief about who the leader is, as
the spec requires: it starts at n1, and every message that client receives
updates it from the ballot the message carries — the `REPLY` to its own
request, and the redirect described below. A ballot lower than the one a client
has already recorded is ignored, so a replica that has fallen behind cannot
send a client back to a leader that has already been replaced. The only state
shared between clients is the timestamp counter, plus a copy of the last leader
seen that the driver reports and uses as its `LF` fallback (§4.9) but that no
client routes by.

The fallback is unchanged: when a client's timer expires it stops trusting its
hint and broadcasts the request to all five replicas, which is how it discovers
a leader that has died.

A per-client hint could in principle cost one extra timeout per client after a
view change, which is what the earlier shared hint was avoiding. Two things
keep that from happening:

* **A stale hint that points at a live replica costs nothing.** That replica is
  not the leader, so it relays the request (§4.8) and the leader's reply comes
  straight back to the client. Only one extra hop, no timeout. This is the
  common case at the start of a set that reconnects the nodes an `LF` failed.
* **The backup also redirects the client.** When a replica is handed a request
  directly by a client it cannot serve, it answers with a `NACK` carrying its
  current view, so the client repairs its hint immediately and its next request
  skips even that hop. A request *relayed* by a peer is not redirected: the
  client never addressed that replica, so its hint is not the stale one.

That leaves only the case where a client's hint points at a replica that is
actually disconnected, where the client must wait out its timer and broadcast —
and the shared hint did not help there either, because after an `LF` no client
has heard from the cluster yet. Measured on `testcases.csv`, the full `--auto`
run takes the same time as before the change (§9).

### 4.12 Abandoned requests always end in a reported state

A client gives up on a request after five transmissions (§4.7), but the request
itself does not go away: a replica may still be holding it, and it may still
commit later — that is exactly what sets 5 → 6 and 8 → 9 of `testcases.csv`
depend on. Three things make sure that every request the clients ever issue
ends in an outcome somebody has reported.

* **The client keeps the timestamp.** Giving up puts the request into a
  per-client *abandoned* table keyed by its timestamp instead of forgetting it.
  Every reply the client process receives — whether the client thread is idle,
  or busy with a later request, or draining its inbox before the next one — is
  matched against that table, and the first reply for an abandoned timestamp is
  recorded as the request's *late outcome*. The match is by timestamp, so a
  late reply is never mistaken for the reply to the request the client is
  waiting on now.
* **A no-op execution is reported too.** When an instance is executed as a
  no-op because the client's last replied timestamp is already *higher* than
  the instance's, the leader answers the client `<REPLY, b, τ, c, superseded>`.
  That is the case the old code left silent: the client had moved on to a newer
  request, the newer request committed at a lower sequence number and executed
  first, and the older one could then never take effect. The reply table is not
  touched by this — it must keep the newest reply — so exactly-once is
  unaffected. A request with the *same* timestamp as the stored reply is a
  duplicate rather than a superseded request, and continues to be answered from
  the reply table, as does any retransmission that reaches a replica.
* **The driver reports both.** Each set's report lists the late outcomes that
  arrived during that set, naming the set the request was issued in (usually an
  earlier one), and after the last set a final report lists any request whose
  outcome is still unknown. Both are additions to the report and are printed as
  such: the per-set list comes after every section the set already printed, the
  final report after the whole run, and a set with no late outcome prints
  nothing extra at all (§6.6). The `N/M replied` line keeps its old meaning:
  replies that arrived before the client gave up.
* **Collected once, when the set's report is rendered.** A set's late outcomes
  are taken out of the clients' tables at the one moment its report is rendered
  (§5), along with everything else that report holds. A reply that arrives
  while the rest of the report is being rendered is therefore not in it — it is
  attributed to the *next* set's report, or, if there is no next set, to the
  FINAL REPORT. Taking them empties the table, so no outcome is reported twice
  and none is dropped: every request still ends in exactly one reported state,
  and which report states it is decided by that single point in time rather
  than by when the section happened to be printed.

* **The client keeps asking, and every replica can answer.** The leader's
  reply is sent once, when it executes the instance; if that one message is
  lost — the leader is disconnected right after executing, or the instance
  is executed while no replica is leader, or a lagging leader skips it with a
  state transfer — nobody would send it again, because the client has
  stopped retransmitting. So a client does not stop asking when it gives up:
  it only stops *waiting*. Every `RetryEvery` (the client timeout by default)
  it re-broadcasts each abandoned request whose outcome is still unknown,
  with the same timestamp, which is the spec's own "the client broadcasts the
  request ... the nodes simply resend the reply" carried on in the
  background. A replica that has decided the request answers from its reply
  table; one that has not treats it as an ordinary retransmission.
  For the table to answer an *older* request after a newer one of the same
  client has executed, it keeps more than the last reply, as in the client
  sessions of Ongaro's thesis (§6.3): every request carries `Ack`, the
  client's lowest timestamp whose outcome it does not know yet, and a replica
  keeps the replies of executed requests at or above it and drops the ones
  below. The floor only moves when an instance is *executed*, so the table is
  a function of the executed log prefix — like the balances — and is part of
  the checkpoint digest and of a state transfer (§6.1). A request below the
  floor is one the client has already been answered for, and a stray copy of
  it is not answered; a request between the floor and the latest timestamp
  with no stored reply never executed and never will, and is answered
  `superseded` straight away. `TestLostLateReplyIsRecovered` drops every reply
  for an abandoned request until well after it has executed and checks that
  the retries still resolve it.

The remaining "unknown" case is a request that was still sitting unexecuted in
some replica's log when the run ended — for example the last transaction of
`demo.csv`, whose set leaves only two connected replicas. The final report
names it instead of leaving it unaccounted for.

One supporting change on the replica: a node that learns who leads the current
view relays everything it is still holding to that leader immediately, instead
of waiting for its next catch-up tick. That is what gets the abandoned request
out of a reconnected node quickly enough to be proposed, and it only ever
brings forward a relay that §4.8 was going to do anyway.

---

## 5. The print functions

* **`PrintDB`** — the datastore (client → balance) of every replica, with the
  total, and a `*` marking replicas that are currently disconnected. Because
  disconnected replicas are shown too, you can see directly how far behind a
  node is.
* **`PrintLog <node>`** — one line per sequence number in that replica's Paxos
  log: sequence number, the ballot the value was accepted under, the A/C/E
  status, the execution result, and the client request (client, timestamp,
  transaction) or `no-op`. The header line gives the replica's view, leader
  flag, execution point and pending count. This is the metadata of every
  request the node has processed or is processing.
* **`PrintStatus <seq>`** — the status of that sequence number at each of the
  five replicas: `A` accepted, `C` committed, `E` executed, `X` no status.
  `printstatus all` prints the same as a table covering every sequence number
  any replica has heard of, which is what `--auto` dumps.
* **Late outcomes and the final report** — not one of the four required print
  functions, and never in place of one: they are *appended* after everything
  else a set report prints (§6.6), and only when there is something to say —
  the replies that arrived during this set for requests their client had
  already given up on, and, once the last set is done, every request whose
  outcome is still unknown (§4.12).
* **`PrintCheckpoints`** — the checkpoints every replica holds: the one in
  force, with its sequence number, digest, the set it was taken in and how the
  replica got it (made it, verified the digest, adopted it, or installed it
  with a state transfer), followed by the ones it has discarded. It is
  available as `printcheckpoints` at the prompt whether or not checkpointing
  is on, and is dumped by `--auto` only when it is - with it off there is
  nothing to say, and the default report must stay what it always was (§6.6).
  `PrintLog` shows the same boundary as a `checkpointed through n` line, since
  the entries below it no longer exist, and `PrintStatus` reports `E` for those
  sequence numbers because their execution is in the state.
* **`PrintView`** — every `NEW-VIEW` message. Each replica records the new-view
  messages it sent or accepted, tagged with the test set during which it was
  exchanged; the driver queries all five replicas, merges by ballot (so a
  new-view survives the failure of the leader that sent it), and prints them in
  ballot order with the full AcceptLog: ballot, sequence number and client
  request or `no-op` for every entry. The new-view messages of the current set
  are listed first with their count, followed by the earlier ones and the total
  since startup. The startup election counts as a new-view (with an empty
  AcceptLog).

At the prompt each of them is a command of its own, and `printall` is all of
them at once.

A set's report is **rendered once, when the set completes**: the whole report —
every section above, in the order `--auto` prints them — into a buffer of
(section, text) pairs. That happens in every mode, at the moment `--auto` has
always printed the report. What a mode *prints* is a selection from that
buffer: `--auto` writes the whole of it, `--auto --summary` the summary
sections of it, and the prompt — where the print functions are commands of
their own — only the transactions and what §4.12 appends. `printall` then
replays the buffer verbatim, so it is the block `--auto` printed for that set
**byte for byte**: not a fresh measurement, and not even a second rendering,
which would agree only up to timings and event order. Before any set has
completed it says so in one line instead.

`printall` is therefore a *replay*, and the individual commands — `printdb`,
`printlog`, `printstatus`, `printview`, `printcheckpoints`, `state` — are the
opposite: each queries the live system, now. The two can legitimately differ,
and `bench` (§7) is the clearest case, since it reconnects every replica and
drives its own operations through the log: after a `bench`, `printdb` shows a
system with no disconnected replica and `printlog` a log full of SmallBank
instances, while `printall` still prints the report of the last set, in the
bytes it printed before the benchmark ran. That is what it is for. It used to
be a hybrid — the transactions replayed, the print sections queried again — so
anything that changed the deployment in between made the two halves of one
block contradict each other.

`--auto --summary` is the same report with most of it filtered out: each set
prints its transactions and `PrintDB`, and nothing else - no `PrintStatus`, no
`PrintView`, no `PrintLog`, no `PrintCheckpoints`. What §4.12 appends is still
appended, and the final report still closes the run. The short form is a
selection of sections out of the same rendered buffer, not a second formatter,
so it cannot drift from the long one either; the report is rendered in full
even under `--summary`, which is why `printall` has the whole of it to replay
in every mode. Without `--summary` the `--auto` report is byte for byte what it
always was (§6.6).

---

## 6. Checkpointing (spec bonus 1)

Without checkpointing a promise carries a replica's whole accepted log and a
new-view carries one entry per sequence number from 1, so both grow with the
number of instances, and a replica that falls behind has to be handed every
instance it missed. The spec's first bonus part fixes both, and it is
implemented here.

### 6.1 Taking a checkpoint

Checkpointing is a bonus feature, so it is **off unless it is asked for**:
`--checkpoint-period` defaults to 0, and zero or less disables it altogether
(§6.6). Given a positive period, after every `--checkpoint-period` executed
requests (the spec's number is 100; the tests use 2 and 3) the **leader**
takes the sequence number `n` of
the last request whose execution is reflected in its state, hashes that state
into a digest `d`, and sends `<CHECKPOINT, n, d>` to every replica. Precisely:
the leader checkpoints as soon as its execution point has advanced a whole
period past its last checkpoint, which is the same thing as "after every 100
committed requests" except that it also copes with several instances becoming
executable at once.

The digest is the SHA-256 of a canonical encoding of the *whole* replicated
state, not just the balances:

```
bal <key>=<amount>      one line per datastore key, in key order
rep <client>=<ts>:<result>   one line per client in the last-reply table
floor <client>=<ts>          the client's acknowledged floor, if any (§4.12)
old <client>=<ts>:<result>   one line per unacknowledged older reply
```

Both halves matter. The datastore is the state the spec names, and the
per-client last-reply table is what makes execution exactly-once (§4.6): two
replicas whose reply tables disagree would answer a retransmitted request
differently, so a checkpoint that did not cover it would certify a state that
is not really the same.

### 6.2 Receiving one

A replica that receives `<CHECKPOINT, n, d>` does one of three things.

| its execution point | what it does |
|---|---|
| exactly `n` | recomputes its own digest and compares. Equal: install the checkpoint. Different: log the mismatch and ask for a state transfer, because one of the two states is wrong and the leader's is the one the quorum agreed on |
| beyond `n` | installs the checkpoint without verifying: the state as it was at `n` cannot be recomputed any more, and every instance the checkpoint covers is executed here as well |
| before `n` | it fell behind, or was disconnected: it fetches the state instead of the log (§6.3) |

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
survives is a compact record - sequence number, digest, the set it was taken
in and how it was obtained - so that `PrintLog` can still say
`checkpointed through n` and `PrintCheckpoints` can show the history.

### 6.3 State transfer

A replica that is behind a checkpoint sends `<STATE-REQUEST, n>` to whoever
told it about the checkpoint, and re-broadcasts it on its catch-up tick until
it is answered, so that a state transfer still completes if that node dies.
Any replica whose execution point is at least `n` answers with
`<STATE-RESPONSE, seq, d, balances, replies>` carrying its *whole* state -
every datastore key and the last-reply table - as of its own execution point.
The requester installs it, sets its execution point to `seq`, records the
checkpoint, and carries on from `seq + 1`. Sending the state rather than only
the digest is what the spec suggests for a system this size.

The catch-up path of §4.5 feeds into this: a replica that asks for committed
instances from a sequence number a checkpoint has covered is answered with the
checkpoint instead of a `SYNC-RESP`, because those instances no longer exist
anywhere. That is the "passively wait for a checkpoint message" alternative
the spec mentions, reached from the active-pull mechanism that was already
there.

### 6.4 Elections above the checkpoint

A promise now carries the sender's latest checkpoint sequence number next to
its `AcceptLog` - which, having been trimmed, holds nothing at or below it. A
new leader takes the **highest** checkpoint in its promise quorum, builds the
new-view for the sequence numbers above that one only, and puts the same
number in the `NEW-VIEW` message. If the leader itself is behind that
checkpoint it fetches the state before it can execute anything; so does a
backup that receives a new-view built above a checkpoint it does not have.
This is exactly the spec's rule, and it is what stops a new leader from having
to re-propose the whole history.

### 6.5 What it costs, and what it does not change

With checkpointing off - the default - not a single `CHECKPOINT`,
`STATE-REQUEST` or `STATE-RESPONSE` message is sent, `PrintLog` prints no
`checkpointed through` line, `--auto` prints no `PrintCheckpoints` section, and
every result in §8 is produced by exactly the code paths that produced it
before this feature existed. A promise carries the replica's whole accepted log
and a new-view still starts at sequence number 1.

Measured on the same file with `--checkpoint-period 3`
(`paxosbank run --tests tests/testcases.csv --auto --checkpoint-period 3`), all
five replicas being real processes:

| | default (off) | `--checkpoint-period 3` |
|---|---|---|
| checkpoints taken, per replica | 0 | 26, the last at n=78 |
| largest `AcceptLog` in a `NEW-VIEW` | 71 entries | 1 entry |
| instances in `PrintLog n1` at the end | 79 | 1, plus `checkpointed through 78` |
| final balances | `A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9` | the same |
| new-view messages in sets 6 and 9 | 2 and 3 | 2 and 3 |

The new-views are that much smaller because the highest checkpoint in the
promise quorum is never more than a period behind the execution point, so a
new leader only ever has to re-propose the handful of instances above it
instead of the whole history - which is the point of the exercise. The price
is the checkpoint traffic itself (one broadcast per period) and a state
transfer, rather than a log replay, for a replica that comes back after
missing more than a period.

`internal/driver/checkpoint_test.go` runs the same file in-process with a
period of 3 and asserts the same final balances, and
`internal/node/checkpoint_test.go` covers the digest, the discarding, the
mismatch path and the state transfer directly.

### 6.6 Off by default, and how that is kept true

A bonus feature must not change what the required run prints, so the default
run of either CSV file prints exactly the sections it printed before any of
this was written. `--checkpoint-period 0` (the default) and any negative value
turn checkpointing off in `run`, `bench` and `node` alike; the driver passes
the flag on to the replicas only when it was given.

`tests/baseline/testcases.txt` and `tests/baseline/demo.txt` are the outputs of
`--auto` on the two files from before the bonus features, and
`internal/driver/baseline_test.go` runs both of them through the in-process
driver in `--auto` mode and compares. A Paxos run is not reproducible line for
line - the sequence numbers concurrent clients get, which replica wins an
election, how many rounds that takes, which node an `LF` fails and every
duration all vary - so it compares the report's shape: the ordered list of
section headers across the whole run, and the set of body-line formats with
the varying parts masked out. Both of those *are* reproducible. The only
additions it allows are the two sections of §4.12, and only where they are
appended: after everything a set report already printed, or at the very end of
the run. `TestBaselineComparisonCatchesAChange` checks the comparison itself by
feeding it a section inserted in the middle, a changed line format, a dropped
section and an addition in the wrong place.

---

## 7. The SmallBank benchmark (spec bonus 2)

The second bonus part is a standard benchmark to measure the system with.
SmallBank models a bank whose customers each have a *checking* and a *savings*
balance, and whose workload is six short transactions over a skewed set of
accounts, so that a few hot accounts take most of the traffic.

```powershell
# five replicas, 1000 operations, 100 accounts of which 10 are hot
.\bin\paxosbank.exe bench

.\bin\paxosbank.exe bench --ops 2000 --accounts 200 --hot 20 --skew 0.95 `
                          --concurrency 10 --initial 1000 --seed 7 --printdb
```

The same benchmark is available from the interactive prompt of `run`, against
the cluster the test sets have left behind:

```
paxos> bench ops=500 accounts=50 hot=5 skew=0.9 conc=10
```

### 7.1 The workload

| transaction | share | effect |
|---|---|---|
| `Amalgamate(a, b)` | 15 % | moves everything account `a` holds into `b`'s checking balance |
| `Balance(a)` | 15 % | reads `a`'s checking + savings |
| `DepositChecking(a, x)` | 15 % | pays `x` into `a`'s checking balance |
| `TransactSavings(a, ±x)` | 15 % | pays into or withdraws from `a`'s savings; a withdrawal that would overdraw it is refused |
| `WriteCheck(a, x)` | 15 % | pays `x` out of `a`'s checking balance, if the account as a whole covers it |
| `SendPayment(a, b, x)` | 25 % | moves `x` from `a`'s checking balance to `b`'s, if `a` has it |

Every account pick is skewed: a `--skew` share of them (0.9 by default) lands
in the hot set, the rest are spread over the remaining accounts. The
`--accounts`, `--hot`, `--skew`, `--ops` and `--concurrency` knobs are the
benchmark's parameters; `--seed` makes a run repeatable.

`--concurrency` is how many of the ten clients submit in parallel. It cannot
exceed ten, because a SmallBank transaction still has to be *issued by a
client*: the timestamps that make execution exactly-once (§4.6) are per client,
and each client is closed-loop, so ten threads is the concurrency the system
is specified for.

### 7.2 How it fits on top of the existing system

* **Same consensus path.** A SmallBank transaction is an ordinary
  `msg.Txn` with an `Op` set, carried in an ordinary `REQUEST`, given a
  sequence number by the leader and executed from the log like a transfer.
  Nothing about Paxos, the election rules, the reply table or checkpointing
  changes.
* **Same datastore, different keys.** The state lives in the key-value store
  the spec asks `PrintDB` to show, under `<account>:checking` and
  `<account>:savings`. `PrintDB` therefore keeps showing the ten clients A..J
  and nothing else, unless you ask for `printdb --all` (or `bench --printdb`).
  The CSV transaction path is untouched: the two workloads share a log but not
  a key.
* **`Balance` is a read, and the leader answers it alone.** It takes no
  sequence number, is never proposed, never enters the reply table and never
  starts an election timer; the leader answers from its own state and the
  reply carries the value. That is safe here because the leader executes every
  committed instance in order, so its own state is the most recent committed
  state it could serve; the reply is not linearizable against a concurrent
  write that has committed elsewhere but not yet reached it, which is the
  usual trade a leader read makes. A backup that is handed a `Balance` relays
  it to the leader as it would any request.
* **Money is conserved, so the run can be checked.** SmallBank's deposits and
  withdrawals move money in and out of the bank, which would make the total
  meaningless. They are modelled as transfers to and from a reserve key
  (`bank:reserve`) standing for the world outside, so that every SmallBank key
  taken together always sums to zero - the invariant the conservation test
  asserts after a run, exactly as the ten clients always sum to 100.
  `WriteCheck` refuses a cheque the account cannot cover rather than charging
  the classic overdraft penalty, for the same reason; the refusal is counted
  as an abort.
* **Funding is part of the run, not of the measurement.** Before measuring,
  the benchmark deposits `--initial` into every account's checking and savings
  balance through consensus, so the measured operations run against a system
  with real state. Those operations are not counted.

The benchmark waits for the replicas to converge before it reports, so
`bench --printdb` describes a settled system - and its `(total=...)` line is
the conservation check in the open: the ten clients still hold 100 between
them, and every SmallBank key including the reserve still sums to zero.

### 7.3 Timing it: why `time.Now` is not good enough

Every latency here is a fraction of a millisecond, and `time.Now` cannot see
that on Windows. The Go runtime reads the monotonic clock from the
interrupt-time page of `KUSER_SHARED_DATA`, whose granularity is the system
timer period: 15.6 ms by default, and 0.5-1 ms while some other process on the
machine has raised the timer resolution. An interval shorter than one tick
measures as **exactly zero**.

That is what made the in-process benchmark report `wall 0.00s, throughput 0.0
committed ops/s, latency mean 0.00 ms, median 0.00 ms, p99 0.00 ms` next to
`committed 52, aborted 8`: five replicas in one process answer an operation in
a few hundred microseconds, so all sixty of them together — 4 to 13 ms
measured — fitted inside one tick of the 15.6 ms clock. Whether it read as
zero depended on what else was running on the machine, which is why it failed
intermittently. The throughput is only computed when the elapsed time is
positive, so it read zero too.

`internal/hrtime` fixes it at the source: `hrtime.Now` and `hrtime.Since` read
`QueryPerformanceCounter` (sub-microsecond, via `kernel32.dll`) on Windows and
`time.Now` everywhere else, falling back to `time.Now` if the counter is
unavailable. The per-request latency in `internal/client`, the benchmark's
wall clock and the per-set wall clock all use it. Only measurement does:
timers, timeouts and deadlines still use package `time`, whose resolution is
irrelevant at 20 ms and above. `internal/hrtime/hrtime_test.go` asserts that
the clock resolves an interval below 100 µs and that it agrees with
`time.Since` over 50 ms.

### 7.4 Measured

Five replica processes on loopback, Windows 11 / Go 1.25.1 on the development
machine (which was shared with other work, so the outliers below are real but
not the system's fault), 2000 operations over 100 accounts of which 10 are hot,
each account funded with 1000 in checking and 1000 in savings. These were
taken before §7.3, so every figure in them is quantised to the system timer
period; the shape of the results is unchanged, but a sub-millisecond median is
now reported as the number it really is rather than as a multiple of the
tick:

| run | wall | throughput | mean | median | p99 | abort rate |
|---|---|---|---|---|---|---|
| 10 client threads, skew 0.9 | 1.44 s | 1115 ops/s | 5.91 ms | 4.03 ms | 7.89 ms | 19.6 % |
| 10 client threads, skew 0.9 | 0.84 s | 1896 ops/s | 4.18 ms | 3.99 ms | 7.74 ms | 20.3 % |
| 10 client threads, skew 0.9 | 0.79 s | 2003 ops/s | 3.92 ms | 3.97 ms | 6.76 ms | 21.1 % |
| 1 client thread, skew 0.9 | 1.57 s | 1025 ops/s | 0.78 ms | 0.61 ms | 1.76 ms | 19.6 % |
| 10 client threads, skew 0.5 | 1.28 s | 1253 ops/s | 6.40 ms | 4.48 ms | 92.07 ms | 19.7 % |

Reading them:

* **One client thread measures the latency of the protocol**: 0.6 ms median is
  one round of `ACCEPT` / `ACCEPTED` / `COMMIT` between five processes over
  loopback plus the reply, and a single closed-loop client therefore cannot
  exceed about 1000 operations a second.
* **Ten client threads roughly double the throughput** while the median
  operation takes about 4 ms. That is the leader processing requests out of
  order, as the spec requires: ten instances are in flight at once, so each one
  waits behind the others' messages but the system as a whole does more work. Throughput varies between runs by about a factor of two on
  this machine, which is what a shared, loaded laptop does to a latency-bound
  workload.
* **The p99 is a retransmission, not a slow round.** The tail entries are near
  multiples of the 200 ms leader retransmission timer (§4.7): when a message is
  delayed long enough for the leader to re-send an `ACCEPT`, that one operation
  pays for it. On a quiet machine the p99 sits with the rest at 7 ms; the 92 ms
  above (and a 435 ms outlier seen while the machine was fully loaded) are
  those retransmissions.
* **The abort rate is about 20 % and barely moves with the skew.** Aborts are
  not contention - Paxos serialises everything, so there is no aborting on
  conflict - they are the SmallBank transactions that find the account short:
  `Amalgamate` empties an account into another one, and the `SendPayment` or
  `WriteCheck` that follows on the emptied account is refused. That is why
  0.9 and 0.5 skew give 19.6 % and 19.7 %: it depends on how often an account
  is drained, not on how many clients want the same one.
* **`Balance` reads are 15 % of the mix** and are answered by the leader
  without consensus, so they are cheap; they are counted in the throughput
  above like any other operation.

---

## 8. Expected results

`paxosbank run --tests tests/testcases.csv --auto` (all balances below are what
every connected replica reports at the end of the set):

| set | live | result |
|---|---|---|
| 1 | all | A=7 B=6 C=9 D=11 E=14 F=8 G=12 H=8 I=12 J=13 |
| 2 | n1..n4 | B=4 I=14 J=9 C=13; n5 is behind and catches up in set 3 |
| 3 | n1,n3,n5 (exactly a quorum) | B=1 F=11, C=11 A=9 |
| 4 | n1,n2,n3,n5 | `(B,F,3)` **failed** (B has 1); A=6 H=11 |
| 5 | n1,n2 | no quorum: nothing commits, both clients give up |
| 6 | all, one LF | the two set-5 transactions complete, then A=2 B=6; after the LF a new leader is elected and `(I,D,2)`, `(E,J,2)` execute |
| 7 | all | F=11 A=6, G=11 H=12, J=9 |
| 8 | n1,n2,n3, LF after four | the last two cannot commit (only two nodes left) |
| 9 | all, two LFs | the two set-8 transactions complete, plus set 9's own; three new-views |
| 10 | all | 50 transactions; net effect on every client is zero |

Final state after set 10: `A=10 B=9 C=5 D=14 E=8 F=9 G=7 H=17 I=12 J=9`.

`tests/demo.csv` ends at `A..H = 10, I=9, J=11`: set 4 contains two `LF` rows
and starts with four connected nodes, so its last transaction `(J, I, 1)` is
left with only two connected replicas and cannot commit. The final report names
it (§4.12):

```
================ FINAL REPORT ================
requests whose outcome is still unknown (1):
  J ts=10 (J, I, 1) (issued in set 4)
```

The same report after `testcases.csv` says `every request issued in this run
ended in a reported state`: the two transactions of set 5 and the last two of
set 8 are reported as late `success` outcomes in the reports of sets 6 and 9,
for example

```
-- late outcomes (replies for requests their client had given up on) --
  D (D, F, 2)    ts=12  success    (issued in set 5, 1185 ms after giving up)
  C (C, B, 1)    ts=13  success    (issued in set 5, 1185 ms after giving up)
```

---

## 9. Known limitations and deviations

* **Both bonus parts are implemented**: checkpointing (§6) and the SmallBank
  benchmark (§7). Both are off unless asked for, so the default run is exactly
  what it was before them: `--checkpoint-period` defaults to 0, which disables
  checkpointing, and `AcceptLog` in a promise message is therefore still the
  replica's whole accepted log and a new-view still carries one entry per
  sequence number from 1. Run with `--checkpoint-period 3` to see the bounded
  version of the same run, and see §6.6 for the test that keeps the default
  report identical to the saved baseline. The benchmark shares the datastore with the
  ten clients but not its keys, and `PrintDB` still shows A..J unless it is
  asked for `--all`.
* **The ten clients share only a timestamp counter.** Each client owns its own
  goroutine, timer, closed-loop state *and* leader hint, tracked from the
  ballot in the messages it receives (§4.11). The only remaining shared state
  is the per-run timestamp counter, which the spec allows because the clients
  live in one process. The `state` command prints every client's hint
  separately, so the divergence after a view change is visible.
* **Abandoned requests are tracked to the end.** A request a client gave up on
  can still commit later (that is the point of sets 5→6 and 8→9), and if the
  same client issues a *newer* request that commits *before* the abandoned one,
  the abandoned one is executed as a no-op, because its timestamp is older than
  the last reply recorded for that client. Both cases are now reported rather
  than silent: the late reply is matched to the abandoned timestamp, the no-op
  case produces a `superseded` reply, and the driver prints the late outcomes
  per set plus a final report of anything still unknown (§4.12). A late
  reply that is lost is not the end of it either: the client keeps
  re-broadcasting an abandoned request until some replica answers it from its
  reply table, which keeps the replies of older requests until the client
  acknowledges them. Neither case
  arises in the supplied test files, so both are covered by
  `internal/driver/abandoned_test.go`, which builds the superseded scenario
  with a hold-back hook on the in-process transport.
* **`go test -race` is clean.** A C compiler is now installed (see §1), so the
  race detector has been run: `CGO_ENABLED=1 go test -race -count=3 ./...`
  reports no data race, and neither does the real binary built with
  `go build -race` while running the whole of `testcases.csv`. No race was
  found and nothing had to be fixed, which is what the concurrency model in §2
  predicts: all replica state is behind one mutex, all client state behind
  another, both transports hand messages over by channel, and the only shared
  map in the client process is fully built before any goroutine starts.
* **Timing.** The whole of `testcases.csv` runs in about 25 seconds with real
  processes (measured 21-27 s across runs, and 38 s for a `-race` build);
  `demo.csv` takes about 12 s. Almost all of that is the deliberate client
  give-up delay in sets 5 and 8 and the leader-election latency after each
  `LF`. Moving from one shared leader hint to a per-client hint (§4.11) did not
  change it: the same measurement gave 27.2 s and 23.8 s before the change and
  24.0 s, 22.1 s and 20.9 s after, and sets 6 and 9 still produce two and three
  new-view messages respectively with the balances in §8.
* The driver waits for the connected replicas to converge (same execution point
  and same datastore, stable for three polls) before reporting a set, so the
  print functions always describe a settled system. The set's report is
  rendered at that moment and kept, so `printall` goes on describing that
  settled system however far the deployment moves on afterwards (§5).

---

## 10. Acknowledgments

This code was written with the assistance of an AI coding tool (Claude, by
Anthropic), used for design discussion, code generation and debugging. All
design decisions recorded above were reviewed and are explainable by the
author. No other person's code was consulted, and no existing Paxos
implementation was copied. The protocol follows the course lecture notes, the
project specification in `docs/spec.pdf`, and Lamport's *Paxos Made Simple*.
