# Project 3 durable-recovery learning extension

User authorization: implement the proposed extension in Go and C++, verify it, then commit. Baselines: Go 8d0db41, C++ 79119d8. The course's default fresh startup, simulated F/R and explicit per-set FLUSH remain supported.

## CLI contract

- `node --durable`: fresh durable database and protocol state.
- `node --resume`: implies durable mode; open an existing durable image without reset, validate identity/version/configuration, and recover before accepting network traffic.
- `run --durable`: start the existing assignment driver with durable nodes. The driver still performs the assignment's per-set FLUSH.
- `run --resume`: recover the saved deployment and inspect it. Do not load/replay CSV requests or automatically FLUSH. `--auto` performs bounded recovery and prints diagnostics. Interactive mode offers explicit `transfer S R AMT` and `read S` alongside diagnostics, with a fresh client incarnation. Implicit benchmark/CSV resets are not allowed in resume mode.
- Persisted configuration/epoch/mapping is authoritative and must be validated/adopted; missing, corrupt, incompatible or mismatched state is an error, never an instruction to initialize an empty database.

## Durability contract

In durable mode each serial node event runs within one database transaction. Its balance writes, undo/application state, Paxos state and other durable metadata commit together. All dependent outbound messages, including administrative success replies, wait in memory until the transaction is durably committed. On failure, discard outgoing messages, restore pre-event node/store state and latch the storage fault.

The durable image includes node identity/schema/configuration/epoch/mapping, maximum promised and issued ballots, accepted first- and second-round entries and decisions, execution markers, request identities/results, balances and modified-item identifiers, prepared state/undo/locks, and enough coordinator/participant/pending state to resume unresolved work. Preserve the read-probe counter or an equivalent boot correlation mechanism.

After restart, old leadership, candidacy, promise/vote quorums and pending read authority are invalid. Re-arm timers and obtain new leadership/read quorums. An already-PREPARED participant must retain its lock and undo record while the coordinator is unreachable; restarting does not authorize a unilateral ABORT.

Go uses synchronous bbolt transactions. C++ uses SQLite WAL mode with synchronous=FULL. SQLite's physical transaction journal is distinct from the application undo records for 2PC. In-process event rollback and disk restart have different timer/leadership restoration requirements.

## Verification contract

1. Default regression suites remain passing; durable mode is opt-in.
2. Prove committed database balances and metadata survive abrupt process termination without graceful Close/FLUSH.
3. Crash before commit: no dependent message and no partial database transition. Crash after commit/before send: state survives and a retry completes correctly.
4. Issued proposal with no peer responses and minority-accepted values survive without ballot reuse or lower-ballot acceptance.
5. Prepared participant plus unavailable coordinator retains undo/lock; later COMMIT/ABORT completes exactly once.
6. Final result applied before reply can be retried with the same request identity without duplicate debit/credit.
7. Restart all replicas, retain configuration and epoch, reacquire authority and continue explicit new work with unique client request IDs.
8. Resume fails non-destructively for missing, corrupt, incompatible or wrong-node images. Explicit FLUSH is itself one durable transition.
9. Independently review Go and C++ boundaries, record build/source/binary hashes and test results, then commit both repositories. Do not claim physical power-loss/hardware testing from process-kill tests.

## Primary references

- Paxos Made Simple, sections 2.2 and 2.5: https://lamport.azurewebsites.net/pubs/paxos-simple.pdf
- Consensus on Transaction Commit, section 3.1: https://www.microsoft.com/en-us/research/wp-content/uploads/2004/01/consensus-on-transaction-commit.pdf
- SQLite WAL: https://www.sqlite.org/wal.html
- SQLite synchronous setting: https://www.sqlite.org/pragma.html#pragma_synchronous
