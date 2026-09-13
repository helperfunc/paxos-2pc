# Project 3 durable recovery review

Scope: opt-in learning extension for the 2025 homework, implemented in both
Project 3 repositories. Default fresh startup and simulated F/R remain available.
The user authorized implementation, verification, and commits.

## Independent source review

The independent Astra reviewer found no remaining correctness blocker within
the extension's scope. This was a read-only source review; runtime verification
is recorded separately in the validation manifest.

Both implementations place balance writes, application undo records, locks,
Paxos promises and accepted entries, two-phase commit work, execution markers,
and request results in a single durable database transaction. Dependent protocol
messages and administrative success replies are published only after commit.
Failure restores provisional node/cache state and suppresses those messages.
Resume restores state before network startup and reacquires leadership rather
than trusting saved quorum votes or read authority.

Review corrections incorporated:

- C++ resume permits a follower's unused sequence allocator to lag its log.
- C++ resume permits a second-round C/A entry to arrive before its P entry.
- C++ queue capacity agrees with its snapshot decoder limit.
- Administrative shutdown waits until the transaction commits.
- Omitted resume geometry is adopted from the saved deployment; explicit
  conflicting options fail before fleet startup.
- Go rearms recovery timers on restart while preserving exact event rollback.
- Both preserve the issued ballot and read-probe identity across restart.
- Durable clients use a new incarnation for new work; existing request IDs
  retrieve persisted results without a second debit.
- Saved simulated failures remain inspectable and can be explicitly recovered.
- Explicit nonpositive resume geometry is rejected before database access;
  omitted geometry still uses the saved layout.

## Verification boundaries

The independent CLI harness uses real TCP deployments with nine child replica
processes. Each driver exit forcibly ends those replicas. It checks repeated
fleet restart, exact balances on every replica, fresh client identities,
topology adoption, refused CSV replay, saved failure state, and catch-up after
explicit recovery. It records process handles and checks cleanup; Windows
console-host processes are tracked but excluded from replica counts.

Both language suites also kill child processes at deterministic precommit and
postcommit/before-send boundaries. Go's unresolved prepared-transaction test
kills and resumes all six involved OS processes. C++'s corresponding nine-node
integration test closes and reopens real databases using an in-process
transport, complemented by its separately killed subprocess boundary tests.
The integration tests use ordinary elections and 2PC retries after recovery,
and permit a consistent lawful COMMIT or ABORT with the corresponding exact
balances. They do not inject a post-restart decision to force progress.

The first Go CLI harness attempt exposed harness assumptions: Windows also
created a console-host child, and consecutive cross-shard requests contended
for a participant lock still awaiting finalization. The corrected fixture uses
distinct items for those transfers. That failed harness artifact is retained;
the validation manifest identifies the final passing runs.

The initial Go full suite found two test assumptions. Its new issued-ballot
fixture could tick before the election deadline at Windows clock resolution;
the corrected fixture waits for ordinary timer expiry and was checked repeatedly.
Its existing golden oracle also fixed the reply node at n1 even though the
same aborted result could be returned by n2. Comparing the entire normalized
report found exactly that one differing line. Independent review approved
normalizing only the timing/source suffix's replica identifier, matching the
existing C++ oracle. Result status, request identity, read values, reply counts,
balances, and view identities remain checked; no golden fixture or protocol
change was used to resolve that mismatch.

## Limits

Go uses synced bbolt copy-on-write transactions; C++ uses SQLite WAL with
`synchronous=FULL`. The application undo WAL is explicit transaction undo
state stored atomically with tentative balances, distinct from SQLite's
physical journal. This is full-snapshot persistence, not an ARIES implementation
or a new custom append-only storage engine.

Recovery covers node/Paxos/2PC state with intact local database files. It does
not recover driver CSV position or interrupted multi-node resharding/FLUSH
orchestration. A completed migration's mapping persists, but matching mappings
alone do not prove that an interrupted migration finished copying or deleting
rows. Process-kill tests are not physical power-loss or storage-hardware tests.

Final build, test, source-hash, binary-hash, and commit evidence is recorded in
`validation.json` beside this review.
