# Project 3 storage review — 12 September 2026

Scope: the Go and C++ implementations of the 2025 distributed-systems homework. This review addresses database correctness and the distinction between the assignment's simulated F/R recovery and the papers' durable process recovery. It is not a new audit of every protocol rule.

## Required corrections

1. **Read the database for administrative balances.** Project 3 section 2 explicitly says PrintBalance reads from the database. PrintBalance, PrintDB, export and status totals now query each replica's bbolt/SQLite database. A database error is reported instead of an invented zero or an apparently successful cache-only result. F/R-disconnected replicas remain available to administrative queries.
2. **Correct Go batch value-buffer lifetimes.** bbolt retains each Put value until the transaction finishes. Apply and import previously reused a mutable value buffer, allowing different stored balances to become the final encoded value while the cache looked correct. They now use separate value buffers. Reset shares only an immutable initial-balance value. Regression coverage compares unequal balances in the database and cache, then closes and reopens the database directly to check the stored values.
3. **Publish only successful database operations.** Both stores update their balance caches and modified-item sets after their database transaction succeeds. C++ checks SQLite setup, statement, commit and rollback errors. Failed batches do not publish successful cache changes. A rollback failure is itself reported; the implementation does not promise recovery from a damaged database.
4. **Propagate storage faults through execution and administration.** Failed execution does not advance execution markers or report successful completion. Failed undo retains the undo record and lock. Failed finalization retains its decision state. Failed FLUSH does not discard the previous set's protocol state. The replica pauses protocol processing after a storage fault; an ordinary R cannot clear that fault. A successful explicit FLUSH can reset the whole test set. Driver readiness, settling, verification and migration paths expose the error. A storage failure does not authorize changing a consensus-chosen outcome to ABORT.

Implementation files are under project3/internal/{store,node,driver} and cpp/project3/src/{store,node,driver}. Existing unrelated changes in those repositories were preserved.

## What the assignment actually requires

The two checked copies, project3/docs/spec.txt and cpp/project3/docs/spec.txt, have identical contents.

- Printed page 6, section 2: maintain the shard in a lightweight key-value DBMS; plain self-written data files are not accepted. Go uses bbolt. C++ uses SQLite with an integer primary key and balance value.
- Printed pages 3–5, section 1.2: keep undo information for tentative P-phase effects; undo on an applicable ABORT before releasing locks; delete corresponding undo records after COMMIT.
- Printed page 7, section 2: PrintBalance reads the balance from the database.
- Printed page 10, section 5 item 4: completely FLUSH node and client state before each test set.
- Printed page 11, section 5 item 5: failure need not terminate the process. A failed node acts disconnected, stops receiving/logging/sending protocol messages and stops timers until recovery or the end of the set.

**Conclusion:** the supplied assignment explicitly permits a retained-process F/R simulation. No explicit requirement for recovering a killed process or an operating-system crash was found. The mandatory corrections above are needed even within that simulation. Full disk recovery was not added under the instruction to implement the course requirements.

## What the papers require under real crash/restart

[Paxos Made Simple](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf), sections 2.2 and 2.5, requires acceptors to retain promised and accepted proposal state through restart and record the intended response in stable storage before sending it. Proposers must also remember their highest proposal number.

[Consensus on Transaction Commit](https://www.microsoft.com/en-us/research/wp-content/uploads/2004/01/consensus-on-transaction-commit.pdf), section 3.1, describes recording process state in stable storage before sending state-dependent messages and restoring that state after failure.

Consequently, a claim of support for those papers' full restart model would require additional implementation: a non-destructive database reopen path, durable Paxos state, durable 2PC decisions and undo records, ordering between stable writes and messages, restoration of in-doubt transactions/locks and duplicate-reply state, and crash/restart tests at those boundaries. Merely enabling SQLite WAL mode or syncing account balances would not implement this recovery protocol.

## Current durability boundary

Account balances are stored in real per-replica DBMS databases. Application undo records, locks and Paxos/2PC protocol state remain in memory. Go opens bbolt with NoSync; C++ uses synchronous=OFF and journal_mode=MEMORY. Startup recreates the database. F/R preserves the running process and uses protocol catch-up for missed activity. These implementations therefore do **not** claim durable recovery after a killed process or OS crash. The application undo record is not SQLite's journal and is not a persistent write-ahead log.

## Validation evidence

Final validation passed; details and evidence hashes are in the adjacent validation.json. Go's full suite passed all nine tested packages. Focused fault tests and real TCP tests passed; the rebuilt nine-process application completed sets 1, 3 and 5 with 13 successful transfers and three checks of the expected 90,000 balance total. C++ passed 141 cases across unit, system, real-process and baseline suites; the 11 storage-specific cases passed 197 assertions. Both implementations' installed binary hashes were rechecked. A separate read-only agent review found no remaining actionable issue in the scoped storage fixes.

Go logs are under .scratch/p3_storage; C++ build/test evidence is under .scratch/codex_review/p3_storage_cpp_20260912. The Go initial full-suite failure excerpt is retained and explicitly labeled as truncated evidence; it is not presented as a successful run. These checks validate database correctness and the assignment failure simulation, not durable killed-process recovery.
