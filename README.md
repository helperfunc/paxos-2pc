# Distributed systems banking projects

Implementations of the 2025 CSE 535 distributed systems projects in Go and C++23, together with the original DistAlgo sharded transaction system.

| Project | Protocol and workload | Go | C++23 |
| --- | --- | --- | --- |
| 1 | Replicated banking with stable-leader Multi-Paxos | [project1](project1/) | [cpp/project1](cpp/project1/) |
| 2 | Byzantine fault tolerant banking with the assignment's linear PBFT protocol | [project2](project2/) | [cpp/project2](cpp/project2/) |
| 3 | Sharded banking with Multi-Paxos replication and two-phase commit | [project3](project3/) | [cpp/project3](cpp/project3/) |

Each implementation includes its own build instructions, protocol notes, CSV test cases and regression tests. The six local repository histories are retained in this repository. [Source revisions](docs/SOURCE_REVISIONS.md) identify the imported commits and validation scope.

The existing DistAlgo files at the repository root, including `paxos.da`, `paxos_p3.da` and `benchmark_generator.py`, are retained. Their original instructions are in [DistAlgo usage](docs/DISTALGO.md); run those commands from the repository root. The Go/C++ verification described below does not validate the DistAlgo implementation.

## Go quick start

Use Go 1.25.1 or the compatible version specified by each module's `go.mod`.

```powershell
cd project3
go build -o shardbank.exe ./cmd/bank
./shardbank.exe run --tests tests/testcases_new.csv --auto
go test ./...
go vet ./...
```

For Project 1, build `paxosbank.exe` from `project1`; for Project 2, build `pbftbank.exe` from `project2`. Omit `--auto` for the interactive diagnostic prompt.

## C++ quick start

The C++ versions were verified on Windows with MinGW-w64 GCC 16.2 and C++23. CMake and Ninja are used by the build definitions; project READMEs describe the required libraries and commands.

```powershell
cd cpp/project3
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
./build/shardbank_cpp.exe run --tests tests/testcases_new.csv --auto
```

Project 1 produces `paxosbank_cpp.exe`; Project 2 produces `pbftbank_cpp.exe`. Third-party C++ sources and their notices are included in each project's `third_party` directory.

## Reports

| Report | PDF | Editable Word document |
| --- | --- | --- |
| Project 1 | [PDF](reports/CSE535-F25-Project-1-Report-filled.pdf) | [DOCX](reports/CSE535-F25-Project-1-Report-filled.docx) |
| Project 2 | [PDF](reports/CSE535-F25-Project-2-Report-filled.pdf) | [DOCX](reports/CSE535-F25-Project-2-Report-filled.docx) |
| Project 3 | [PDF](reports/CSE535-F25-Project-3-Report-filled.pdf) | [DOCX](reports/CSE535-F25-Project-3-Report-filled.docx) |

Project 3's report was refreshed from the current Go/C++ binaries on September 13, 2026. It covers all 15 test cases, repeated benchmark measurements and a separate description of the optional durability checks. [Captured evidence](report_raw/p3/20260913-storage-refresh/) records the commands, exact output and build provenance. Project 1 and Project 2 reports retain their own recorded capture dates; they were not regenerated in this update.

Timings are observations from the reported machine and workload. Scheduling can change which concurrent transaction succeeds or which replica replies; the reports identify relevant differences between the observed Go and C++ runs.

## Failure simulation and optional persistence

The default assignment runs simulate failure and recovery by disconnecting and reconnecting replica processes. These modes retain process memory; they do not provide recovery after terminating those processes. Project 3 starts each independent CSV test set with a fresh application and protocol state.

Project 3 additionally supports an opt-in learning extension for real process restart:

```powershell
./shardbank.exe run --durable --data durable-data --tests tests/demo.csv --auto
./shardbank.exe run --resume --data durable-data
```

The C++ binary accepts the same flags. `--durable` starts a fresh durable deployment; `--resume` reopens the saved deployment without replaying the CSV or resetting its data. The implementation saves balances, Paxos and 2PC state, undo records, locks and request results before sending dependent messages. Go uses synced bbolt transactions; C++ uses SQLite WAL with `synchronous=FULL`.

Fresh verification covers process termination, prepared transactions awaiting a decision, duplicate requests, nine-node restarts and offline replicas catching up. Recovery requires intact database files and does not resume the driver's CSV position or interrupted multi-node resharding orchestration. Default-mode benchmark measurements do not measure the durable extension. See the Project 3 READMEs and report for details.

## Sources and acknowledgments

Protocol references, assignment-specific decisions, third-party notices and AI-assistance acknowledgments are retained in each implementation's README. These are educational implementations; passing the recorded tests is evidence for the tested scenarios, not a proof over every possible execution.
