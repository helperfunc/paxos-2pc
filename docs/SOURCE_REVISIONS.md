# Imported source revisions

The six implementation histories are parents of the import merge commit. Each directory was imported from the exact tree below; no protocol code was edited during assembly.

| Directory | Commit | Change |
| --- | --- | --- |
| `project1` | `0ace52800f24efe20eb2e4b79329a2c7e901349c` | Add a process-cluster test for recovering a lost late reply |
| `project2` | `e180e63c1ec8405c461518510a121bb89310e9a7` | Fix PBFT proof validation, recovery, and timing measurements |
| `project3` | `5e46eb1a32312e18e2b75352e326ca05a22b88b4` | Add optional durable WAL and process restart recovery |
| `cpp/project1` | `55802fe746703c9dbd8d91a1d569f53bdad0ed27` | Fix request timers and failure-aware control handling |
| `cpp/project2` | `3b16e74ca5631de300cb58e2e6f56b673cbc59e3` | Fix PBFT proof validation, recovery, and timing measurements |
| `cpp/project3` | `feca6c58c117e1c08d9f9b64363a9e223c6704a2` | Reject invalid explicit resume topology before opening storage |

Project 1 was revalidated before committing its outstanding recovery, timer and failure-control fixes. It was later advanced to `0ace528`, which adds `5c073f5` (an abandoned request's outcome now survives a lost reply: clients keep retrying abandoned requests and replicas keep unacknowledged older replies) and its process-cluster test; the C++ `cpp/project1` does not have this change. For that update the Go tests and vet passed and `testcases.csv` and `demo.csv` gave unchanged balances and results, except that the two process-cluster tests (`TestProcessClusterSmoke` and the new `TestProcessClusterRecoversLostLateReply`) could not be run because Windows Defender was blocking builds of `cmd/bank`. Project 2 imports its already committed PBFT corrections; it was not rerun as part of this publication task.

Project 3 was freshly revalidated on September 13, 2026: Go full tests and vet passed; C++ passed 150 tests and 166,163 assertions. Both versions also passed the real nine-process durable/resume CLI checks. Its report was then freshly captured from the same binaries. See the report and capture provenance for commands, scope and limitations.

The existing DistAlgo repository history through `398897595280418f5a84909ff88658b5e23acc11` is retained. Existing root files other than README and .gitignore are unchanged. The previous README is preserved byte-for-byte in `docs/DISTALGO.md`.
