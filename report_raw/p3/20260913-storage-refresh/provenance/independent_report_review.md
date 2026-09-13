# Independent Project 3 report QA — 2026-09-13

Scope: inspect the new primary stdout captures and later compare the report draft. No implementation/test/benchmark changes. Author owns the captures and report. This review does not treat parser output as independent evidence.

## Observed functional results

Primary files: `report_raw/p3/20260913-storage-refresh/{go,cpp}_functional/stdout.txt`.

- Cases 1–10 all print preserved total 90000 in both languages.
- Case 1: 3 successful transfers, 2 reads (11), 3 initial views. All replicas agree.
- Case 2: 3 successful transfers, 2 transfer timeouts, 2 read timeouts; 3/7 replies. Both retain locks on n1 items 1005/1006 and n4 items 3003/3004 after quorum loss. Disconnected n3/n6 still show initial balance 10.
- Case 3: 7 successful transfers plus 2 reads, leader changes from n7 to n8 at ballot (2,8), carrying 5 entries; failed n7 has only the first 5 entries and stale balances for the last 2 transfers. Both have 2 views and no locks in final status.
- Case 4: both have 2 successful transfers, 2 aborted transfers, and 3 read replies. Outcomes differ: Go admits (3001,3003,10) and rejects (3001,3002,1), giving items 3001/3002/3003 = 0/10/20. C++ admits (3001,3002,1) and rejects the amount-10 transfer, giving 9/11/10. Both admit (3004,3005,1) and abort (3004,3006,9). This is an admission/lock-order difference, not an inconsistent-replica result.
- Case 5: all 6 cross-shard transfers commit, 3 initial views, offline n3/n6/n9 remain at 10.
- Case 6: 12 transfers commit and 3 reads reply; reads of 6/7/6008 are 9/11/9. Three initial views; failed n3/n6/n9 miss later entries as shown by individual table queries. No final locks.
- Case 7: both have 2 successes, 3 aborts, and 1 transfer timeout; 5/6 replies. Go admits (2,3001,1) and aborts (1,3001,1), whereas C++ admits the opposite; items 1/2 are Go 10/9 versus C++ 9/10. Both commit (4,6001,1). Four views; n2's view (2,2) carries 8 entries and commit-upto 4. Go retains item 3001 locks on n4/n5 for client:50 at final status; C++ retains none. A report must not claim every participant was finalized or unlocked in Go.
- Case 8: both have 5 successful transfers, 2 aborted transfers, and a read of 6001 = 11; 8/8 replies. Both elect n2/n5/n8 and record 6 views. Go's c2 view has 4:C committed=false and c3 view has 2:C committed=false; the C++ copies of these entries have committed=true. Go's failed n4 retains item 3002 and failed n7 retains item 6001; active successors release their locks. C++ final status has no locks. The balances match across languages despite these differences.
- Case 9: both commit all 10 transfers. Failed n2 has lastExec 8 while n1/n3 have 10, and keeps stale 1001=8, 1004=10, 1005=11. Reshard output proposes (4001,c2,c1), reducing planned cross-shard count 4->0, but relocation is refused because n2 is failed. Post-request PrintBalance 4001 is still n4/n5/n6=12. This is a proposed plan followed by refusal, not successful movement.
- Case 10: both commit all 300 transfers, show 600 modified items, 3 initial views and total 90000. Every touched odd item is 9 and its paired even item is 11 in each shard. Go reported 0.086 s; C++ 0.057 s. These are default-mode functional captures, not durable-mode measurements.

The consequential differences above were sent to the author before drafting. No incorrect final-draft claim is asserted until the draft is inspected.

## Pending at initial review

Case 15, all 36 benchmark repetitions (18 per language across cases 11–14), and the final draft/appendix still require review after their captures finish. The author is running them; this reviewer must not create competing load during the benchmark window.

## Case 15 and current narrative review

Both case-15 raw stdout files were inspected after completion. The 5x5 topology has the first three nodes of each cluster active and the other two simulated failed. Both languages report 10/10 committed transfers, five views, active nodes at lastExec/maxSeq 4, failed nodes at 0, no final locks, and total 90000. Failed nodes keep initial balances of 10. The active-node balance vectors agree between languages. Go elects c5 leader n21 at ballot (1,21); C++ elects n22 at ballot (2,22). The other four leaders are n1/n6/n11/n16 with round-1 ballots. Go reports wall time 0.076 s; C++ 0.823 s, with the c5-bound transfers around 811–818 ms. These are observed scheduling/election differences in these captures.

The current builder now accurately describes the functional differences above, Case 9's refused move, and Case 15's different c5 leaders. Its separate optional-durability appendix's 149 Go top-level tests (246 including subtests), go vet, and 150 C++ tests / 166163 assertions match the copied 13 September verification. Default report cases are explicitly distinguished from opt-in durable mode; no durable performance claim is made. The appendix describes intact-database process recovery and excludes interrupted distributed FLUSH/reshard orchestration, consistent with the recorded contract.

Pending: all 36 completed benchmark repetitions and corresponding migration/performance assertions, then final DOCX tables, quotations, and narrative. Benchmark configuration alone is not treated as evidence that a repetition completed. No final artifact has been generated at this review point.

## Completed benchmark and final-content QA

All eight benchmark stdout files were read directly. There are 36 completed repetitions: for each language, 3 in Case 11, 9 in Case 12 (3 each linearizable/sequential/eventual), 3 in Case 13, and 3 in Case 14. Each group ends in a preserved-total invariant. Every repetition reports zero no-reply. Generated-mix and outcomes-plus-provisional-accept counts reconcile to the requested request count; all provisional accepts have a recorded final outcome. All eight capture manifests report exit 0 without timeout, and their stdout/stderr hashes match the files.

Case 13 really performs migration after its third repetition: Go relocates 180 records, planned cross-shard count 345 to 162; C++ relocates 193, 365 to 167. Both print that the mapping was updated on every node, followed by preserved total. These counts describe placement analysis, not a measured post-migration throughput improvement.

Eventual replies require the report's provisional wording: Go trial 1 accepts 589 writes but later reports 1 aborted/588 success; C++ trials 1 and 3 each include one accepted write that later aborts. Case 14 C++ has two insufficient-funds results per trial; Go has none. The final report includes these exact outputs and does not claim all aborted/rejected requests were lock conflicts or all provisional accepts committed.

The final DOCX at this review point is `tmp/pdfs/p3-storage-refresh-20260913/CSE535-F25-Project-3-Report-filled.docx`, SHA-256 `b6029a28ecbadd9454fd3631b983c5db7e5d8c5276a742cd03bfab4d2afbe8de`. The independent checker in this QA directory reads only raw stdout, command-to-response associations, manifests, and the DOCX XML. It does not consume the author's parser or expected-table values. It verifies 1100 balance cells across 12 tables, the fifteen case headings, all five grouped C++/Go balance differences, and 63 complete raw output blocks including the 36 benchmark repetitions. All comparisons passed. The 788 explicitly observed node balance values cover both languages; absent non-owner cells correctly remain dashes. Case 2's unchanged PrintDB values agree with separately observed PrintBalance 10.

I also read all non-code final DOCX prose. No substantive incorrect claim remains in the functional discussion, benchmark interpretation, or opt-in durability appendix. The appendix's implementation/test claims match the 13 September copied provenance and correctly distinguish default F/R captures from optional synchronized restart mode. It does not promise recovery of interrupted distributed migration/FLUSH orchestration or certify physical power loss.

Submission fields Name and Student ID remain blank in the provided template; they were not invented. The author was informed. Content QA is complete. Rendering, visual inspection of every page, final PDF fidelity, and copying the final deliverables remain owned by the report author; this content check alone does not certify page layout.
