# Four Merger optimizations outside UpdateSegment

All four changes are implemented. On the 2.5-million-row UUID table with 62,500 random existing-key changes per iteration, mean append plus final flush fell from **107.05 ms to 89.86 ms** (**16.06% lower**) over 1,000 iterations. Median fell from **106.52 ms to 90.67 ms** (**14.88% lower**). Commit is excluded.

`UpdateSegment.cpp` and `update_segment.hpp` are **byte-for-byte unchanged from the start of this round**, including their existing instrumentation. All existing UpdateSegment counters match the starting profile in every one of the 1,000 iterations. No commit-path optimization was made.

## Implementation

1. **Reference-only chunks.** `CreateUpdateChunk`, conflict wrappers, and ordered/unordered group wrappers initialize empty vectors before referencing input columns. The unused update-type-list calculation is removed. Group/update chunks are reused across groups rather than allocating their wrappers every time.

2. **Update-state reuse and guarded dispatch.** One lazily created `TableUpdateState` is reused for the global groups in a conflict-handling pass. Table-main/transaction checks and per-group constraint checks remain in place. Merger marks eligible global groups, and the fast path verifies their actual row IDs before bypassing local/global selection construction and identity slicing. Other callers and mixed groups retain generic classification.

3. **Actual-range grouping cache.** Only touched row groups are resolved through storage. Their real start/end ranges are cached for the flush, with directly indexed vector buckets within each range. Final traversal remains ordered by row-group index and then vector index. Partial groups and growth are handled using actual metadata rather than a fixed row-group-size assumption. Bucket selection capacity remains bounded by STANDARD_VECTOR_SIZE; duplicate-target rejection is unchanged.

4. **Scoped column fetch reuse.** A thread-local RAII scope is active only during this Merger flush and for its target table. Fixed-width MAIN_TABLE columns reuse vector buffers and forward compression scan state. Buffers are reset and data/validity are fetched again on every call; this is not a cache of decoded values. Column and segment ownership is retained, the tree node and segment identity are refreshed each fetch, and scans restart on column/segment changes or backward reads. Segment-crossing fetches reset the retained state afterward. Strings and mutable transaction-local columns use the original fetch implementation. Scope destruction and exception unwind release the state and restore any outer scope.

The regressions also required two correctness guards: oversized CHECK expressions are evaluated in standard-sized slices because expression result/intermediate buffers have standard capacity; transaction-local row IDs use standard-chunk update dispatch rather than committed row-group ranges. These guards preserve checked updates and mixed committed/local batches without changing UpdateSegment.

All new functional code and tests are enclosed in `// start Anybase changes` / `// end Anybase changes` blocks or an existing enclosing block. Measurement-only hooks remain opt-in. Tests are consolidated in `test/appender/test_merger.cpp`; `test/appender/CMakeLists.txt` is unchanged.

## Full 1,000-iteration comparison

| Append + final flush, excluding commit | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Starting implementation | 107.05 | 106.52 | 116.64 | 138.81 |
| Final implementation | 89.86 | 90.67 | 94.25 | 98.02 |

The starting 1,000-iteration control was collected in the preceding profiling round. Its library hash matches the fresh starting 100-iteration control from this round exactly. Final control/profile source and library hashes match each other and the saved current files. Benchmarks ran sequentially without our concurrent builds/tests. These are observations on one machine, not confidence intervals or a guaranteed production gain.

Every run retains the nine-column schema, seed 20261021, one worker, one temporary on-disk database, a fresh sample of 62,500 distinct existing keys each iteration, fresh payload values, one exact-sized native DataChunk and append call, one transaction/commit per iteration, an initial checkpoint, and a 1 TB automatic checkpoint threshold. Preparation and final verification are untimed. No warmups, iterations, or outliers are excluded. Each final run performs 62.5 million row updates and verifies all **22,500,000 final cells**.

The batch is below the automatic flush threshold, so merging occurs during Close. The reported metric is calculated by adding append and final-flush time for each iteration before calculating its distribution. Native batch preparation is measured separately; Arrow conversion is not included.

## Staged checks

| Stage | Iterations | Mean append + flush (ms) | Median (ms) |
| --- | ---: | ---: | ---: |
| Fresh starting control | 100 | 95.85 | 98.34 |
| 1. Reference-only initialization | 100 | 92.70 | 94.05 |
| 2. Update/chunk-state reuse and dispatch | 100 | 86.73 | 89.88 |
| 3. Actual-range grouping cache | 100 | 83.53 | 85.48 |
| 4. Final configuration, first 100 of full control | 100 | 78.16 | 80.33 |

The final row is the matching input prefix of the complete 1,000-iteration run, not an additional standalone control. Startup-state evolution means these 100-iteration numbers should not be compared directly with whole-run means. All samples remain included in the full comparison. Sequential measurements and variation limit attribution of small differences to an individual change. A separate 100-iteration fetch-reuse pilot profile also passed full verification; it predates the final ownership/eligibility/correctness guards and is not used for the final performance claim.

## Separate full profiles

The final profiling-enabled run averaged **96.17 ms** externally and **95.77 ms** internally. The unprofiled control averaged **89.86 ms**. Fine timers add overhead; profiled phase differences are diagnostic and cannot be subtracted directly from unprofiled totals.

| Region | Before mean exclusive (ms) | After mean exclusive (ms) |
| --- | ---: | ---: |
| `group_updates_by_row_group` | 5.15 | 1.62 |
| `create_update_chunk` | 1.53 | 0.43 |
| `unordered_update_dispatch` | 3.84 | 1.29 |
| `data_table_update` | 5.98 | 3.31 |
| `column_data_update` | 3.39 | 1.30 |
| `fetch_base_column_data` | 12.58 | 11.73 |
| `initialize_update_state` | 0.09 | 0.02 |
| `art_lookup_and_record_conflicts` | 9.91 | 9.52 |
| `update_merge_rebuild_base` | 31.34 | 30.53 |
| `update_merge_capture_undo` | 17.10 | 16.50 |

Base fetching improved modestly on this randomized fixed-width workload. The fetch cache reduces allocations and scan initialization but still reads/decodes every required base vector; it does not skip fetching based on update density. The unchanged ART and UpdateSegment loops can show timing variation or indirect locality effects; those changes are not claimed as algorithm changes.

Counters were constant across all 1,000 final profiles:

| Counter | Per flush |
| --- | ---: |
| `update_state_creations` | 1 |
| `group_range_resolutions` | 21 |
| `fetch_buffer_allocations` | 8 |
| `fetch_buffer_reuses` | 9760 |
| `fetch_scan_resumes` | 18998 |
| `fetch_scan_resets` | 538 |

This confirms one actual update-state creation, 21 storage row-group resolutions for 62,500 input keys, eight reusable base buffers, and forward scan-state reuse on 18,998 of 19,536 fetches. The flush still contains 1,221 vector groups, 2,500,608 selection slots, 1,221 group sorts, zero segment sorts, and 19,536 sorted fast paths. All 1,000 old/new UpdateSegment counter dictionaries match exactly, and exclusive times reconcile with whole-flush time within rounding.

## Correctness validation

- Rebuilt the library and unittest runner. Final default mode passed **13,981 assertions in 16 Merger cases** plus **651 assertions in 19 SQL cases**: **14,632 assertions in 35 cases**. Profiling-enabled mode repeated the 16 Merger cases and passed the same 13,981 assertions. This is targeted validation, not a full-suite claim.
- New tests cover shuffled committed/local keys spanning multiple vectors, nullable numeric values, long strings, large CHECK evaluation including a violation at the end of an oversized input, exception cleanup, rollback, skipped vectors, cold persisted indexes, RLE/bitpacking/uncompressed storage, and checkpoint/reopen verification.
- Existing tests cover full buckets, partial row groups, duplicate targets, defaults, multiple constraints, visible row IDs, UUID/string/compound ART keys, foreign keys, transactions, and rollback.
- All short controls, the pilot profile, and both final 1,000-iteration runs verified every final cell. Source/library hashes, counter invariants, unchanged UpdateSegment files and CMake registration, and `git diff --check` were verified.

## Artifacts

- [Comparison and counters](uuid-four-outside-update-segment.comparison.json), [round-only code/test/measurement patch](uuid-four-outside-update-segment.changes.diff).
- [Final control measurements](uuid-four-final-control-1000.csv), [metadata](uuid-four-final-control-1000.metadata.json), [verification log](uuid-four-final-control-1000.log).
- [Final profile measurements](uuid-four-final-profile-1000.csv), [phase summary](uuid-four-final-profile-1000.phases.summary.json), [raw phases/counters](uuid-four-final-profile-1000.phases.jsonl), [metadata](uuid-four-final-profile-1000.metadata.json).
- [Fresh starting control](uuid-four-0-control-100.csv), [allocation stage](uuid-four-1-control-100.csv), [state-reuse stage](uuid-four-2-control-100.csv), [grouping stage](uuid-four-3-control-100.csv), [fetch-reuse pilot](uuid-four-4-profile-100.phases.summary.json).
- [Default Merger tests](uuid-four-outside-update-segment.merger-tests.log), [enabled Merger tests](uuid-four-outside-update-segment.enabled-tests.log), [SQL tests](uuid-four-outside-update-segment.sql-tests.log).

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --output build/merger-four-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --profile --output build/merger-four-profile-repeat
```
