# Merger flush profile: 50 single-batch iterations

The largest measured phase is **ART lookup and conflict recording (39.6%)**. `GroupUpdatesByRowGroup` is measurable at **10.0%**, but repeated row-ID sorting costs more (**14.7%**). No merge algorithm or commit implementation was changed.

## Workload and scope

October 21, 2026, macOS arm64, Release build. The existing nine-column UUID table contains 2,500,000 rows. Each of 50 iterations selects 625,000 existing keys without replacement, regenerates all payloads, and submits one exact-sized batch in one append call. Seed 20261021, one worker thread, one database/process, no excluded warmups, checkpoint threshold 1 TB.

The complete flush averaged **710.38 ms** (median **689.49 ms**, p95 **880.70 ms**). These timings start immediately before `FlushInternal` and include appender collection reset. Input buffering before the automatic flush, log emission, random generation, and **explicit transaction commit are excluded**.

## Where flush time goes

The following rows are non-overlapping exclusive times. Shares are summed phase time / summed total flush time across the 50 iterations.

| Phase | Mean per flush (ms) | Share of flush |
| --- | ---: | ---: |
| ART lookup + record conflicts | 281.59 | 39.64% |
| Remaining UpdateSegment work | 111.88 | 15.75% |
| Repeated row-ID sorting | 104.27 | 14.68% |
| GroupUpdatesByRowGroup | 71.30 | 10.04% |
| Duplicate-target checking | 59.00 | 8.31% |
| All other work | 82.33 | 11.59% |

Remaining UpdateSegment work includes locking, effective-update filtering, version/conflict handling, undo creation, and merging update data; those operations are not individually timed in this pass. Inclusive parent/child durations overlap; consult the raw phase summaries for the full call hierarchy.

ART key preparation averages only **1.81 ms**. The expensive ART region covers lookup traversal plus `VerifyLeaf`/conflict recording and lookup finalization; it does not isolate traversal from conflict-manager bookkeeping. Resolve-defaults/reorder averages **3.16 ms**, and collection coalescing averages **2.03 ms**. They are small in this workload.

## What this says about grouping

- Every flush creates **1,221 buckets** indexed by row group and standard vector position.
- The existing grouping code calls `GetRowGroupByRowNumber` for each of 625,000 input rows, performs repeated tree-map lookups, and moves a bucket out of and back into the map for each row.
- Each bucket allocates selection capacity equal to the entire storage row group, despite covering only one standard vector. The counters report **148,346,400 selection slots** per flush: **565.90 MiB** of requested capacity at four bytes/slot for just 625,000 selected rows. This is requested capacity, not RSS or measured live memory.
- A safe bucket bound after duplicate rejection is at most `STANDARD_VECTOR_SIZE` distinct rows. Using that capacity for these 1,221 buckets would request about **9.54 MiB** of selection storage; a two-pass exact-size layout could request about **2.38 MiB**. These are capacity calculations, not measured savings.
- There are **19,536 SortSelectionVector calls per flush**: 1,221 groups × eight payload columns × two segments (value and validity). The same group row IDs are repeatedly sorted. The standard column update explicitly updates both its value and validity storage.

## Optimization order suggested by these measurements

1. Improve grouping allocation and access: update map entries by reference, avoid redundant lookups and move-out/move-back, and use vector-sized or exact-size selection buffers. Then compare with the profiling-disabled baseline while checking correctness.
2. Order each grouped selection once by row ID, keeping payloads aligned, so downstream per-column/value/validity sorting can take its sorted fast path. Retain duplicate-target and transaction semantics. This targets grouping and a larger downstream cost together.
3. Investigate the ART lookup/VerifyLeaf/conflict-recording loop with a focused CPU profile or finer batched instrumentation. It is the largest measured region; this run does not establish which internal part is dominant.
4. Review the unordered_set allocation/probing in duplicate-target checking, ideally reusing ordering information while preserving duplicate rejection.

Eliminating all measured grouping work would remove only about 10% of this flush; actual improvements will be smaller unless they also reduce downstream work. These are proposed experiments, not implemented speedups.

## Validation and timing control

The profiled run and the profiling-disabled control each completed 50 iterations and verified all **22,500,000 final cells**. Their database library and instrumentation source hashes match. All 50 profiles contain one complete 625,000-row flush, consistent grouping counters, and exclusive timings that reconcile to total flush within output rounding. The control emitted no profile lines. A small three-iteration profiling smoke test also passed.

Median external append time was **692.88 ms** with profiling and **700.45 ms** with profiling disabled. External append includes buffering and, when enabled, report emission; it is broader than the internal flush timer. Run-to-run variation exceeds any overhead isolated by this sequential comparison, so this is not a precise timer-overhead estimate or an optimization result. The profiled phase durations include timer bookkeeping; no per-row timers were added to grouping or ART lookup.

## Reproduce and inspect

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-uuid-profile-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-uuid-control-repeat
```

Profiling is opt-in with `DUCKDB_MERGER_PROFILE=1`, read at process start/first flush. It activates thread-local timers only inside nonempty Merger flushes. Default-disabled scopes do not read clocks or emit diagnostics. It is separate from SQL query profiling.

- [Per-flush raw profiles](uuid-flush-profile-50.jsonl)
- [Per-iteration phase CSV](uuid-flush-profile-50.phases.csv)
- [Inclusive/exclusive phase summary](uuid-flush-profile-50.phases.summary.json)
- [Benchmark measurements](uuid-flush-profile-50.csv)
- [Profile metadata and source hashes](uuid-flush-profile-50.metadata.json)
- [Profile and verification log](uuid-flush-profile-50.log)
- [Instrumentation source patch, including new header](uuid-flush-profile-50.source.diff)
- [Disabled control measurements](uuid-flush-control-50.csv)
- [Disabled control metadata](uuid-flush-control-50.metadata.json)
- [Disabled control verification log](uuid-flush-control-50.log)
