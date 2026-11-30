# Optimized UUID Merger: 1,000 iterations

The current implementation completed **1,000 control iterations** with **341.91 ms median**, **346.06 ms mean**, and **409.36 ms p99** append-and-merge time, excluding commit. A separate 1,000-iteration instrumented run identifies the remaining flush costs. Both runs verified all **22,500,000 final cells**.

## Workload and measurement

- 2,500,000 initial rows; UUID primary key and the eight requested typed payload columns.
- A fresh sample of 625,000 unique existing keys per iteration, eight randomized payload values; **625 million row updates per run**.
- One exact-sized native DataChunk and one AppendDataChunk call per iteration; no caller-side chunk alignment or slicing. Arrow conversion is not measured.
- One worker, on-disk database, seed 20261021, one transaction/commit per iteration; initial checkpoint and 1 TB automatic checkpoint threshold.
- Default scoped buffer reuse and eight-lane lookup; no experiment overrides. Buffer diagnostics disabled in both runs; Merger profiling enabled only in the separate profile run.
- Preparation, initial load, and full final-state verification excluded from upsert timings. No excluded warmups, iterations, or outliers.
- Control and profile ran sequentially without our concurrent builds/tests. No engine changes were made for this round. Source fingerprints and library hashes match between runs and the current files.
- The rebuild includes intervening Anybase comment-boundary edits relative to the preceding 50-iteration run. Its binary hash therefore differs; this report records the current hash rather than treating those binaries as identical.

## Uninstrumented control

| Measurement | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Append, including automatic merge | 346.06 | 341.91 | 363.91 | 409.36 |
| Final flush / Close | 0.00 | 0.00 | 0.00 | 0.00 |
| Append + final flush, excluding commit | 346.06 | 341.91 | 363.91 | 409.36 |
| Commit, recorded separately | 137.59 | 135.18 | 170.13 | 208.38 |
| Begin through commit | 483.80 | 477.74 | 529.49 | 600.72 |
| Batch preparation, excluded | 80.96 | 80.20 | 89.03 | 104.53 |

Append auto-flushes the entire oversized batch. Close therefore has effectively no remaining work. Phase medians are independent and need not add to the total median.

| Iterations | Append median (ms) | Commit median (ms) |
| --- | ---: | ---: |
| 1–100 | 343.84 | 128.48 |
| 101–200 | 342.09 | 119.17 |
| 201–300 | 340.87 | 129.07 |
| 301–400 | 340.51 | 140.61 |
| 401–500 | 340.81 | 127.00 |
| 501–600 | 340.39 | 132.36 |
| 601–700 | 342.92 | 145.89 |
| 701–800 | 341.69 | 138.81 |
| 801–900 | 342.76 | 144.10 |
| 901–1000 | 343.32 | 140.77 |

The first/last 100 append medians are **343.84/343.32 ms** (-0.15%). No substantial upward median drift appeared in this run. All excursions are retained, including the **814.92 ms** maximum.

The preceding optimized 50-iteration controls measured 346.59 and 351.54 ms median append time. This longer run is consistent with those results; sequential runs on one machine do not isolate a statistically significant difference.

For historical context, the original 1,000-iteration baseline had **880.76 ms** median append plus all flushes. That run predates the single application-sized input batch and all subsequent optimizations. It is not a controlled comparison of the most recent change; comparing its append column alone would also omit its substantial final flush.

## Separate 1,000-iteration flush profile

Mean internal flush: **349.57 ms**; median **343.87 ms**. The following rows use **exclusive** time, avoiding double-counting nested regions. These are measured with instrumentation and must not be subtracted directly from the uninstrumented control.

| Region | Mean exclusive (ms) | Share of flush | Calls / flush |
| --- | ---: | ---: | ---: |
| `update_segment` | 111.34 | 31.85% | 19536 |
| `art_lookup_and_record_conflicts` | 93.11 | 26.64% | 2 |
| `group_updates_by_row_group` | 49.28 | 14.10% | 1 |
| `sort_group_selection` | 20.32 | 5.81% | 1221 |
| `data_table_update` | 20.03 | 5.73% | 1221 |
| `update_segment_statistics` | 14.12 | 4.04% | 19536 |
| `fetch_base_column_data` | 12.98 | 3.71% | 9768 |
| `unordered_update_dispatch` | 5.93 | 1.70% | 1 |
| `update_segment_sort_ids` | 3.86 | 1.10% | 19536 |
| `column_data_update` | 3.51 | 1.00% | 9768 |
| `resolve_defaults_reorder` | 3.11 | 0.89% | 1 |
| `row_group_update_columns` | 2.46 | 0.70% | 1221 |

Every flush retained 1,221 groups, 2,500,608 selection slots, 1,221 group sorts, zero segment sorts, and 19,536 segment-sort fast paths. Exclusive times reconcile with the whole flush within rounding. The ART region includes traversal, leaf verification, and conflict recording.

## Recommended next work

1. **Split and optimize storage update merging first.** `UpdateSegment::Update` is the largest remaining exclusive region. Add subphase timing for version/conflict-chain processing, undo allocation, first initialization, and `merge_update_function`, plus counters for dense versus sparse base state and new versus existing transaction nodes. Those internals are currently combined; the profile does not yet prove which dominates.

   The strongest code-level candidate is `MergeUpdateLoopInternal` in `src/storage/table/update_segment.cpp`. It rebuilds temporary arrays and copies the merged base values and tuple IDs on every update, including unchanged entries. Repeated 25% sampling is expected to make most base vectors fully populated, but density has not been measured. A guarded dense-vector path could save old selected values to undo and scatter new values directly into the base array, avoiding the full base merge/copy. Start with fixed-width types and preserve generic fallbacks. Keep conflict checks, visibility chains, rollback values, NULL validity, string ownership, and repeated updates within one transaction intact. No gain is claimed until isolated measurements and rollback/concurrency regressions pass.

2. **Revisit grouping lookups.** `GroupUpdatesByRowGroup` still calls `GetRowGroupByRowNumber` and performs a map lookup for every input row. The segment-tree call acquires a lock. A flush-scoped mapping of actual row-group ranges and vector buckets could amortize those operations while preserving stable group iteration. Do not infer row-group boundaries from a fixed arithmetic size: partial groups, checkpoint/reload, and append history must remain correct. The measured grouping region contains both lookup and selection construction; it does not isolate the lock or map cost.

3. **Reduce per-group update setup and copies.** `DataTable::Update` repeatedly constructs slice state, classifies local/global rows, slices, and flattens payloads and row IDs. The caller already emits sorted groups and separates conflict handling by storage location. Investigate passing that proven context into a dedicated path, and reusing update/chunk state across groups where constraint-state lifetimes permit. The measured exclusive region also includes other dispatch work, so the entire region is not assumed removable.

The remaining ART region is still material, but storage merging is now larger. Defaults, key preparation, and duplicate-target checks are much smaller and should follow the larger measured costs. Commit optimization remains outside this round. Engine behavior was not changed during this analysis.

## Artifacts and reproduction

- [Control measurements](uuid-optimized-control-1000.csv), [summary](uuid-optimized-control-1000.summary.json), [metadata](uuid-optimized-control-1000.metadata.json), [verification log](uuid-optimized-control-1000.log).
- [Profile measurements](uuid-optimized-profile-1000.csv), [phase summary](uuid-optimized-profile-1000.phases.summary.json), [raw phases](uuid-optimized-profile-1000.phases.jsonl), [metadata](uuid-optimized-profile-1000.metadata.json), [verification log](uuid-optimized-profile-1000.log).
- [Comparison, 100-iteration blocks, phase blocks, counters, and hash](uuid-optimized-1000.comparison.json).

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --output build/merger-optimized-control-1000-repeat
python3 benchmark/merger/run_uuid.py --iterations 1000 --profile --output build/merger-optimized-profile-1000-repeat
```
