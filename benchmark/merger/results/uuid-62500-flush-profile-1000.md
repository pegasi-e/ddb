# Merger flush profile: 62,500 changes, 1,000 iterations

**Storage merging is the leading optimization target.** Rebuilding accumulated base arrays averages **31.34 ms** and capturing rollback values averages **17.10 ms**. Together they consume **43.11% of internal flush time**. ART lookup/conflict recording is now **9.91 ms / 8.82%**. No optimization behavior was changed in this round.

## Workload and controls

- 2,500,000 initial rows in the nine-column UUID-primary-key schema; 62,500 distinct existing keys randomly sampled in random order each iteration (2.5%); fresh values for all eight fixed-width payload columns. Seed 20261021.
- Each run performs 1,000 iterations / 62.5 million row updates in one on-disk database, one worker, one commit per iteration, and one exact-sized native DataChunk/AppendDataChunk call per iteration.
- Initial load/checkpoint, input generation, and full final-state verification are untimed. Automatic checkpoint threshold is 1 TB. No warmups, iterations, or outliers are excluded.
- A matching unprofiled control and separate profiled run use identical source and library hashes, default ART buffer reuse/eight lanes, and no experiment overrides. No concurrent build/test work ran during either benchmark.
- Both runs verified **all 22,500,000 final cells**. The three-iteration profiling smoke run also verified all cells.
- The 62,500-row batch is below the automatic flush threshold. The merge occurs during Close; compare append plus final flush, not append alone. Commit is excluded from the flush profile.

| Append + final flush, excluding commit | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Same-build control, profiling disabled | 107.05 | 106.52 | 116.64 | 138.81 |
| Profiling enabled | 112.81 | 112.11 | 121.70 | 136.67 |

The enabled run averaged **5.75 ms / 5.37%** more than the matching control. This difference includes instrumentation and sequential-run variation; it is not an isolated overhead estimate. The earlier build without profiling code averaged 103.51 ms. Neither comparison represents an optimization gain.

## Exclusive phase ranking

Mean internal flush: **112.37 ms**. All rows below use exclusive time to avoid counting child regions twice. Timers are diagnostics with overhead, not exact uninstrumented costs.

| Region | Mean exclusive (ms) | Flush share |
| --- | ---: | ---: |
| `update_merge_rebuild_base` | 31.34 | 27.89% |
| `update_merge_capture_undo` | 17.10 | 15.22% |
| `fetch_base_column_data` | 12.58 | 11.20% |
| `art_lookup_and_record_conflicts` | 9.91 | 8.82% |
| `data_table_update` | 5.98 | 5.32% |
| `update_segment` | 5.49 | 4.89% |
| `group_updates_by_row_group` | 5.15 | 4.58% |
| `unordered_update_dispatch` | 3.84 | 3.41% |
| `column_data_update` | 3.39 | 3.02% |
| `update_segment_undo_allocation` | 2.86 | 2.54% |
| `row_group_update_columns` | 2.48 | 2.21% |
| `create_update_chunk` | 1.53 | 1.36% |
| `update_segment_statistics` | 1.51 | 1.35% |
| `row_group_collection_update` | 1.49 | 1.32% |
| `sort_group_selection` | 1.48 | 1.32% |

Undo allocation averages **2.86 ms**, conflict-chain checks **0.18 ms**, segment-lock acquisition **0.71 ms**, and duplicate-target checks **0.11 ms**. The two array-processing loops are considerably larger in this workload. Timers do not isolate all higher-level locks, allocator behavior, or hardware stalls.

## What the counters establish

- Every flush touches **1,221 storage-vector groups** despite updating only 2.5% of table rows. Group capacity remains 2,500,608 selection slots. Sorting occurs once per group; all 19,536 segment sort checks take the sorted fast path.
- After iteration 1, each flush merges **9,768 existing numeric update nodes** and creates a fresh transaction node for each. No existing transaction update nodes are reused in this workload. Validity updates take the effective-empty path (9,768 calls per flush); no validity/string merges occur.
- Each later iteration changes **500,000 numeric column entries** (62,500 rows × eight payload columns), yet mature base-array rebuilds emit **20,000,000 entries** across the same columns. These entry counts are not table-row counts.
- Across the complete run, rebuilt base arrays average **160.38 MiB** per flush, versus **4.17 MiB** for captured undo arrays. Mature base arrays emit **166.89 MiB / 175 MB** per flush, including values and tuple IDs. These counters describe output representations; they are not hardware memory traffic, allocation volume, or RSS. The implementation writes temporary arrays and then copies them back.
- **67.31%** of all existing-base merge calls see `base_info.N == STANDARD_VECTOR_SIZE`. The final partial storage vector does not meet that exact dense guard.

| Iterations | Dense existing-base merge calls | Mean base-array output (MiB / flush) | Mean base rebuild (ms) | Mean undo capture (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1–100 | 0.00% | 106.94 | 23.12 | 12.88 |
| 101–200 | 0.00% | 162.12 | 32.25 | 17.60 |
| 201–300 | 7.58% | 166.51 | 32.40 | 17.64 |
| 301–400 | 69.40% | 166.86 | 32.58 | 17.79 |
| 401–500 | 96.41% | 166.89 | 32.12 | 17.44 |
| 501–600 | 99.38% | 166.89 | 32.01 | 17.41 |
| 601–700 | 99.86% | 166.89 | 32.21 | 17.51 |
| 701–800 | 99.92% | 166.89 | 32.37 | 17.67 |
| 801–900 | 99.92% | 166.89 | 32.13 | 17.47 |
| 901–1000 | 99.92% | 166.89 | 32.22 | 17.60 |

## Recommended optimization sequence

1. **Add a guarded dense-base path in `MergeUpdateLoopInternal`.** When the base tuples cover the complete storage vector and the transaction update node is new/empty, capture the selected previous values directly into undo and overwrite only the selected base positions. This can avoid the full base-array merge/copy and the forward scan through base tuple IDs during undo capture. Retain the existing conflict checks, transaction-node creation/linking, statistics, rollback history, and selection semantics. Start with fixed-width values and preserve generic fallbacks for sparse/partial vectors, existing transaction nodes, strings, and any aliasing/lifetime case that cannot safely use the direct path. Validate NULLs, repeat updates within a transaction, rollback, concurrent snapshots/conflicts, and checkpoint/reopen before comparing timings. **48.44 ms is measured work in the target regions, not a promised time saving.**

2. **Investigate lazy numeric base-data fetching.** `StandardColumnData::Update` fetches the original value and validity vectors before consulting the update segment. For a proven complete update base, previous values are already available in that base. Split the 12.58 ms fetch timer into value/validity reads, then determine whether a locked dense-state path can defer unnecessary numeric fetching. Preserve lock ordering and the sparse/first-update fallback; do not assume the entire combined fetch region is removable.

3. **Reduce repeated per-group wrapper allocation and copying.** Examine the `DataChunk::Initialize` immediately followed by references in unordered dispatch and `CreateUpdateChunk`, plus DataTable slicing/flattening and per-group state creation. Reference-only chunk initialization or safely reusing state may avoid redundant allocations. The measured regions also contain other work, so no allocator saving is inferred solely from their totals. Grouping itself is now 5.15 ms / 4.58%, group sorting 1.48 ms / 1.32%, and ART 9.91 ms / 8.82%; these are lower priorities than the merge loops.

**Transfer to live traffic depends on state.** No calls were dense in the first 100 iterations, versus **99.92%** in the last 100. This benchmark suppresses automatic checkpoints, allowing update state to accumulate. A dense-state optimization must also be measured on fresh/sparse state and the application’s normal checkpoint schedule before assuming its steady-state gain transfers to live updates. Commit remains outside this investigation.

## Validation and artifacts

- Rebuilt library and unittest runner. Default mode passed **13,924 assertions in 14 Merger cases** plus **651 assertions in 19 selected SQL cases**. Profiling-enabled mode repeated the 14 Merger cases and passed the same **13,924 assertions**. This is targeted validation, not a full-suite claim.
- Each of the 1,000 profiles completed and reconciled exclusive times with the whole internal flush within rounding. Counter identities, all row counts, and current source/library fingerprints were checked. `git diff --check` passed.
- Profiling is opt-in via `--profile` / `DUCKDB_MERGER_PROFILE=1`; default mode reads no clocks and emits no diagnostics, but disabled scope checks still exist. ART buffer-cache diagnostics were not restored. All changes in this round are measurement-related.
- [Comparison, counters, phase distributions, and 100-iteration blocks](uuid-62500-flush-profile-1000.comparison.json).
- [Control measurements](uuid-62500-instrumented-control-1000.csv), [control metadata](uuid-62500-instrumented-control-1000.metadata.json), [verification log](uuid-62500-instrumented-control-1000.log).
- [Profile measurements](uuid-62500-detailed-profile-1000.csv), [phase summary](uuid-62500-detailed-profile-1000.phases.summary.json), [raw profiles/counters](uuid-62500-detailed-profile-1000.phases.jsonl), [profile metadata](uuid-62500-detailed-profile-1000.metadata.json), [verification log](uuid-62500-detailed-profile-1000.log).
- [Instrumentation patch](uuid-62500-flush-profile-1000.instrumentation.diff), [profiler header snapshot](uuid-62500-flush-profile-1000.profiler.hpp).
- [Default Merger tests](uuid-62500-flush-profile-1000.default-tests.log), [enabled Merger tests](uuid-62500-flush-profile-1000.enabled-tests.log), [SQL tests](uuid-62500-flush-profile-1000.sql-tests.log).

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --output build/merger-62500-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --profile --output build/merger-62500-profile-repeat
```
