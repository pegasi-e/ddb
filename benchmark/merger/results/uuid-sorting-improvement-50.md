# Sort each Merger group once: 50-iteration comparison

Sorting each group's shared selection once reduced the profiling-disabled benchmark median from **689.10 ms to 617.19 ms**, an observed **10.44% reduction**, excluding commit. Combined sorting work averaged **110.90 ms before and 25.09 ms after** (**77.37% lower**), including the new group-level sort.

## Change and correctness

The prior grouping optimization is retained. After grouping, `PerformUnOrderedUpdate` sorts each bucket’s existing selection by its referenced row ID, before applying that same selection to both the payload chunk and row-ID vector. Already-sorted buckets skip the actual group sort. There is no additional large batch copy.

This gives each downstream value and validity segment ascending row IDs, allowing the existing `SortSelectionVector` sortedness check to return immediately. Its sorting/duplicate-elimination algorithm is unchanged; only diagnostic counters were added there. Duplicate-target rejection still occurs before grouping, and per-column safety checks remain enabled. Ordering within a group is deliberately changed to row-ID order; key/payload alignment is preserved. The map group order, grouping capacity, ART lookup, and commit path are unchanged.

## Profiling-disabled control comparison

Each run performed 50 iterations on the same nine-column UUID workload: 2,500,000 initial rows, one exact-sized 625,000-row update batch per iteration, fresh 25% sampling without replacement, seed 20261021, one worker thread, an on-disk database, and checkpoint threshold 1 TB. No warmups or outliers were excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 689.10 | 617.19 | 10.44% |
| Mean | 726.17 | 666.60 | 8.20% |
| p95 | 971.20 | 897.33 | 7.61% |
| p99 | 1053.52 | 972.19 | 7.72% |

External append time includes input buffering and the automatic full-batch flush, excluding batch generation and commit. The explicit final close is effectively empty. These are sequential observations on one machine, with scheduler/cache variation visible in the raw data. The before control predates the added sort counters; those counters are disabled in both controls and do not alter sorting behavior.

## Instrumented sorting comparison

Fresh before and after profile runs also performed 50 iterations each. They use the same counters and benchmark source; `data_table.cpp` is the only fingerprinted source difference between those two profile runs.

| Metric per flush | Before | After |
| --- | ---: | ---: |
| Actual segment sorts | 19,536 | 0 |
| Segment sorted fast-path hits | 0 | 19,536 |
| Actual group sorts | 0 | 1,221 |
| Total actual sorts | 19,536 | 1,221 |
| Mean group sorting time | 0 ms | 21.12 ms |
| Mean segment sorting/check time | 110.90 ms | 3.97 ms |
| Mean combined sorting/check time | 110.90 ms | 25.09 ms |
| Median combined sorting/check time | 98.37 ms | 23.82 ms |
| Median entire internal flush | 697.54 ms | 598.61 ms |
| Group count | 1,221 | 1,221 |
| Requested selection slots | 2,500,608 | 2,500,608 |

This removes 15 of every 16 actual sorts (93.75% fewer) for this eight-payload-column workload. The downstream fast-path checks still run. Combined sorting statistics add the two non-overlapping sorting scopes per iteration before summarizing; they do not omit the new group-sort cost. Group timing and ART timing still vary between runs, so whole-flush changes cannot all be assigned to sorting alone.

The internal flush timer excludes input buffering, diagnostic emission, and explicit commit. Instrumentation and wall-time variability affect the profiles. Profiled and unprofiled runs are separate observations, not a precise overhead measurement.

## Validation

- All four full-size runs completed all 50 iterations and verified all **22,500,000 final cells**.
- Every before profile recorded 19,536 actual segment sorts and zero sorted fast-path hits; every after profile recorded 1,221 group sorts, zero segment sorts, and 19,536 segment fast-path hits.
- All profiles retained 1,221 groups and the smaller grouping allocation capacity. Exclusive timings reconciled to the total flush within rounding.
- The focused Catch test passed **36 assertions** across shuffled inputs and already-sorted buckets presented in reverse bucket order, including full/partial groups, null and string payloads, mixed inserts, rollback, and duplicate rejection.
- An additional profiled test run confirmed both group-sort branches and retained duplicate-rejection failures. The small three-iteration profiling smoke test passed.
- The regression test was compiled standalone against the rebuilt Release library; it remains registered in the repository’s appender test target. `git diff --check` passed.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-sorting-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-sorting-profile-repeat
```

Profile JSON now includes `group_sorts`, `group_sort_fast_paths`, `segment_sorts`, and `segment_sort_fast_paths`. `sort_group_selection` times the new group-level sort/check; `update_segment_sort_ids` times the retained downstream checks/sorts.

- [Sorting implementation patch](uuid-sorting-improvement-50.sorting.diff)
- [Comparison data](uuid-sorting-improvement-50.comparison.json)
- [Before control measurements](uuid-sorting-before-control-50.csv)
- [Before control metadata](uuid-sorting-before-control-50.metadata.json)
- [After control measurements](uuid-sorting-after-control-50.csv)
- [After control metadata](uuid-sorting-after-control-50.metadata.json)
- [Before profile summary](uuid-sorting-before-profile-50.phases.summary.json)
- [Before raw profiles](uuid-sorting-before-profile-50.jsonl)
- [After profile summary](uuid-sorting-after-profile-50.phases.summary.json)
- [After raw profiles](uuid-sorting-after-profile-50.jsonl)
- [After profile metadata](uuid-sorting-after-profile-50.metadata.json)
- [Regression output](uuid-sorting-improvement-50.regression.log)
- [Regression profiles](uuid-sorting-improvement-50.regression.profiles.log)
- [Previous grouping optimization](uuid-grouping-improvement-50.md)
