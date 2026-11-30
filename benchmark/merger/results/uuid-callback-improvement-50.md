# ART hit callback optimization: 50-iteration comparison

Replacing the per-hit `std::function<void()>` wrapper with a private templated helper reduced median append-and-merge time from **536.19 ms to 491.34 ms**, an observed **8.37% reduction**, excluding commit. In separate instrumented runs, the ART lookup/conflict region averaged **266.15 ms → 246.81 ms** (**7.27% lower**).

## Evidence and implementation

The original Release ARM64 assembly calls `operator new(32)` in the row-ID `ConflictManager::AddHit` overload before checking the scan/throw/finished state. Its lambda captures the manager and references to both arguments; this build places the type-erased callback on the heap. The compiler inlines the primary recording work but retains allocation and virtual destruction/deallocation. Thus this is a concrete allocation finding for this compiler/library build, not a general claim about all `std::function` implementations.

A separate ten-second macOS `sample` capture at a requested 1 ms interval recorded 2,999 stacks in `VerifyAppend`: roughly two-thirds in the lookup branch and 855 (28.5%) in the `AddHit` allocation/free call-site branches. Sampling includes allocator effects and is not a precise time decomposition or a prediction of the eventual saving. Sampled runs are excluded from timing comparisons.

- A private `AddHitInternal<CALLBACK>` keeps the callable type concrete. Its definition remains in the implementation file, alongside its only two callers.
- Both `AddHit` and `AddSecondHit` use the same helper and retain the existing state-machine order, return values, conflict deduplication, and secondary row-ID behavior.
- New implementation and test changes are enclosed in the exact `// start Anybase changes` and `// end Anybase changes` comment blocks.
- Release assembly after the change has direct recording, with no per-hit wrapper allocation or virtual cleanup in either overload; their type-erased callback functor symbols disappear. Initial conflict-buffer allocations still exist and are required.
- ART traversal, leaf handling, deletion/visibility handling, `Finalize` callbacks, benchmark generation, instrumentation, grouping, sorting, and commit code are unchanged in this round. The two conflict-manager files are the only changed fingerprinted engine sources; a round-only patch is linked below.

## Profiling-disabled controls

Each fresh before/after control performed 50 iterations with 2,500,000 initial rows, one exact-sized 625,000-row batch per update, a fresh 25% sample without replacement, seed 20261021, one worker, disk storage, and checkpoint threshold 1 TB. All eight non-key columns are randomized. No warmups or outliers are excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 536.19 | 491.34 | 8.37% |
| Mean | 582.09 | 495.93 | 14.80% |
| p95 | 738.47 | 533.08 | 27.81% |
| p99 | 1048.15 | 577.91 | 44.86% |

External append includes buffering and the automatic merge, and excludes generation and commit. These sequential runs on one machine show scheduling/cache variation: the before control has substantially higher mean/tails than its separate profiled run. The 8.37% median difference is an observation, not a guaranteed production speedup; the profile gives a smaller measured phase saving.

## Instrumented flush comparison

Separate before/after profiles each performed the same 50 iterations. Internal flush excludes buffering, profile report emission, and explicit commit.

| Metric | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Mean ART lookup and conflict recording | 266.15 | 246.81 | 7.27% |
| Median ART lookup and conflict recording | 256.72 | 244.76 | 4.66% |
| Mean entire internal flush | 524.96 | 500.01 | 4.75% |
| Median entire internal flush | 511.20 | 495.07 | 3.16% |

The ART region still combines traversal, leaf verification, and recording. It accounts for **49.36%** of the candidate's mean internal flush. Its mean saving is **19.34 ms**; the whole-flush mean saving is **24.96 ms**. Other phase timings also vary, so the external control difference should not be entirely attributed to this callback.

## Remaining traversal work

The original sample already points to `ARTOperator::Lookup` and child-node access as the dominant remaining path. The separate after sample places 2,416 of 2,897 sampled `VerifyAppend` stacks (83.4%) in the main lookup branch. Per-hit allocator/free stacks under `AddHit` disappear. Both sampled benchmark runs completed 30 iterations and verified all 22,500,000 final cells; their timings are excluded from the 50-iteration comparisons. The callback allocation is removed by code/assembly evidence; no memory-stall counters have been collected, so cache-miss or memory-latency explanations remain hypotheses.

The next controlled experiment should evaluate a small fixed-size group of independent traversals, retaining original input positions and processing completed results in input order. Keep the ART lock and existing leaf verification/deletion/visibility logic, and preserve NULL handling, first-error reporting, and SCAN/THROW behavior. Measure the cost of interleaving itself before adding prefetching. This is a recommendation for a separate change; traversal is unchanged here.

## Validation

- All four full-size timing runs completed 50 iterations and verified all **22,500,000 final cells** per run.
- Every profile reconciles exclusive times with entire flush time within rounding, retaining 1,221 groups, 2,500,608 selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment-sort fast-path hits.
- Before control/profile share a library hash; after control/profile share a library hash. Changed fingerprinted engine files are exactly `conflict_manager.cpp` and `conflict_manager.hpp`.
- Baseline Merger tests passed 236 assertions in 8 cases. Rebuilt candidate runner passed **257 assertions in 9 Merger cases**, including new secondary-hit THROW/finished-scan and foreign-key NULL coverage, plus **146 assertions in 7 existing SQL cases**. Existing cases also cover multiple constraints, duplicate inputs, transaction upserts, foreign keys/rollback, and snapshot visibility after deletion/reinsertion. This is targeted validation, not the full suite.
- `git diff --check` passed.

## Artifacts and reproduction

- [Round-only callback patch](uuid-callback-improvement-50.callback.diff)
- [Comparison data](uuid-callback-improvement-50.comparison.json)
- [Before assembly](uuid-callback-before.assembly.txt), [allocation symbol mapping](uuid-callback-before.symbols.txt), [after assembly](uuid-callback-after.assembly.txt)
- [Before CPU sample](uuid-callback-before.sample.txt), [after CPU sample](uuid-callback-after.sample.txt)
- [Before control metadata](uuid-callback-before-control-50.metadata.json), [after control metadata](uuid-callback-after-control-50.metadata.json)
- [Before profile phases](uuid-callback-before-profile-50.phases.summary.json), [after profile phases](uuid-callback-after-profile-50.phases.summary.json)
- [Merger tests](uuid-callback-improvement-50.merger-tests.log), [SQL tests](uuid-callback-improvement-50.sql-tests.log)

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-callback-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-callback-profile-repeat
build/release/test/unittest '[merger]'
```
