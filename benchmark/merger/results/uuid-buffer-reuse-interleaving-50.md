# Merger buffer reuse and interleaving: staged 50-iteration comparisons

The retained implementation reduces median append-and-merge time from **488.15 ms to 346.59 ms** (**29.00% lower**, excluding commit). An independent repeat of the final default measured **351.54 ms** (**27.98% lower**). The combined ART lookup/conflict region averages **246.26 ms → 96.96 ms** (**60.63% lower**) in separate profiles.

The work was measured sequentially: buffer-access simulation first, buffer reuse next, then interleaving on top of reuse. The rolled-back consolidated-dispatch change remains rolled back. Original scalar `Lookup` and `PrefixMatches` bodies are byte-for-byte unchanged; interleaving uses a separate batch traversal with the existing generic child dispatch.

## 1. Buffer-access counts and cache-size simulation

`DUCKDB_ART_BUFFER_PROFILE=1` enables per-allocator access counts, distinct buffer IDs, dirty-access counts, and direct-mapped cache simulations with 1/4/8/16/64/128/256 slots. Each simulation starts empty at every eligible verification. It measures `FixedSizeAllocator::Get` calls for the current ART's allocators; `GetHandle`, unrelated allocators, and deletion indexes are not included. Collection is scoped to the custom large-batch verification path. Disabled collection skips clocks, allocations, and output; a cached enable check remains in `Get`.

The final reproducibility probe uses the final library with buffer reuse disabled and one scalar lane, three iterations at full size, and seed 20261021. It verifies all 22,500,000 final cells. Diagnostic timings are excluded from performance comparisons.

| Allocator | Mean accesses / verification | Max distinct buffers / verification | Simulated 8-slot hits | 64-slot hits | 256-slot hits |
| --- | ---: | ---: | ---: | ---: | ---: |
| prefix | 625291 | 231 | 3.48% | 27.79% | 99.96% |
| node4 | 86871 | 26 | 30.81% | 99.97% | 99.97% |
| node16 | 29 | 4 | 86.05% | 86.05% | 86.05% |
| node48 | 614996 | 162 | 4.98% | 39.90% | 99.97% |
| node256 | 1259984 | 8 | 100.00% | 100.00% | 100.00% |

Weighted simulated hit rates are **51.76%** at eight slots, **68.26%** at 64, and **99.983%** at 256. These are simulated rates, not a hardware-cache measurement or a production hit-rate guarantee. The 256-slot bound was selected from this evidence.

## 2. Scoped buffer reuse

Each eligible verification creates a bounded cache per allocator under the owning ART's existing lock. Each cache uses a power-of-two slot count based on its buffer count, capped at 256. Empty allocators allocate no entries. At most 2,304 entries exist across nine allocators; buffer IDs are local to each allocator, preventing cross-type/index collisions.

On a miss, the cache finds the `FixedSizeBuffer`, performs the existing cold-load and dirty-mark behavior under its mutex, and obtains an independent `BufferHandle` pin of its current resident block. It stores the base address and computes segment addresses with the original offset formula. A hit reuses that address without another map search or buffer mutex. A read-to-dirty transition still marks the buffer under its mutex and refreshes the pin.

The implementation uses real buffer-manager pins, not assumptions about the unfinished `SegmentHandle` loaded/unpin logic. Pins reference existing resident bytes rather than making a cache copy. The existing disk-to-resident load behavior is retained. Pins and allocator bindings are released on normal return and exception unwind before the ART lock is released. This scope performs no allocator mutation. Cache binding is restricted to owned ARTs opting into large nonstandard-vector verification; ordinary paths retain the uncached implementation.

Buffer reuse alone measured **488.15 ms → 467.89 ms** median append time (**4.15% lower**), and **246.26 ms → 221.98 ms** mean ART-region time (**9.86% lower**).

## 3. Interleaving independent traversals

The batch traversal advances up to eight keys one node/prefix hop per lane per round. It uses fixed-size stack state, the existing prefix comparator, and the original child-dispatch routines. It creates no worker threads, sorts no keys, and uses no explicit prefetch instructions. Input payloads remain one exact-sized batch and one `AppendDataChunk` call; grouping, update ordering, and commit boundaries are unchanged.

Completed leaf results are consumed in original input order. NULL keys are handled in that same order. C++ lookup exceptions are captured per lane and rethrown when their input row is reached, so a speculative later failure does not preempt an earlier row's constraint error. Leaf verification, deletion-index handling, conflict recording, and `FinishLookup` retain their original order. Read-ahead may resolve buffers for later rows before an earlier error is reported.

The following tuning controls use the same library/source hashes, with reuse enabled and only `DUCKDB_ART_LOOKUP_LANES` changing:

| Lanes | Median append (ms) | Mean append (ms) | p99 append (ms) |
| --- | ---: | ---: | ---: |
| 1 | 483.52 | 492.05 | 569.07 |
| 4 | 371.44 | 389.11 | 540.60 |
| 8 | 341.11 | 345.06 | 419.19 |

Eight lanes were selected as the default for eligible large verification batches. Smaller/ordinary batches retain scalar traversal. Hardware stall counters were not collected, so the results do not isolate how much improvement comes from latency overlap, locality, or amortized call/branch overhead.

## Final controls: commit excluded

All retained comparisons use fresh runs of 50 iterations: 2,500,000 initial rows in the nine-column UUID schema, newly sampled unique existing keys (25%, 625,000 rows) each iteration, eight randomized payload columns, seed 20261021, one worker, disk storage, and checkpoint threshold 1 TB. No warmups or individual outliers are excluded. External append includes buffering and automatic merge, but excludes generation and commit.

| Configuration | Median (ms) | Mean (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Starting control | 488.15 | 497.88 | 553.21 | 575.14 |
| Buffer reuse only | 467.89 | 473.17 | 503.02 | 524.76 |
| Final default: reuse + eight lanes | 346.59 | 366.25 | 499.22 | 602.43 |
| Final default: repeat control | 351.54 | 357.71 | 389.23 | 423.26 |

The two final-default medians show approximately **28–29%** lower append time than the starting control. Tail measurements vary: the first final p99 is **602.43 ms**, above the starting **575.14 ms**; the repeat p99 is **423.26 ms**. The first final control had large latency excursions, so a complete repeat was collected. Both runs are retained; no uniform tail-latency improvement or statistical confidence interval is claimed.

One earlier scalar tuning control overlapped the unittest rebuild. It was excluded in full and rerun without build/test work. Its original data is archived as `uuid-interleave-1-excluded-build-overlap-50.*`. All ten retained 50-iteration runs were free of our concurrent build/test work. Sequential runs on the user's machine still have runtime variation.

## Separate instrumented profiles

Internal flush excludes input buffering, profile emission, and explicit commit. The ART region includes traversal, leaf verification, and conflict recording; it is not an isolated cache or prefix timer.

| Configuration | Mean ART region (ms) | Median ART region (ms) | Mean internal flush (ms) | ART exclusive share of flush |
| --- | ---: | ---: | ---: | ---: |
| Starting profile | 246.26 | 241.98 | 496.71 | 49.58% |
| Buffer reuse only | 221.98 | 219.56 | 472.07 | 47.02% |
| Final default | 96.96 | 94.74 | 362.15 | 26.77% |

## Scope and validation

- Every retained 50-iteration run verified all **22,500,000 final cells**. The diagnostic and intermediate smoke probes also verified all cells for their three iterations.
- All profiles reconcile exclusive times with the whole flush within rounding, retaining 1,221 groups, 2,500,608 grouping selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment-sort fast paths.
- Rebuilt final-default runner passed **13,924 assertions in 14 Merger cases**, plus **651 assertions in 19 selected SQL cases**: **14,575 assertions in 33 cases**. This is targeted validation, not the full suite.
- Each override configuration—scalar with reuse, four lanes with reuse, scalar without reuse—also passed **5,284 assertions in four focused cases**.
- New regressions cover 300 buffers exceeding the cache bound, multiple segments and offsets, cache collisions/replacement, read-to-dirty access, cleanup during exception unwind, allocator free/reset after scope exit, cold serialized indexes, transaction rollback, checkpoint/reopen persistence, deferred lookup exceptions, NULL/partial lanes, all four internal node types, and first input error reporting in a large multi-constraint batch.
- Existing cases cover duplicate targets, payload correctness, defaults, row groups, strings/embedded NULs, prefix boundaries, UUID/VARCHAR and compound indexes, storage/restart, legacy transformation, leaf variants, foreign keys, and rollback.
- Current source and library hashes match the final control, repeat, profile, and diagnostic image. Initial control/profile, reuse control/profile, and the lane-tuning group each share their corresponding library hashes. Measurement-source fingerprint coverage was extended for the new allocator/buffer files, and algorithm environment overrides are recorded.
- Functional implementation/test changes are enclosed in the requested `// start Anybase changes` / `// end Anybase changes` blocks. Buffer-access measurement code is separate. Earlier grouping, sorting, duplicate-target, and callback optimizations remain unchanged.
- `git diff --check` passed.

## Artifacts

- [All comparisons, access summaries, and exclusion reason](uuid-buffer-reuse-interleaving-50.comparison.json)
- [Production round patch](uuid-buffer-reuse-interleaving-50.engine.diff), [test additions](uuid-buffer-reuse-interleaving-50.tests.diff)
- [Buffer-access counts](uuid-buffer-access-3.jsonl), [simulation summary](uuid-buffer-access-3.summary.json), [diagnostic metadata](uuid-buffer-access-3.metadata.json)
- [Starting control metadata](uuid-buffer-before-control-50.metadata.json), [reuse-only control metadata](uuid-buffer-after-control-50.metadata.json)
- [Final control metadata](uuid-buffer-interleave-final-control-50.metadata.json), [repeat metadata](uuid-buffer-interleave-final-repeat-control-50.metadata.json)
- [Starting phase summary](uuid-buffer-before-profile-50.phases.summary.json), [reuse phase summary](uuid-buffer-after-profile-50.phases.summary.json), [final phase summary](uuid-buffer-interleave-final-profile-50.phases.summary.json)
- [Final Merger tests](uuid-buffer-reuse-interleaving-50.merger-tests.log), [selected SQL tests](uuid-buffer-reuse-interleaving-50.sql-tests.log), [scalar](uuid-buffer-reuse-interleaving-50.scalar-tests.log), [four-lane](uuid-buffer-reuse-interleaving-50.four-tests.log), [uncached](uuid-buffer-reuse-interleaving-50.no-cache-tests.log) overrides

## Reproduce

Use a new output directory for each run. Internal override knobs permit isolated comparisons; normal runs need no environment overrides.

```sh
# Final default: scoped reuse plus eight-lane traversal.
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-buffer-interleave-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-buffer-interleave-profile-repeat
# Reuse with original scalar traversal.
DUCKDB_ART_LOOKUP_LANES=1 python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-reuse-scalar-repeat
# Diagnostic counts only; do not use these timings as controls.
DUCKDB_ART_BUFFER_CACHE=0 DUCKDB_ART_LOOKUP_LANES=1 python3 benchmark/merger/run_uuid.py --iterations 3 --buffer-profile --output build/merger-buffer-access-repeat
build/release/test/unittest '[merger]'
```
