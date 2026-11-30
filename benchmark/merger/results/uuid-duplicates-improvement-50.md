# CheckForDuplicateTargets optimization: 50-iteration comparison

Optimizing only the fork's duplicate-target function reduced median append-and-merge time from **563.95 ms to 514.95 ms**, an observed **8.69% reduction**, excluding commit. The profiled duplicate check averaged **60.98 ms → 1.07 ms** (**98.25% lower**).

## Scope and implementation

The only engine change is the body of `CheckForDuplicateTargets` and removal of its stale TODO comment. Its signature and callers are unchanged. ART traversal, callback dispatch, conflict recording, grouping, sorting, and commit code are unchanged from the previous round. All other fingerprinted engine and benchmark sources match between before and after runs.

- Scan for adjacent duplicates and determine whether row IDs are already ordered, while finding the observed minimum/maximum.
- Return immediately for ordered unique inputs, with no tracking allocation. Zero/single-row inputs remain trivially ordered.
- For unordered compact ranges, check a one-bit-per-row-ID bitset indexed relative to the observed minimum. Unsigned subtraction avoids signed subtraction overflow and handles transaction-local row-ID offsets without allocating according to their absolute magnitude.
- Allocate the bitset only when its word count is no greater than the input count: at most eight bytes of tracking storage per input row. Sparse ranges use a reserved unordered-set fallback.
- Preserve the original exception message, sorted-input result, independent global/local calls, and complete duplicate validation before storage updates. Input vectors are not modified.

For this 2.5-million-row workload the bitset needs at most **312,504 bytes (305.18 KiB)**, derived from the physical row-ID range. This is an algorithmic allocation bound, not measured RSS. The generic bitset bound at 625,000 input rows is 5,000,000 bytes; sparse ranges beyond that threshold take the fallback instead.

## Profiling-disabled controls

Fresh before/after runs each performed 50 iterations: 2,500,000 initial rows in the nine-column UUID schema, one exact-sized 625,000-row batch per iteration, fresh 25% sampling without replacement, seed 20261021, one worker, an on-disk database, and checkpoint threshold 1 TB. No warmups or outliers were excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 563.95 | 514.95 | 8.69% |
| Mean | 568.86 | 520.49 | 8.50% |
| p95 | 598.74 | 552.68 | 7.69% |
| p99 | 670.82 | 578.81 | 13.72% |

External append time includes buffering and the automatic complete-batch merge, but excludes generation and commit. These are sequential observations on one machine; scheduler/cache variation is present.

## Instrumented duplicate check

A separate before profile and after profile each completed another 50 iterations using the unchanged instrumentation.

| Metric | Before | After |
| --- | ---: | ---: |
| Mean duplicate-target check | 60.98 ms | 1.07 ms |
| Median duplicate-target check | 58.57 ms | 1.02 ms |
| p95 duplicate-target check | 83.98 ms | 1.11 ms |
| Median entire internal flush | 565.93 ms | 525.54 ms |

The internal flush excludes input buffering, report emission, and explicit commit. Other phase timings varied between runs, so the whole-operation difference need not equal the duplicate-check saving. ART timing/code was not optimized in this round.

Every profile retained 1,221 groups, 2,500,608 requested grouping selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment sorted-fast-path hits.

## Validation

- All four full-size runs completed 50 iterations and verified all **22,500,000 final cells**.
- The after control/profile share identical library/source hashes. Before/after source fingerprints differ only for `data_table.cpp`; an additional prefix/suffix comparison confirms its changes are confined to the targeted function and stale TODO.
- All profiles reconcile exclusive phase times with total flush time, within output rounding.
- The new duplicate-target regressions passed **97 assertions in 2 cases** on the original implementation, then passed on the candidate. They cover ordered/single inputs; compact unordered ranges crossing 63/64-bit boundaries; adjacent, nonadjacent, and sparse duplicates; sparse unique inputs; transaction-local ordered inputs and compact/sparse duplicates; update values; and rollback.
- The standalone grouping/duplicate test executable passed 133 assertions in 3 cases after the change. The three-iteration profiled smoke check passed.
- Rebuilt repository unittest runner: **236 assertions in 8 merger test cases**, plus **146 assertions in 7 existing SQL test cases**, all passed.
- Existing SQL cases cover conflict targets, multiple constraints, duplicate inputs, transaction upserts, multi-constraint unique checks, and foreign-key transactions/rollback. This is targeted validation, not the full suite.
- `git diff --check` passed.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-duplicates-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-duplicates-profile-repeat
build/release/test/unittest "[merger]"
```

- [Function-only source patch](uuid-duplicates-improvement-50.duplicates.diff)
- [Comparison data](uuid-duplicates-improvement-50.comparison.json)
- [Before-control measurements](uuid-duplicates-before-control-50.csv)
- [Before-control metadata](uuid-duplicates-before-control-50.metadata.json)
- [After-control measurements](uuid-duplicates-after-control-50.csv)
- [After-control metadata](uuid-duplicates-after-control-50.metadata.json)
- [Before profile phases](uuid-duplicates-before-profile-50.phases.summary.json)
- [Before raw profiles](uuid-duplicates-before-profile-50.jsonl)
- [After profile phases](uuid-duplicates-after-profile-50.phases.summary.json)
- [After raw profiles](uuid-duplicates-after-profile-50.jsonl)
- [After profile metadata](uuid-duplicates-after-profile-50.metadata.json)
- [Merger regression output](uuid-duplicates-improvement-50.merger-tests.log)
- [SQL regression output](uuid-duplicates-improvement-50.sql-tests.log)
- [Previous conflict-recording round](uuid-conflict-improvement-50.md)
