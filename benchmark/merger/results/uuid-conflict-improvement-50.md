# Conflict-recording optimization: 50-iteration comparison

Reusing the existing primary conflict flags reduced median append-and-merge time from **641.25 ms to 581.31 ms**, an observed **9.35% reduction**, excluding commit. The profiled ART lookup-and-recording region averaged **314.17 ms → 277.22 ms** (**11.76% lower**).

## What changed

`ConflictManager` maintained an unordered set of conflicting input positions, alongside an already allocated validity array marking those same positions. Recording every conflicting row performed a hash-set lookup and insertion; subsequent checks used the set again.

The change removes that redundant set, uses the existing primary conflict flags to deduplicate hits and decide whether THROW mode should report a new conflict, and retains the original first-row-ID behavior across matching indexes. No additional flag array is allocated. For the benchmark, this eliminates 625,000 set entries per flush. This is an allocation-count observation, not an RSS measurement.

The predicate guards `HasConflicts()` before reading the validity array: an uninitialized array means all-valid, which must not be interpreted as already-recorded conflicts. SCAN/THROW modes, single-target finish handling, null policy, secondary row-ID visibility finalization, ART traversal, grouping, sorting, duplicate-target rejection, and commit behavior are otherwise unchanged.

## Profiling-disabled benchmark

Fresh before/after runs each performed 50 iterations: 2,500,000 initial rows in the nine-column UUID schema, one 625,000-row batch per iteration, fresh 25% sampling without replacement, seed 20261021, one worker, an on-disk database, and checkpoint threshold 1 TB. No warmups or outliers were excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 641.25 | 581.31 | +9.35% |
| Mean | 674.89 | 627.92 | +6.96% |
| p95 | 890.61 | 930.33 | -4.46% |
| p99 | 1067.63 | 994.27 | +6.87% |

Median and mean improved; p95 increased in this sequential sample. The result does not establish a tail-latency improvement. External append includes buffering and the automatic complete-batch merge, but excludes generation and commit. Scheduler/cache variability remains in the measurements.

## Profiled conflict region

A fresh before profile and after profile each completed another 50 iterations. The only fingerprinted engine source changes between these profile runs are `conflict_manager.cpp` and `conflict_manager.hpp`. The runner now fingerprints both files; a supplementary manifest preserves their original content hashes for the earlier control.

| Profile metric | Before | After |
| --- | ---: | ---: |
| Mean ART lookup + recording | 314.17 ms | 277.22 ms |
| Median ART lookup + recording | 297.97 ms | 265.18 ms |
| Mean global-conflict exclusive overhead | 8.62 ms | 0.32 ms |
| Median entire internal flush | 626.93 ms | 580.46 ms |

The global-conflict exclusive scope includes conflict-manager destruction, where the old set freed its nodes. That scope also includes other bookkeeping, so its change is not a pure deallocation microbenchmark. ART lookup/recording still combines traversal, leaf checking, hit callbacks, and recording; it does not time those components separately. Other phase timings varied too, so not all whole-flush improvement can be assigned to this one region.

All profiles retained 1,221 groups, 2,500,608 requested selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment sorted-fast-path hits. This retains both preceding optimizations. Inclusive profile scopes overlap; commit is outside the internal flush timer.

## Validation

- All four full-size runs completed 50 iterations and verified all **22,500,000 final cells**.
- All per-flush profiles reconcile exclusive times with the total flush, within output rounding. The two candidate runs share the same library/source hashes.
- New standalone conflict tests passed 92 assertions before and after the optimization. They cover sparse/full-range input-position membership, repeated matches across indexes, empty/finished managers, secondary unique constraints, NULL handling across separate statements, foreign-key insertion/deletion checks, and visibility after delete/reinsert with an older reader.
- The standalone grouping/sorting regression still passed 36 assertions. The small three-iteration profiled smoke check passed.
- Rebuilt the repository unittest runner (the old executable initially failed to load a stale ADBC symbol). The rebuilt runner passed **139 assertions in 6 merger test cases** and **146 assertions in 7 existing SQL test cases**.
- The selected SQL cases cover conflict targets, multiple constraints, duplicate inputs, transaction upserts, multi-constraint unique checks, and foreign-key transactions/rollback. This is targeted validation, not the entire test suite.
- `git diff --check` passed.

## Existing NULL edge case discovered during validation

The first test attempt on the unmodified baseline found that two rows with NULL in a UNIQUE column, inserted together using `ON CONFLICT DO NOTHING`, retained only one row. The same behavior reproduces after this change. It is not introduced or fixed by this optimization. The passing NULL regression uses separate statements and does not claim to validate that multi-row case.

```sql
CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE);
INSERT INTO t VALUES (1, 10);
INSERT INTO t VALUES (2, NULL), (3, NULL) ON CONFLICT DO NOTHING;
SELECT count(*) FROM t WHERE u IS NULL; -- observed: 1
```

The archived baseline failure is from the broader SQL regression sequence; the minimal reproduction was run on the candidate.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-conflict-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-conflict-profile-repeat
build/release/test/unittest "[merger]"
```

- [Conflict-only source patch](uuid-conflict-improvement-50.conflict.diff)
- [Comparison data](uuid-conflict-improvement-50.comparison.json)
- [Before-control raw measurements](uuid-conflict-before-control-50.csv)
- [Before-control metadata](uuid-conflict-before-control-50.metadata.json)
- [Supplemental original conflict-source fingerprints](uuid-conflict-before-control-50.additional-sources.json)
- [After-control raw measurements](uuid-conflict-after-control-50.csv)
- [After-control metadata](uuid-conflict-after-control-50.metadata.json)
- [Before profile phases](uuid-conflict-before-profile-50.phases.summary.json)
- [Before raw profiles](uuid-conflict-before-profile-50.jsonl)
- [After profile phases](uuid-conflict-after-profile-50.phases.summary.json)
- [After raw profiles](uuid-conflict-after-profile-50.jsonl)
- [After-profile metadata](uuid-conflict-after-profile-50.metadata.json)
- [Merger test output](uuid-conflict-improvement-50.merger-tests.log)
- [Existing SQL test output](uuid-conflict-improvement-50.sql-tests.log)
- [Known NULL-case baseline failure](uuid-conflict-improvement-50.known-null-baseline.log)
- [Known NULL-case minimal probe](uuid-conflict-improvement-50.known-null-repro.cpp)
- [Known NULL-case candidate output](uuid-conflict-improvement-50.known-null-after.log)
