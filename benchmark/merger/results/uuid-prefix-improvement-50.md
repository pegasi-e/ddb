# ART prefix comparison optimization: 50-iteration comparison

Optimizing only prefix comparison in `ARTOperator::Lookup` reduced median append-and-merge time from **501.43 ms to 485.99 ms**, an observed **3.08% reduction**, excluding commit. Separate profiles show the combined ART lookup/conflict region averaging **252.77 ms → 237.06 ms** (**6.22% lower**).

## Implementation and scope

- Prefixes of 1–16 bytes use bounded 64-, 32-, 16-, or 8-bit equality comparisons. First/last words may overlap, but every loaded byte stays inside the prefix and remaining key range.
- DuckDB's `Load<T>` uses `memcpy`, so the loads support unaligned addresses without aliasing violations. The original key bytes need no byte-order conversion for equality.
- Longer prefixes use `memcmp`. Empty prefixes retain the existing behavior. Remaining key length is checked before bulk comparison, and `depth` advances once after a complete match.
- `PrefixMatches` is a private helper and inlines in the inspected Release ARM64 assembly. Word-sized loads replace the short-prefix byte loop, and the long-prefix branch calls `memcmp`.
- New engine/test changes are enclosed in `// start Anybase changes` / `// end Anybase changes`. The isolated measurement source is also enclosed; Python measurement changes use equivalent `#` comment markers.
- Child dispatch, allocator access, ART locking, leaf/gate handling, callback dispatch, conflict recording, grouping, sorting, and commit paths are unchanged. The only changed fingerprinted engine source is `art_operator.hpp`.

The benchmark source-fingerprint list now includes `art_operator.hpp`. Both primary before/after runs use that same updated measurement script. An initial complete 50-iteration control collected before this fingerprint fix is archived as `uuid-prefix-preflight-control-50.*`; its median was 507.02 ms. It is not the primary paired baseline. A fresh baseline was collected after the measurement fix; neither run excludes iterations.

## Candidate selection and bounds checks

The isolated comparison experiment evaluates the byte loop, `memcmp`, sequential bounded word loads, and bounded first/last word loads. It tests equal buffers and first/middle/last mismatches, short lengths through 16, and longer lengths through 239. Timed method order rotates. The results favor first/last word comparisons for the targeted short matching prefixes and libc for longer matching prefixes. These sequential-buffer measurements exclude ART pointer chasing, buffer locking, and allocation; they are candidate-selection evidence, not a production speedup estimate. Early mismatches and very short prefixes can favor the original byte loop.

The exact-buffer validation prelude checks every mismatch position and equality for lengths 0–239 at eight alignments. It passed ASan/UBSan. This sanitizer run checks the standalone comparison prototype, not the entire DuckDB engine. Integrated engine behavior is covered by the regressions below.

The generic bounded helper grows the inspected `Lookup` machine code from 288 to 544 bytes in this ARM64 build. That instruction-footprint tradeoff is included in the end-to-end measurements; no independent benefit is claimed for other architectures or workloads.

## Profiling-disabled controls

Each primary run performs 50 iterations with 2,500,000 initial rows, one exact-sized 625,000-row update batch per iteration, freshly sampled unique existing UUID keys (25%), all eight payload columns randomized, seed 20261021, one worker, disk storage, and checkpoint threshold 1 TB. No warmups or outliers are excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 501.43 | 485.99 | 3.08% |
| Mean | 505.64 | 490.03 | 3.09% |
| p95 | 541.70 | 507.49 | 6.32% |
| p99 | 571.83 | 571.59 | 0.04% |

External append time includes buffering and automatic merge; it excludes generation and commit. These are sequential observations on one machine, not a statistical confidence interval. Median and mean improve about 3.1%; p99 is effectively unchanged. This measures the supplied all-hit UUID workload, rather than a mixed hit/miss production workload.

## Instrumented flush comparison

Separate before/after runs each perform 50 iterations. Internal flush excludes input buffering, profile emission, and explicit commit.

| Metric | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Mean ART lookup and conflict recording | 252.77 | 237.06 | 6.22% |
| Median ART lookup and conflict recording | 249.30 | 232.84 | 6.60% |
| Mean internal flush | 506.04 | 489.67 | 3.23% |
| Median internal flush | 502.28 | 484.14 | 3.61% |

The combined ART region saves **15.71 ms on average**, consistent with the control's **15.61 ms** mean append saving. It still includes traversal, leaf verification, and conflict recording; 6.22% is not an isolated prefix-comparison speedup. The ART region remains **48.41%** of mean internal flush.

## Validation

- All four primary full-size runs completed 50 iterations and verified **22,500,000 final cells** per run. The initial preflight control also completed and verified all cells.
- The new string-prefix regression passed **8,383 assertions** on both original and optimized engines. It covers lengths 0–33 and boundaries through 511, exact hits, shorter/longer keys, early/late/interior mismatches, word and chained-prefix boundaries, embedded NUL bytes, duplicate rejection, existing-key upserts, missing-key inserts, row counts, and payload values. Longer keys are inserted before their shorter prefixes.
- Rebuilt candidate runner passed **8,640 assertions in 10 Merger cases**, plus **651 assertions in 19 existing SQL cases**: **9,291 assertions in 29 cases** total. Selected SQL cases cover VARCHAR and UUID indexes, compound keys, prefix edge cases, mixed long prefixes, restart/storage, legacy prefix transformation, leaf variants, transaction-local deletion, multiple constraints, upsert duplicates, foreign keys, and rollback. This is targeted validation, not the full suite.
- Profiles reconcile exclusive times with the full flush within rounding. Each retains 1,221 groups, 2,500,608 selection slots, 1,221 group sorts, zero actual segment sorts, and 19,536 segment-sort fast paths.
- Before control/profile library hashes match; after control/profile hashes match. The current tested library hash matches the measured candidate. Engine fingerprints differ only for `art_operator.hpp`.
- `git diff --check` passed.

## Artifacts and reproduction

- [Round-only engine patch](uuid-prefix-improvement-50.prefix.diff)
- [Comparison data](uuid-prefix-improvement-50.comparison.json)
- [Before control metadata](uuid-prefix-before-control-50.metadata.json), [after control metadata](uuid-prefix-after-control-50.metadata.json)
- [Before profile phases](uuid-prefix-before-profile-50.phases.summary.json), [after profile phases](uuid-prefix-after-profile-50.phases.summary.json)
- [Optimized assembly](uuid-prefix-after.assembly.txt), [libc symbol mapping](uuid-prefix-after.symbols.txt)
- [Isolated comparison data](uuid-prefix-comparison-micro.csv), [metadata](uuid-prefix-comparison-micro.metadata.json), [sanitizer validation](uuid-prefix-comparison-sanitizers.log)
- [Original-engine prefix test](uuid-prefix-improvement-50.before-tests.log), [candidate Merger tests](uuid-prefix-improvement-50.merger-tests.log), [selected SQL tests](uuid-prefix-improvement-50.sql-tests.log)

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-prefix-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-prefix-profile-repeat
build/release/test/unittest '[merger]'
c++ -std=c++11 -O3 -DNDEBUG benchmark/merger/prefix_compare_benchmark.cpp -o /private/tmp/merger-prefix-compare
/private/tmp/merger-prefix-compare
c++ -std=c++11 -O1 -g -fsanitize=address,undefined benchmark/merger/prefix_compare_benchmark.cpp -o /private/tmp/merger-prefix-compare-sanitized
/private/tmp/merger-prefix-compare-sanitized --validate-only
```
