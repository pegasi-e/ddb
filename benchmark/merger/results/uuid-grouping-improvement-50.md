# Grouping optimization: 50-iteration comparison

The profiling-disabled benchmark's median append-and-merge time fell from **707.50 ms to 672.13 ms**, an observed **5.00% reduction**, excluding commit. The grouping phase averaged **48.74 ms**, versus **71.30 ms** in the earlier profile (**31.65% lower**).

## Implementation

- Replace repeated `find`/`operator[]` accesses with one `lower_bound` lookup and hinted insertion for a missing bucket.
- Update the bucket by reference, removing move-out/move-back operations for every row.
- Allocate at most `STANDARD_VECTOR_SIZE` selection slots per bucket (or the input row count for smaller inputs), instead of allocating an entire row group per bucket. Duplicate targets are rejected before grouping, so each vector bucket contains at most that many distinct rows.
- Remove the unused per-bucket row-ID vector.
- Preserve ordered map traversal, input order within each bucket, row-group lookup, duplicate rejection, downstream sorting, and transaction handling.

## Profiling-disabled benchmark comparison

A fresh before run and an after run each performed 50 iterations on the existing 2,500,000-row, nine-column UUID workload. Each iteration submitted one 625,000-row batch, with the same seed (20261021), fresh 25% sampling, one worker, storage settings, and benchmark source. Only `data_table.cpp` changed among the fingerprinted sources. No warmups were excluded.

| Append + merge, excluding commit | Before (ms) | After (ms) | Reduction |
| --- | ---: | ---: | ---: |
| Median | 707.50 | 672.13 | 5.00% |
| Mean | 732.08 | 688.72 | 5.92% |
| p95 | 888.74 | 781.57 | 12.06% |
| p99 | 919.83 | 814.26 | 11.48% |

`append_ms` includes buffering plus the automatic full-batch merge flush. It excludes batch preparation and commit. The explicit final close/flush is effectively empty with this application-sized input. These are sequential measurements on one machine, not a guaranteed speedup; scheduler/cache variation and slower iterations remain included.

## Instrumented grouping comparison

The after profile is a separate 50-iteration run on the same candidate library as the after control. Its before comparison is the previously recorded 50-iteration detailed profile.

| Metric | Before | After |
| --- | ---: | ---: |
| Mean grouping time | 71.30 ms | 48.74 ms |
| Median grouping time | 70.25 ms | 48.20 ms |
| Group count per flush | 1,221 | 1,221 |
| Requested selection slots | 148,346,400 | 2,500,608 |
| Requested selection capacity | 565.90 MiB | 9.54 MiB |
| SortSelectionVector calls per flush | 19,536 | 19,536 |
| Mean full internal flush | 710.38 ms | 694.23 ms |

Requested selection capacity is **98.31% lower**. This is allocation capacity, not measured RSS or live-memory reduction. ART lookup and sorting remain the larger costs. The internal flush comparison and the fresh external control comparison use separate runs, so their changes need not match. No sorting optimization or commit-path change is included.

## Validation

- Before control, after control, and after profile each completed all 50 iterations and verified all **22,500,000 final cells**.
- Every after profile retained 1,221 groups and 19,536 sort calls, reported the reduced capacity, and reconciled exclusive timings with the complete flush.
- The focused Catch regression test passed **18 assertions**: a full batch covering full vector buckets and a partial final row group, nullable numeric/string payloads, three mixed inserts, rollback after updates, and duplicate rejection before a bucket could overflow.
- The test is registered in `test/appender/CMakeLists.txt`. It was compiled as a standalone Catch executable against the rebuilt Release library and run with `[merger][grouping]`.
- The small 1,000-row / three-iteration profiling smoke check passed. `git diff --check` passed.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-grouping-control-repeat
python3 benchmark/merger/run_uuid.py --iterations 50 --profile --output build/merger-grouping-profile-repeat
```

- [Grouping-only source patch](uuid-grouping-improvement-50.grouping.diff)
- [Comparison data](uuid-grouping-improvement-50.comparison.json)
- [Fresh before-control measurements](uuid-grouping-before-control-50.csv)
- [Fresh before-control metadata](uuid-grouping-before-control-50.metadata.json)
- [After-control measurements](uuid-grouping-after-control-50.csv)
- [After-control metadata](uuid-grouping-after-control-50.metadata.json)
- [After-profile phases](uuid-grouping-after-profile-50.phases.summary.json)
- [After-profile raw JSON](uuid-grouping-after-profile-50.jsonl)
- [After-profile metadata](uuid-grouping-after-profile-50.metadata.json)
- [After-control verification log](uuid-grouping-after-control-50.log)
- [After-profile verification log](uuid-grouping-after-profile-50.log)
- [Earlier detailed profile](uuid-flush-profile-50.md)
