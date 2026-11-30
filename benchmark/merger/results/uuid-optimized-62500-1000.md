# UUID Merger: 62,500 updates per iteration, 1,000 iterations

All 1,000 iterations completed; the final check verified **22,500,000 cells**. The run performs **62.5 million row updates** in total.

The table retains 2,500,000 rows in the existing nine-column UUID-primary-key schema. Each iteration uniformly samples 62,500 distinct existing keys (2.5%) in random order, regenerates all eight payload columns, and submits one exact-sized native DataChunk in one AppendDataChunk call. Keys may recur across iterations.

The seed is 20261021. The run uses one worker, an on-disk database, one transaction/commit per iteration, an initial checkpoint, and a 1 TB automatic checkpoint threshold. Preparation, setup, and final verification are outside update timing. No warmups, iterations, or outliers are excluded. No profiling is present; ART buffer reuse and eight-lane traversal use their defaults.

Only the benchmark was changed to accept an independent `--updates` count. The engine library hash matches the prior profiling-removal correctness run; current source fingerprints and library hash match this run’s metadata.

## Results

| Measurement | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Append | 0.22 | 0.22 | 0.25 | 0.29 |
| Final flush / Close | 103.29 | 104.06 | 106.72 | 114.82 |
| Append + final flush, excluding commit | 103.51 | 104.29 | 106.93 | 115.03 |
| Commit | 62.19 | 61.76 | 67.28 | 72.21 |
| Begin through commit | 165.83 | 166.01 | 172.49 | 185.71 |
| Preparation, excluded | 9.23 | 9.15 | 9.54 | 9.96 |

**Timing boundary:** 62,500 rows is below the default 204,800-row automatic flush threshold. The merge therefore occurs during Close, whereas the earlier 625,000-row benchmark merged during append. The combined row is calculated per iteration and covers both operations. Comparing append alone would omit the merge.

| Iterations | Mean append + flush (ms) | Median (ms) |
| --- | ---: | ---: |
| 1–100 | 90.83 | 94.31 |
| 101–200 | 104.47 | 103.60 |
| 201–300 | 104.75 | 104.50 |
| 301–400 | 104.89 | 104.77 |
| 401–500 | 105.02 | 104.36 |
| 501–600 | 104.99 | 104.24 |
| 601–700 | 105.77 | 104.69 |
| 701–800 | 104.76 | 104.72 |
| 801–900 | 104.43 | 104.38 |
| 901–1000 | 105.24 | 104.53 |

The previous optimized 625,000-update run averaged **346.06 ms** for append plus final flush; this run averaged **103.51 ms**, an observed **70.09% lower per-iteration time** for one-tenth as many changed rows. This is a batch-size comparison, not an implementation speedup. The previous reference predates profiling-code removal and has a different library hash; run timing and database history also vary.

Random updates can still be spread across most storage vectors at this batch size. Therefore storage setup and accumulated-update work need not shrink in proportion to the number of changed rows. This is a code/workload explanation, not a new phase measurement. No internal profiling was added.

## Reproduce and artifacts

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --output build/merger-optimized-62500-control-1000-repeat
```

- [Raw measurements](uuid-optimized-62500-control-1000.csv), [runner summary](uuid-optimized-62500-control-1000.summary.json).
- [Combined timings and 100-iteration blocks](uuid-optimized-62500-1000.comparison.json).
- [Metadata and fingerprints](uuid-optimized-62500-control-1000.metadata.json), [verification log](uuid-optimized-62500-control-1000.log), [build log](uuid-optimized-62500-control-1000.build.log).
