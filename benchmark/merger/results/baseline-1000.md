# Baseline: 1,000 iterations

100,000 shuffled existing rows per iteration; 50 BIGINT columns including the primary key; seven row groups of up to 16,384 rows. Seed 20260924, one DuckDB worker thread, Release build. Merge implementation unchanged.

1,000 measured iterations plus one excluded warmup, each in a fresh process/database. All iterations passed verification of all 5,000,000 cells (5 billion cell checks across measured iterations). Wall time was approximately 13 minutes including setup, verification, and cleanup.

| Metric | Median | Mean | P95 | P99 | Min | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffering (ms) | 3.36 | 3.51 | 4.79 | 5.98 | 2.46 | 8.01 |
| Flush (ms) | 312.37 | 315.98 | 348.22 | 412.05 | 278.41 | 1488.52 |
| Commit (ms) | 78.46 | 82.50 | 111.04 | 140.11 | 69.88 | 206.94 |
| Append through commit (ms) | 396.01 | 402.01 | 447.38 | 548.94 | 354.61 | 1619.02 |
| Peak RSS (MiB) | 348.04 | 352.66 | 375.12 | 385.70 | 343.16 | 391.28 |
| Peak RSS increase (MiB) | 169.06 | 168.62 | 182.83 | 192.66 | 140.50 | 213.92 |

Percentiles use nearest rank. Timing excludes data generation and result verification. Memory is process RSS sampled about every 1 ms during append/flush/commit; brief spikes can be missed. RSS increase is computed per iteration against its pre-buffering baseline.

| Metric | First 100 median | Last 100 median |
| --- | ---: | ---: |
| Flush (ms) | 309.91 | 320.90 |
| Append through commit (ms) | 394.90 | 406.66 |
| Peak RSS (MiB) | 348.52 | 347.85 |
| Peak RSS increase (MiB) | 167.91 | 170.39 |

4 flushes exceeded 500 ms; 1 exceeded 1 second. These observations do not establish the cause of the timing outliers.

**Memory interpretation:** Each iteration exits and releases its process memory. This measures variability across fresh processes, not cumulative retention or leaks over 1,000 merges in one process. No claim of leak freedom follows from these results.

Raw data: [baseline-1000.csv](baseline-1000.csv). Build/source fingerprints, distribution, and slowest runs: [baseline-1000.json](baseline-1000.json).

Reproduce:

```sh
python3 benchmark/merger/run.py --runs 1000 --label baseline-1000 \
  --output build/merge-baseline-100k-50cols-1000-repeat
```
