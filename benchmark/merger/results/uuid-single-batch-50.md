# UUID Merger: single-batch, 50-iteration baseline

Recorded October 21, 2026. All 50 iterations completed, and all **22,500,000 cells** passed final-state verification.

The table, seed, payload generation, sampling, storage settings, and library match the earlier UUID baseline. The input is now **one DataChunk with exactly 625,000 rows**, passed to **one AppendDataChunk call per iteration**. There is no caller-side slicing or padding to DuckDB’s standard vector size. This uses the native C++ batch API, rather than Apache Arrow conversion. The untimed initial load still uses standard chunks.

The 625,000-row append exceeds the default automatic flush threshold. DuckDB checks that threshold after collecting the full input, so the complete merge happens during the one append call. Close has no remaining rows to flush. Internal DuckDB storage chunking is unchanged.

## Results

| Measurement | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Append + entire merge | 811.59 | 752.87 | 1094.00 | 1532.89 |
| Final flush / Close | 0.000313 | 0.000313 | 0.000459 | 0.000501 |
| Commit | 168.73 | 143.97 | 335.45 | 421.91 |
| Complete upsert: begin through commit | 980.53 | 906.58 | 1277.93 | 1889.51 |
| Batch preparation (excluded) | 99.86 | 85.46 | 181.56 | 307.26 |

Complete-upsert range: **807.09–1937.16 ms**. Total measured time: **49.03 seconds**, covering **31,250,000 row updates**. All 50 measurements are included, with no excluded warmups. Phase medians are calculated independently.

The previous 1,000-iteration chunked-input run had a complete-upsert median of 1,018.27 ms. This 50-iteration run had a median of 906.58 ms, but different run lengths and execution conditions limit direct performance conclusions. Initial iterations were slower and are retained in these results.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-uuid-single-batch-50-repeat
```

Defaults retain the requested nine-column schema, 2,500,000 initial rows, fresh random 25% sampling without replacement each iteration, seed 20261021, one worker thread, an on-disk database, and one transaction/commit per iteration. Generation, setup checkpoint, and verification are outside upsert timing. Checkpoint threshold is 1 TB. The library SHA-256 matches the earlier run; neither the Merger nor other database implementation code was changed.

Both `uuid_benchmark.cpp` and the older `merge_benchmark.cpp` now use one full input batch. The older test also passed a 10,001-row / nine-column correctness check (90,009 cells), exercising an unaligned batch larger than the standard vector size. The UUID workload passed a 1,000-row / three-iteration smoke check before the full run.

- [All 50 raw measurements](uuid-single-batch-50.csv)
- [Timing summary](uuid-single-batch-50.summary.json)
- [Build and source fingerprints](uuid-single-batch-50.metadata.json)
- [Verification log](uuid-single-batch-50.log)
- [Build log](uuid-single-batch-50.build.log)
