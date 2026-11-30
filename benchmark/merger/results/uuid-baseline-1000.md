# UUID Merger baseline: 1,000 iterations

Recorded October 21, 2026. All 1,000 iterations completed successfully; the full final-state check verified all **22,500,000 cells**.

## Workload

- 2,500,000 initial rows; MRID UUID PRIMARY KEY with the eight requested typed payload columns.
- A newly sampled 625,000 distinct existing MRIDs per iteration (25%), with fresh pseudorandom payloads; **625,000,000 row updates** overall.
- One process, one on-disk database, one worker thread, one explicit transaction/commit per iteration; default Merger conflict handling and automatic flush threshold.
- No excluded warmups. Data generation, initial load/checkpoint, and final verification are outside upsert timing.
- Prepared native DuckDB DataChunks form the columnar input batch; no Arrow conversion is measured.
- Checkpoint threshold 1 TB suppresses automatic checkpointing for this run. WAL/commit costs are included.
- Seed 20261021; Release `-O3 -DNDEBUG`; no active sanitizer compiler flags.

Git revision: `79a792bce8b694e93eb77408e3a035a0efb143de`. Platform: `macOS-26.7.1-arm64-arm-64bit-Mach-O`.

## Results

| Measurement | Mean (ms) | Median (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Complete upsert: begin through commit | 1044.91 | 1018.27 | 1194.52 | 1277.05 |
| Append, including automatic flushes | 813.43 | 791.36 | 943.04 | 1010.72 |
| Final flush / Close | 91.57 | 89.02 | 95.81 | 163.43 |
| Commit | 139.77 | 134.89 | 178.72 | 239.30 |
| Batch preparation (excluded) | 80.30 | 77.91 | 88.17 | 136.79 |
| Append + all flushes (excluding commit) | 905.00 | 880.76 | 1041.58 | 1121.55 |

Complete-upsert range: **958.57–1641.23 ms**. Total measured upsert time: **1044.91 seconds** (17.42 minutes). Aggregate throughput: **598,136 row updates/second**, excluding preparation.

The first 100 iterations had a median of **1017.60 ms**; the last 100 had a median of **1034.19 ms** (+1.63%). These are observations from one machine/run, not evidence of a performance change.

Phase medians are calculated independently and need not sum to the total median. The append-plus-flush row is calculated per iteration before summarizing. At 625,000 rows, automatic flushes occur during append, so the final flush alone is not the upsert cost.

## Reproduce

```sh
python3 benchmark/merger/run_uuid.py --output build/merger-uuid-baseline-1000-repeat
```

The runner rebuilds the current configured Release library. Keep the same build configuration and parameters when comparing changes. See the [workload documentation](../README.md#uuid-primary-key-baseline-25-million-rows-25-updates).

- [All 1,000 raw measurements](uuid-baseline-1000.csv)
- [Timing summary](uuid-baseline-1000.summary.json)
- [Parameters, build configuration, library and source fingerprints](uuid-baseline-1000.metadata.json)
- [Setup and verification log](uuid-baseline-1000.log)
- [Library build log](uuid-baseline-1000.build.log)

Validation also included a 1,000-row / three-iteration smoke check and a full-size / two-iteration check. Both passed full final-state verification. The merger implementation was unchanged.
