# Unordered Merger benchmark

Measures the custom C++ `Merger` path in `src/storage/data_table.cpp`, rather
than SQL `MERGE INTO`. No changes to the merge implementation are required.

```sh
python3 benchmark/merger/run.py --output build/merge-baseline
# After changing the implementation, use the same parameters/build directory:
python3 benchmark/merger/run.py --label permutation --output build/merge-permutation
```

The runner rebuilds the current `duckdb` library in the existing
`build/release` CMake build, then compiles a standalone executable against it.
Use `--build-dir PATH` for another configured Release build. Use identical
compiler, optimization, sanitizer, and allocator settings for comparisons.
No benchmark framework or additional Python packages are required. macOS and
Linux are supported. Output directories must not already exist.

## Recorded baseline

The subsequent [1,000-iteration baseline](results/baseline-1000.md) includes
percentiles, outliers, first/last-100 comparisons, and all raw measurements.
All 1,000 measured iterations passed full value verification. Its median flush
was 312.37 ms and median sampled peak RSS was 348.04 MiB. Each iteration used
a fresh process; this does not measure cumulative retention in one process.

Current implementation at `be09571669fa4b87aa3b5ab8cbba0205a5ad9f6e`,
macOS arm64, Release `-O3 -DNDEBUG`, without active sanitizer compiler flags.
Each layout has five measured runs and one excluded warmup. Every run verified
all 5,000,000 cells successfully.

| Layout | Row groups | Median flush | Median append-through-commit | Median sampled peak RSS | Median peak RSS increase |
| --- | ---: | ---: | ---: | ---: | ---: |
| 16,384 rows/group | 7 | 318.53 ms | 451.18 ms | 353.97 MiB | 173.75 MiB |
| Default 122,880 rows/group | 1 | 316.88 ms | 413.78 ms | 342.03 MiB | 185.88 MiB |

Flush ranges were 316.71–354.21 ms and 290.57–338.53 ms respectively.
These are machine-specific baselines, not evidence of a performance improvement.
Compare a candidate against the matching layout, not across these two rows.
The RSS increase is calculated per run before taking its median.

Raw runs, including the marked warmups, are preserved in
[`results/baseline.csv`](results/baseline.csv). Build/source fingerprints and
full summaries are in [`results/baseline.json`](results/baseline.json).
The default-layout control can be repeated with:

```sh
python3 benchmark/merger/run.py --row-group-size 122880 \
  --label permutation-default-layout --output build/merge-permutation-default-layout
```

## Workload

- 100,000 existing rows, 50 total BIGINT columns: one unique primary key and
  49 independently generated pseudorandom payload columns.
- Seed `20260924`, deterministic shuffle and value generation. Initial values
  are negative; replacement values are positive, so all payload cells change.
- A fresh temporary on-disk database for each process. Explicit 16,384-row
  groups give seven groups with this row count; the benchmark checks the actual
  layout. Setup inserts and checkpointing are outside timing.
- All keys are present and shuffled: 100% global conflicts, no duplicate keys,
  no transaction-local conflicts, no new inserts. This isolates unordered updates.
- One exact-sized input batch is prepared before measurement. It remains alive throughout
  measurement and is included in baseline RSS. One explicit transaction, one
  explicit Merger flush, one commit, one DuckDB worker thread.
- Five fresh-process measurements, plus one excluded fresh-process warmup.
  The warmup warms system/file caches; it does not warm each process's heap.
- Verify all 5,000,000 cells and row count after timing. A wrong result fails
  the run, including when values are assigned to the wrong rows or columns.

Change `--rows`, `--columns`, `--seed`, `--row-group-size`, `--runs`, or
`--warmups` as needed. Rows must stay below the appender's automatic flush
threshold so `flush_ms` always measures the whole batch. To test the default
122,880-row storage layout (one group for this workload), pass
`--row-group-size 122880` and use a separate output directory.

## Measurements

`runs.csv` includes warmups, marked explicitly. `summary.json` contains the
median/min/max of measured runs only. `metadata.json` records parameters,
platform, compiler, CMake cache, Git revision/status, library SHA-256, and
benchmark/implementation source hashes. `source.diff` captures tracked source
changes; `build.log` captures the library build.

- `append_ms`: buffering prepared chunks into the Merger.
- `flush_ms`: the full merge flush, including reordering/default resolution,
  conflict lookup, updates, and appender collection reset; excludes commit.
- `commit_ms`: transaction commit, including WAL work. Automatic checkpointing
  is suppressed with a 1 TB threshold; explicit setup checkpoint is untimed.
- `total_ms`: append through commit, including boundary RSS measurements.
- `rss_*_bytes`: resident memory before buffering, after buffering, after flush,
  and after commit.
- `sampled_peak_bytes`: maximum RSS sampled during append/flush/commit at roughly
  1 ms intervals, plus phase boundaries. Shorter spikes may be missed.
- `sampled_peak_delta_bytes`: peak minus pre-buffering RSS, clamped to zero.
- `lifetime_peak_before_verification_bytes`: OS process high-water mark including
  setup, captured before verification. It cannot isolate merge allocations.

RSS includes input, cached database pages, allocator-retained memory, and the
sampler thread. It is not a count of live allocations or a leak detector.
Sampling adds small overhead equally to baseline and candidate runs. Compare
`flush_ms` and RSS together; commit and whole-process peaks have additional
storage/setup effects. This workload does not measure string-heap retention,
mixed insert/update behavior, or repeated flushes in one long-lived process.

## UUID primary-key baseline (2.5 million rows, 25% updates)

```sh
python3 benchmark/merger/run_uuid.py --output build/merger-uuid-baseline-1000
# Small correctness check:
python3 benchmark/merger/run_uuid.py --rows 1000 --iterations 3 --output build/merger-uuid-smoke
```

This separate benchmark preserves the original wide-BIGINT workload and results.
It creates exactly these columns, in order:

| Column | DuckDB type |
| --- | --- |
| MRID | UUID PRIMARY KEY |
| RDFLAGS | INTEGER (Int32) |
| DFLAGS | UINTEGER (Uint32) |
| SCTIME | TIMESTAMP (microseconds) |
| LFLAGS | USMALLINT (Uint16) |
| ESFLAGS | USMALLINT (Uint16) |
| PREP | DOUBLE |
| EFLAGS | USMALLINT (Uint16) |
| DIS | DOUBLE |

Defaults are 2,500,000 initial rows, 625,000 updates per iteration, 1,000
iterations, and seed 20261021. One temporary on-disk database and process are
used for the entire run, with one DuckDB worker thread. Initial loading and a
setup checkpoint are untimed. Each iteration commits its updates before the next
iteration. There are no excluded warmups: iteration 1 is part of the baseline.

Use `--updates` to set the number of keys updated per iteration independently
of the initial table size. For example, this retains the 2.5-million-row table
and updates a fresh random 62,500 existing keys (2.5%) each iteration:

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --output build/merger-uuid-62500-1000
```

With 62,500 updates the batch is below the default automatic flush threshold,
so `Close()` performs the merge. Compare `append_ms + final_flush_ms` per
iteration with larger batches, whose merge occurs during append.

A vector retains every inserted UUID. Each iteration independently samples
the requested update count (25% by default) without replacement using partial Fisher-Yates, in random order,
and generates fresh pseudorandom values for all eight payload columns. Values
include signed Int32s, full-range unsigned flags, timestamps from 2020 through
2029, and finite doubles in [-1,000,000, 1,000,000). The seed reproduces the
workload on the same C++ standard library/build (integer-distribution mappings
may vary between standard libraries).

The prepared columnar batch is one DuckDB `DataChunk`, allocated with capacity
and cardinality exactly equal to the update row count (625,000 by default).
Each iteration calls `Merger::AppendDataChunk` exactly once, with no caller-side
splitting or padding to `STANDARD_VECTOR_SIZE`. This is the native batch API;
it is not an Apache Arrow `RecordBatch` or an Arrow conversion benchmark. Preparation and sampling
are excluded from merge timing. The default `Merger` uses MRID as its conflict
target with no API or implementation changes. Every update key already exists,
there are no duplicate keys within an iteration, and no rows are inserted.

`runs.csv` is flushed after every iteration:

- `prepare_ms`: random selection and batch generation, outside `total_ms`.
- `append_ms`: appending all prepared chunks, **including automatic flushes**.
- `final_flush_ms`: `Close()`, including the remaining flush.
- `commit_ms`: commit/WAL work.
- `total_ms`: begin transaction through commit, including Merger construction,
  all appends, all flushes, and close. Use this as the end-to-end upsert baseline.

The 625,000-row batch exceeds the default automatic flush threshold of 204,800
rows. Since the threshold is checked after the full append, the entire batch
is automatically flushed during the single append call. `Close()` has no
remaining rows to flush. Consequently `append_ms` measures buffering plus the
full merge, and `final_flush_ms` alone does not measure the update. DuckDB
retains its internal storage chunking; only caller-side splitting is removed.
Automatic checkpointing has a 1 TB threshold; growing WAL, database state,
cache state, and allocator retention are part of this repeated-update workload.
The temporary database/WAL are removed when the runner exits. Allow sufficient
disk space for the full run; this performs 625 million row updates.

After all iterations, an untimed streaming query checks every cell of all
2.5 million rows, including MRIDs, against each row's last update generation.
It fails on extra/missing keys, nulls, or wrong payloads. This is final-state
verification; it does not verify every intermediate iteration separately.
`metadata.json` stays `verified: false` unless the process completes and
verification passes. `run.log` records setup and verification messages/errors.

The runner rebuilds the current Release library and fingerprints it and its
sources. `summary.json` records mean, median, min, max, interpolated p90/p95/p99,
total measured seconds, and first/last-100 timing distributions. Reuse the same
build settings, seed, row count, and iteration count for later comparisons.
`--rows` must be divisible by four. `--iterations`, `--seed`, `--build-dir`, and
`--jobs` are configurable. Output directories must be new.

The earlier chunked-input [UUID 1,000-iteration baseline](results/uuid-baseline-1000.md)
contains all raw measurements, summaries, build fingerprints, and verification
logs. Median begin-through-commit time was **1,018.27 ms** per 625,000-row update;
p95 was **1,194.52 ms**. All **22,500,000 cells** passed final-state verification.


### Single-batch, 50-iteration rerun

Both C++ benchmarks now submit one exact-sized input batch in one append call,
without caller-side alignment to DuckDB's standard chunk size. The earlier
1,000-iteration results above used caller-side chunking.

```sh
python3 benchmark/merger/run_uuid.py --iterations 50 --output build/merger-uuid-single-batch-50
```

The completed [single-batch rerun](results/uuid-single-batch-50.md) verified all
22,500,000 cells. Median append-plus-merge was **752.87 ms**, and median complete
upsert including commit was **906.58 ms**. All 50 measurements and build/source
fingerprints are preserved with the report.

### Opt-in Merger flush profiling

Merger flush profiling is available again for the smaller-update investigation.
It is disabled by default; `--profile` sets `DUCKDB_MERGER_PROFILE=1` only in
the benchmark child. Without the option, the runner explicitly disables it.
No ART buffer-cache diagnostics or `--buffer-profile` option were restored.

```sh
python3 benchmark/merger/run_uuid.py --iterations 1000 --updates 62500 --profile --output build/merger-62500-profile-repeat
```

Each nonempty Merger flush emits one `MERGER_PROFILE` JSON record to stderr.
The runner extracts `flush_profile.jsonl`, `flush_profile.csv`, and
`flush_summary.json`. Timers distinguish inclusive and exclusive time; use
exclusive time to avoid counting nested work twice. Emission is outside the
internal flush timer, but is included in the external append/Close timing.
Preparation, initial loading, and the explicit commit are not profiled.

Storage subphases separate undo-value capture, base-array rebuilding, undo
allocation/setup, conflict checks, effective-update filtering, locks, and vector
format setup. Update counters record dense/sparse base state, new/reused
transaction nodes, merged rows, validity/string/numeric calls, and the sizes of
rebuilt base and captured undo arrays. Array-byte counts describe output
representations, not hardware memory traffic or allocation measurements.

Fine timers add overhead, especially across thousands of small calls. Compare
with an unprofiled control on the same build. Historical reports and raw
profiles remain in `results/`; earlier reports describe their original builds.

The [62,500-change, 1,000-iteration profile](results/uuid-62500-flush-profile-1000.md)
includes matching controls, detailed storage-merge timings, density/copy-volume
counters, validation, and the recommended next optimization sequence.

The [four optimizations outside UpdateSegment](results/uuid-four-outside-update-segment.md)
record reference-only chunks, update-state reuse, actual-range grouping, and
scoped fixed-width column fetch reuse, with staged controls and a final
1,000-iteration comparison.


### Grouping optimization result

The first grouping change reduces repeated map lookups, updates buckets by
reference, and uses vector-sized selection capacity. The [50-iteration
comparison](results/uuid-grouping-improvement-50.md) records a fresh
profiling-disabled before/after median of **707.50 ms → 672.13 ms** for append
plus merge, excluding commit (**5.00% lower**). Profiled grouping time averaged
**71.30 ms → 48.74 ms**, and requested selection capacity fell from
**565.90 MiB → 9.54 MiB**. Downstream sorting remains unchanged.

All three full-size runs passed final verification; the focused grouping
regression passed 18 assertions, including full buckets, nullable payloads,
mixed inserts, rollback, and duplicate rejection.


### Sort each group once

The latest change sorts each group's shared selection by row ID before slicing
both payloads and IDs, allowing downstream value and validity segments to use
their existing sorted fast path. Already-sorted buckets skip the group sort.
The [50-iteration sorting comparison](results/uuid-sorting-improvement-50.md)
records **689.10 ms → 617.19 ms** median append-plus-merge time, excluding commit
(**10.44% lower**). Combined group/segment sorting time averaged
**110.90 ms → 25.09 ms**. Actual sorts fell from **19,536 → 1,221** per flush;
all downstream sorting guards remain enabled.

New profile counters distinguish actual sorts from fast-path hits:
`group_sorts`, `group_sort_fast_paths`, `segment_sorts`, and
`segment_sort_fast_paths`. The `sort_group_selection` phase measures the added
once-per-group sorting/check work. Both profile runs and both unprofiled
controls passed full final-state verification; the expanded regression passed
36 assertions, including pre-sorted groups presented out of group order.


### Reuse existing conflict flags

The conflict manager now uses its primary conflict validity array for input
position membership, eliminating the redundant per-row unordered set. The
[50-iteration conflict comparison](results/uuid-conflict-improvement-50.md)
records **641.25 ms → 581.31 ms** median append-plus-merge time, excluding commit
(**9.35% lower**). Mean ART lookup-plus-recording time was
**314.17 ms → 277.22 ms**. Tail results are mixed; no p95 improvement is claimed.

All four full-size runs passed final verification. The rebuilt test runner
passed 139 assertions in merger tests and 146 assertions in selected existing
SQL conflict tests. The report separately records a pre-existing multi-row
DO NOTHING/NULL edge case found in the baseline. The runner fingerprints both
conflict-manager implementation files for future comparisons.


### Adaptive duplicate-target validation

This round changes only `CheckForDuplicateTargets`: allocation-free ordered
validation, a bounded bitset for compact unordered row-ID ranges, and a reserved
hash-set fallback for sparse ranges. Global/local calls remain independent;
the input and duplicate error are unchanged. ART traversal and callbacks are
reserved for the next round.

The [50-iteration comparison](results/uuid-duplicates-improvement-50.md) records
**563.95 ms → 514.95 ms** median append-plus-merge time, excluding commit
(**8.69% lower**). Mean duplicate-check time was **60.98 ms → 1.07 ms**
(**98.25% lower**). All four full-size runs passed final verification. The
repository runner passed 236 assertions in merger tests and 146 assertions in
selected SQL tests, including the added ordered/compact/sparse/local cases.
