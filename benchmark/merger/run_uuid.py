#!/usr/bin/env python3
"""Build and measure repeated UUID primary-key updates in one database/process."""
import argparse
import csv
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from run import ROOT, capture, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path, default=ROOT / 'build/release')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=2500000)
    parser.add_argument('--updates', type=int, help='Existing keys updated per iteration (default: rows / 4)')
    parser.add_argument('--iterations', type=int, default=1000)
    parser.add_argument('--seed', type=int, default=20261021)
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--order', choices=['random', 'primary-key', 'row-id', 'prefix-8', 'prefix-gather'], default='random')
    parser.add_argument('--layout', choices=['insertion', 'primary-key'], default='insertion')
    args = parser.parse_args()
    if args.rows < 4 or args.rows % 4 or args.iterations < 1 or args.jobs < 1:
        parser.error('rows >= 4 and divisible by four, iterations >= 1, jobs >= 1 required')
    args.updates = args.rows // 4 if args.updates is None else args.updates
    if not 1 <= args.updates <= args.rows:
        parser.error('updates must be between 1 and rows')
    build, output = args.build_dir.resolve(), args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    build_command = ['cmake', '--build', str(build), '--target', 'duckdb', '--parallel', str(args.jobs)]
    print('Building current library...', flush=True)
    with (output / 'build.log').open('w') as log:
        subprocess.run(build_command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
    library = build / 'src' / ('libduckdb.dylib' if sys.platform == 'darwin' else 'libduckdb.so')
    compiler = os.environ.get('CXX', 'c++')
    source = ROOT / 'benchmark/merger/uuid_benchmark.cpp'
    executable = output / 'uuid_benchmark'
    compile_command = [compiler, '-std=c++11', '-O3', '-DNDEBUG', '-pthread', '-I' + str(ROOT / 'src/include'),
                       str(source), '-L' + str(library.parent), '-Wl,-rpath,' + str(library.parent),
                       '-lduckdb', '-o', str(executable)]
    subprocess.run(compile_command, cwd=ROOT, check=True)
    metadata = {
        'timestamp_utc': datetime.now(timezone.utc).isoformat(),
        'git_head': capture(['git', 'rev-parse', 'HEAD']), 'git_status': capture(['git', 'status', '--short']),
        'platform': platform.platform(), 'compiler': capture([compiler, '--version']),
        'parameters': {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        'build_command': build_command, 'compile_command': compile_command,
        'library_sha256': digest(library), 'cmake_cache': (build / 'CMakeCache.txt').read_text(),
        'art_experiment_environment': {k: os.environ.get(k) for k in (
            'DUCKDB_ART_BUFFER_CACHE', 'DUCKDB_ART_LOOKUP_LANES')},
        'source_sha256': {p: digest(ROOT / p) for p in (
            'benchmark/merger/uuid_benchmark.cpp', 'benchmark/merger/run_uuid.py',
            'benchmark/merger/run.py', 'src/main/appender.cpp', 'src/storage/data_table.cpp',
            'src/main/client_context.cpp', 'src/include/duckdb/main/appender.hpp',
            'src/storage/table/row_group_collection.cpp',
            'src/storage/table/row_group.cpp', 'src/storage/table/column_data.cpp',
            'src/include/duckdb/storage/table/column_data.hpp',
            'src/include/duckdb/storage/table/update_state.hpp',
            'src/include/duckdb/storage/table/merger_fetch_state.hpp',
            'src/storage/table/update_segment.cpp', 'src/storage/table/standard_column_data.cpp',
            # start Anybase changes
            'src/include/duckdb/execution/index/art/art_operator.hpp',
            'src/include/duckdb/execution/index/fixed_size_allocator.hpp',
            'src/include/duckdb/execution/index/fixed_size_buffer.hpp',
            'src/execution/index/fixed_size_buffer.cpp',
            # end Anybase changes
            'src/execution/index/art/art.cpp', 'src/common/types/conflict_manager.cpp',
            'src/include/duckdb/common/types/conflict_manager.hpp')},
        'workload': 'One on-disk database, one worker thread, repeated committed updates; no excluded warmup. '
                    'One exact-sized update DataChunk and one AppendDataChunk call per iteration; no caller-side slicing. '
                    'Preparation outside total_ms; default Merger automatic flush included in append_ms. '
                    'Full final-state verification outside timing. Setup checkpoint only; automatic checkpoint threshold 1TB.',
        'verified': False,
    }
    (output / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    (output / 'source.diff').write_text(capture(['git', 'diff', '--', 'src']) + '\n')
    with tempfile.TemporaryDirectory(prefix='duckdb-uuid-merge-') as temp:
        command = [str(executable), str(Path(temp) / 'bench.duckdb'), str(args.rows), str(args.iterations), str(args.seed), str(args.updates), args.order, args.layout]
        with (output / 'runs.csv').open('w') as measurements, (output / 'run.log').open('w') as log:
            process = subprocess.Popen(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=log)
            for index, line in enumerate(process.stdout):
                measurements.write(line)
                measurements.flush()
                if index and (index <= 3 or index % 10 == 0):
                    fields = line.strip().split(',')
                    print(f'Iteration {fields[0]}/{args.iterations}: total={float(fields[-1]):.2f} ms', flush=True)
            if process.wait():
                raise RuntimeError(f'Benchmark failed; see {output / "run.log"}')
    with (output / 'runs.csv').open() as file:
        results = list(csv.DictReader(file))
    if len(results) != args.iterations:
        raise RuntimeError('Incomplete iteration output')
    def describe(values):
        values = sorted(values)
        def percentile(p):
            position = (len(values) - 1) * p
            lo = int(position)
            hi = min(lo + 1, len(values) - 1)
            return values[lo] + (values[hi] - values[lo]) * (position - lo)
        return dict(mean=statistics.mean(values), median=statistics.median(values), min=values[0], max=values[-1],
                    p90=percentile(.90), p95=percentile(.95), p99=percentile(.99))
    summary = {key: describe([float(r[key]) for r in results]) for key in results[0] if key.endswith('_ms')}
    summary['append_plus_flush_ms'] = describe([float(r['append_ms']) + float(r['final_flush_ms']) for r in results])
    summary['reorder_plus_append_plus_flush_ms'] = describe([float(r['reorder_ms']) + float(r['append_ms']) + float(r['final_flush_ms']) for r in results])
    summary['prepare_plus_append_plus_flush_ms'] = describe([float(r['prepare_ms']) + float(r['append_ms']) + float(r['final_flush_ms']) for r in results])
    totals = [float(r['total_ms']) for r in results]
    summary['total_measured_seconds'] = sum(totals) / 1000
    summary['first_100_total_ms'] = describe(totals[:100])
    summary['last_100_total_ms'] = describe(totals[-100:])
    (output / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    metadata['verified'] = True
    (output / 'metadata.json').write_text(json.dumps(metadata, indent=2) + '\n')
    print(json.dumps(summary, indent=2))
    print(f'Verified results: {output}')


if __name__ == '__main__':
    main()
