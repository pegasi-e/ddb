#!/usr/bin/env python3
"""Build and run the custom Merger benchmark in fresh processes."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]


def capture(args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def digest(path):
    with path.open("rb") as source:
        result = hashlib.sha256()
        for block in iter(lambda: source.read(1024 * 1024), b""):
            result.update(block)
        return result.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build/release")
    parser.add_argument("--output", type=Path, required=True, help="New directory for CSV, metadata, and build log")
    parser.add_argument("--label", default="baseline")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--columns", type=int, default=50, help="Total columns, including the BIGINT primary key")
    parser.add_argument("--row-group-size", type=int, default=16384)
    parser.add_argument("--seed", type=int, default=20260924)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    if args.runs < 1 or args.warmups < 0 or args.jobs < 1:
        parser.error("Require runs >= 1, warmups >= 0, jobs >= 1")
    if platform.system() not in ("Darwin", "Linux"):
        parser.error("RSS sampling currently supports macOS and Linux")
    build = args.build_dir.resolve()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    compiler = os.environ.get("CXX", "c++")
    build_command = ["cmake", "--build", str(build), "--target", "duckdb", "--parallel", str(args.jobs)]
    print("Building the current library...", flush=True)
    with (output / "build.log").open("w") as log:
        subprocess.run(build_command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, check=True)
    library = build / "src" / ("libduckdb.dylib" if sys.platform == "darwin" else "libduckdb.so")
    executable = output / "merge_benchmark"
    compile_command = [compiler, "-std=c++11", "-O3", "-DNDEBUG", "-pthread",
                       "-I" + str(ROOT / "src/include"), str(ROOT / "benchmark/merger/merge_benchmark.cpp"),
                       "-L" + str(library.parent), "-Wl,-rpath," + str(library.parent), "-lduckdb",
                       "-o", str(executable)]
    subprocess.run(compile_command, cwd=ROOT, check=True)
    metadata = {
        "label": args.label, "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_head": capture(["git", "rev-parse", "HEAD"]),
        "git_status": capture(["git", "status", "--short"]),
        "platform": platform.platform(), "machine": platform.machine(), "cpu_count": os.cpu_count(),
        "compiler": capture([compiler, "--version"]), "build_command": build_command,
        "compile_command": compile_command, "library": str(library), "library_sha256": digest(library),
        "parameters": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
        "source_sha256": {p: digest(ROOT / p) for p in (
            "src/storage/data_table.cpp", "src/main/appender.cpp", "src/main/client_context.cpp",
            "benchmark/merger/merge_benchmark.cpp", "benchmark/merger/run.py")},
        "cmake_cache": (build / "CMakeCache.txt").read_text(),
        "memory_notes": "1 ms sampled RSS during append/flush/commit; lifetime peak includes setup, excludes verification. Neither metric proves a leak.",
    }
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    (output / "source.diff").write_text(capture(["git", "diff", "--", "src"]) + "\n")
    results = []
    with (output / "runs.csv").open("w", newline="") as csvfile:
        writer = None
        for index in range(args.warmups + args.runs):
            warmup = index < args.warmups
            with tempfile.TemporaryDirectory(prefix="duckdb-merge-") as temp:
                command = [str(executable), str(Path(temp) / "bench.duckdb"), str(args.rows),
                           str(args.columns), str(args.row_group_size), str(args.seed)]
                result = json.loads(capture(command))
            result = {"label": args.label, "warmup": warmup,
                      "run": index + 1 if warmup else index - args.warmups + 1, **result}
            if writer is None:
                writer = csv.DictWriter(csvfile, fieldnames=result)
                writer.writeheader()
            writer.writerow(result)
            csvfile.flush()
            if not warmup:
                results.append(result)
            print(f"{'warmup' if warmup else 'run'} {result['run']}: "
                  f"flush={result['flush_ms']:.2f} ms, total={result['total_ms']:.2f} ms, "
                  f"peak RSS={result['sampled_peak_bytes'] / 2**20:.2f} MiB, "
                  f"RSS increase={result['sampled_peak_delta_bytes'] / 2**20:.2f} MiB", flush=True)
    metrics = [key for key in results[0] if key.endswith(("_ms", "_bytes"))]
    summary = {key: {"median": statistics.median(r[key] for r in results),
                     "min": min(r[key] for r in results), "max": max(r[key] for r in results)}
               for key in metrics}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Results: {output}")


if __name__ == "__main__":
    main()
