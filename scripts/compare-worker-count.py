#!/usr/bin/env python3
"""Compare dispatcher worker counts on a single 4C runner."""
from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

METRICS = ("requests_per_second", "p50_us", "p95_us", "p99_us")
WORKERS = (4, 8, 12)


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("artifacts/worker-count")
    samples = {workers: {metric: [] for metric in METRICS} for workers in WORKERS}
    failures: list[str] = []
    for workers in WORKERS:
        for run in (1, 2, 3):
            path = root / f"workers-{workers}-run{run}.json"
            try:
                result = json.loads(path.read_text(encoding="utf-8"))["latency"]
            except (OSError, json.JSONDecodeError, KeyError, TypeError) as exc:
                failures.append(f"{path}: {exc}")
                continue
            if result.get("errors", 0) != 0:
                failures.append(f"{path}: request errors={result.get('errors')}")
            for metric in METRICS:
                value = result.get(metric)
                if not isinstance(value, (int, float)):
                    failures.append(f"{path}: missing metric {metric}")
                else:
                    samples[workers][metric].append(float(value))

    medians: dict[int, dict[str, float]] = {}
    print("# 4C/16GB Reactor dispatcher worker-count A/B (4096 idle connections)")
    print()
    print("| Workers | req/s | p50 µs | p95 µs | p99 µs |")
    print("|---:|---:|---:|---:|---:|")
    for workers in WORKERS:
        medians[workers] = {}
        for metric in METRICS:
            values = samples[workers][metric]
            if len(values) != 3:
                failures.append(f"workers {workers}: expected 3 {metric} samples, got {len(values)}")
                continue
            medians[workers][metric] = statistics.median(values)
        if len(medians[workers]) == len(METRICS):
            m = medians[workers]
            print(f"| {workers} | {m['requests_per_second']:.1f} | {m['p50_us']:.1f} | {m['p95_us']:.1f} | {m['p99_us']:.1f} |")
    if failures:
        print("\n## Sample problems")
        for failure in failures:
            print(f"- {failure}")
        return 1
    baseline = medians[12]
    print("\nRelative to 12 workers:")
    for workers in (4, 8):
        current = medians[workers]
        print(f"\n{workers} workers:")
        for metric in METRICS:
            delta = (current[metric] / baseline[metric] - 1.0) * 100 if baseline[metric] else 0.0
            print(f"- {metric}: {delta:+.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
