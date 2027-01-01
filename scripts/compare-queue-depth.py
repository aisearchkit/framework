#!/usr/bin/env python3
"""Compare 1C Reactor small-request queue-depth A/B samples."""
from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

METRICS = ("requests_per_second", "p50_us", "p95_us", "p99_us")


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("artifacts/queue-depth")
    samples: dict[int, dict[str, list[float]]] = {
        depth: {metric: [] for metric in METRICS} for depth in (8, 24)
    }
    failures: list[str] = []
    for depth in (8, 24):
        for run in (1, 2, 3):
            path = root / f"queue-{depth}-run{run}.json"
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
                    samples[depth][metric].append(float(value))

    print("# 1C/5GB Reactor dispatcher queue-depth A/B (4096 idle connections)")
    print()
    print("| Queue depth | req/s | p50 µs | p95 µs | p99 µs |")
    print("|---:|---:|---:|---:|---:|")
    medians: dict[int, dict[str, float]] = {}
    for depth in (8, 24):
        medians[depth] = {}
        for metric in METRICS:
            values = samples[depth][metric]
            if len(values) != 3:
                failures.append(f"queue depth {depth}: expected 3 {metric} samples, got {len(values)}")
                continue
            medians[depth][metric] = statistics.median(values)
        if len(medians[depth]) == len(METRICS):
            m = medians[depth]
            print(f"| {depth} | {m['requests_per_second']:.1f} | {m['p50_us']:.1f} | {m['p95_us']:.1f} | {m['p99_us']:.1f} |")
    if all(len(medians[d]) == len(METRICS) for d in (8, 24)):
        base, tuned = medians[8], medians[24]
        print()
        for metric in METRICS:
            delta = (tuned[metric] / base[metric] - 1.0) * 100 if base[metric] else 0.0
            print(f"- {metric}: queue 24 vs 8 = {delta:+.2f}%")
        better = (
            tuned["requests_per_second"] >= base["requests_per_second"]
            and tuned["p95_us"] <= base["p95_us"]
            and tuned["p99_us"] <= base["p99_us"]
        )
        print(f"\nQueue depth 24 no-regression check: {'PASS' if better else 'NOT PASSED'}")
    if failures:
        print("\n## Sample problems")
        for failure in failures:
            print(f"- {failure}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
