#!/usr/bin/env python3
"""Compare saturated dispatcher fallback limits on one 4C runner."""
from __future__ import annotations
import json, statistics, sys
from pathlib import Path
CAPS = (0, 8, 256)
METRICS = ("requests_per_second", "p50_us", "p95_us", "p99_us")

def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("artifacts/overflow-cap")
    values = {cap: {metric: [] for metric in METRICS} for cap in CAPS}
    failures = []
    for cap in CAPS:
        for run in (1, 2, 3):
            path = root / f"overflow-{cap}-run{run}.json"
            try: result = json.loads(path.read_text())["latency"]
            except (OSError, ValueError, KeyError, TypeError) as exc:
                failures.append(f"{path}: {exc}"); continue
            if result.get("errors", 0): failures.append(f"{path}: errors={result['errors']}")
            for metric in METRICS:
                value = result.get(metric)
                if not isinstance(value, (int, float)): failures.append(f"{path}: missing {metric}")
                else: values[cap][metric].append(float(value))
    med = {}
    print("# Dispatcher overflow-cap A/B (4C, 4096 idle, concurrency 64)\n")
    print("| Max overflow goroutines | req/s | p50 µs | p95 µs | p99 µs |")
    print("|---:|---:|---:|---:|---:|")
    for cap in CAPS:
        med[cap] = {}
        for metric in METRICS:
            if len(values[cap][metric]) != 3: failures.append(f"cap {cap}: expected 3 {metric} samples")
            else: med[cap][metric] = statistics.median(values[cap][metric])
        if len(med[cap]) == len(METRICS):
            m=med[cap]; print(f"| {cap} | {m['requests_per_second']:.1f} | {m['p50_us']:.1f} | {m['p95_us']:.1f} | {m['p99_us']:.1f} |")
    if failures:
        print("\n## Sample problems")
        print("\n".join(f"- {x}" for x in failures)); return 1
    print("\nRelative to default cap 256:")
    for cap in (0, 8):
        print(f"\nCap {cap}:")
        for metric in METRICS:
            delta=(med[cap][metric]/med[256][metric]-1)*100 if med[256][metric] else 0
            print(f"- {metric}: {delta:+.2f}%")
    return 0
if __name__ == "__main__": raise SystemExit(main())
