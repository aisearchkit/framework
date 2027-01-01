#!/usr/bin/env python3
"""Compare shared and per-worker FIFO handoff on one 4C runner."""
from __future__ import annotations
import json
import re
import statistics
import sys
from pathlib import Path

MODES = ("shared-fifo", "per-worker-fifo")
METRICS = ("requests_per_second", "p50_us", "p95_us", "p99_us")
WORKER_RE = re.compile(
    r"worker=(\d+) tasks=(\d+) park_waits=(\d+) wakeups=(\d+) "
    r"queue_wait_ns=(\d+) queue_wait_max_ns=(\d+) queue_wait_log2_ns=([0-9,]+)"
)

def histogram_percentile(rows: list[dict], percentile: float) -> float:
    buckets = [sum(row["buckets"][i] for row in rows) for i in range(32)]
    total = sum(buckets)
    if not total:
        return 0.0
    target = max(1, int(total * percentile + 0.999999))
    seen = 0
    for index, count in enumerate(buckets):
        seen += count
        if seen >= target:
            # Bucket index is floor(log2(ns)); report its upper edge in us.
            return (2 ** (index + 1)) / 1000
    return (2 ** 32) / 1000

def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("artifacts/worker-handoff")
    values = {mode: {metric: [] for metric in METRICS} for mode in MODES}
    details = {mode: [] for mode in MODES}
    failures: list[str] = []
    for mode in MODES:
        for run in (1, 2, 3):
            stem = f"{mode}-run{run}"
            try:
                result = json.loads((root / f"{stem}.json").read_text())["latency"]
                log = (root / f"{stem}.log").read_text()
            except (OSError, ValueError, KeyError, TypeError) as exc:
                failures.append(f"{stem}: {exc}")
                continue
            if result.get("errors", 0):
                failures.append(f"{stem}: errors={result['errors']}")
            for metric in METRICS:
                value = result.get(metric)
                if not isinstance(value, (int, float)):
                    failures.append(f"{stem}: missing {metric}")
                else:
                    values[mode][metric].append(float(value))
            match = re.search(r"^epoll-worker-handoff (.*)$", log, re.M)
            if not match:
                failures.append(f"{stem}: missing epoll-worker-handoff stats")
                continue
            workers = [
                dict(id=int(a), tasks=int(b), park_waits=int(c), wakeups=int(d),
                     queue_wait_ns=int(e), queue_wait_max_ns=int(f),
                     buckets=[int(x) for x in g.split(",")])
                for a, b, c, d, e, f, g in WORKER_RE.findall(match.group(1))
            ]
            if len(workers) != 8 or any(len(w["buckets"]) != 32 for w in workers):
                failures.append(f"{stem}: expected 8 workers with 32 histogram buckets; got {len(workers)}")
                continue
            counts = [w["tasks"] for w in workers]
            details[mode].append({
                "tasks": sum(counts), "task_skew": max(counts) / min(counts) if min(counts) else float("inf"),
                "park_waits": sum(w["park_waits"] for w in workers),
                "wakeups": sum(w["wakeups"] for w in workers),
                "queue_wait_ns": sum(w["queue_wait_ns"] for w in workers),
                "queue_wait_max_ns": max(w["queue_wait_max_ns"] for w in workers),
                "workers": workers,
            })

    print("# Dispatcher handoff A/B — 4C, 8 workers, 4096 idle, 400k requests\n")
    print("| Mode | req/s | p50 µs | p95 µs | p99 µs | Tasks | Park waits | Wakeups | Task skew | Queue avg µs | Queue p50 µs | Queue p95 µs | Queue p99 µs | Queue max µs |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    medians = {}
    for mode in MODES:
        medians[mode] = {m: statistics.median(values[mode][m]) for m in METRICS if len(values[mode][m]) == 3}
        if len(details[mode]) != 3:
            failures.append(f"{mode}: expected 3 worker detail samples")
        if len(medians[mode]) == 4 and len(details[mode]) == 3:
            d = details[mode]
            qavg = statistics.median(x["queue_wait_ns"] / max(1, x["tasks"]) / 1000 for x in d)
            qmax = statistics.median(x["queue_wait_max_ns"] / 1000 for x in d)
            qtiles = [statistics.median(histogram_percentile(x["workers"], p) for x in d) for p in (.50, .95, .99)]
            m = medians[mode]
            print(f"| {mode} | {m['requests_per_second']:.1f} | {m['p50_us']:.1f} | {m['p95_us']:.1f} | {m['p99_us']:.1f} | {statistics.median(x['tasks'] for x in d):.0f} | {statistics.median(x['park_waits'] for x in d):.0f} | {statistics.median(x['wakeups'] for x in d):.0f} | {statistics.median(x['task_skew'] for x in d):.2f}x | {qavg:.2f} | {qtiles[0]:.2f} | {qtiles[1]:.2f} | {qtiles[2]:.2f} | {qmax:.1f} |")
    if failures:
        print("\n## Sample problems\n" + "\n".join(f"- {x}" for x in failures))
        return 1

    print("\n## Per-worker distribution (median across three runs)\n")
    for mode in MODES:
        print(f"### {mode}\n\n| Worker | Tasks | Park waits | Wakeups | Queue avg µs | Queue max µs |\n|---:|---:|---:|---:|---:|---:|")
        for worker in range(8):
            rows = [sample["workers"][worker] for sample in details[mode]]
            tasks = statistics.median(x["tasks"] for x in rows)
            park = statistics.median(x["park_waits"] for x in rows)
            wakes = statistics.median(x["wakeups"] for x in rows)
            avg = statistics.median(x["queue_wait_ns"] / max(1, x["tasks"]) / 1000 for x in rows)
            mx = statistics.median(x["queue_wait_max_ns"] / 1000 for x in rows)
            print(f"| {worker} | {tasks:.0f} | {park:.0f} | {wakes:.0f} | {avg:.2f} | {mx:.1f} |")
    print("\n## Relative change: per-worker FIFO vs shared FIFO")
    for metric in METRICS:
        delta = (medians["per-worker-fifo"][metric] / medians["shared-fifo"][metric] - 1) * 100
        print(f"- {metric}: {delta:+.2f}%")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
