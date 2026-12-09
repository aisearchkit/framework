#!/usr/bin/env python3
"""Enforce complete Standard/Reactor transport parity with explicit diagnostics."""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

EXPECTED_COUNTS = (512, 1024, 4096)
EXPECTED_RUNS = 3
THROUGHPUT_FLOOR = 0.97
LATENCY_CEILING = 1.05
UPLOAD_THROUGHPUT_FLOOR = 0.95
UPLOAD_LATENCY_CEILING = 1.05


def fail(message: str, failures: list[str]) -> None:
    print(f"  FAIL {message}")
    failures.append(message)


def ratio(numerator: float, denominator: float, label: str, failures: list[str]) -> float | None:
    if not math.isfinite(numerator) or not math.isfinite(denominator) or numerator < 0 or denominator <= 0:
        fail(f"invalid metric {label}: numerator={numerator!r}, denominator={denominator!r}", failures)
        return None
    return numerator / denominator


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: check-transport-performance.py snapshot.json", file=sys.stderr)
        return 2
    path = Path(sys.argv[1])
    if not path.is_file():
        print(f"Transport performance acceptance FAILED: snapshot missing: {path}")
        return 1
    try:
        snapshot = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"Transport performance acceptance FAILED: cannot read snapshot: {exc}")
        return 1

    if not isinstance(snapshot, dict):
        print("Transport performance acceptance FAILED: snapshot root must be a JSON object")
        return 1

    failures: list[str] = []
    if snapshot.get("complete") is not True:
        fail("benchmark matrix is incomplete; missing or partial scenarios cannot pass", failures)

    counts = snapshot.get("connection_counts")
    if not isinstance(counts, list) or tuple(counts) != EXPECTED_COUNTS:
        fail(f"expected connection matrix {list(EXPECTED_COUNTS)}, got {counts!r}", failures)
        counts = counts if isinstance(counts, list) else []

    results = snapshot.get("results")
    if not isinstance(results, dict):
        fail("snapshot results object is missing or invalid", failures)
        results = {}

    metrics = (
        ("throughput", "rps", THROUGHPUT_FLOOR, "min"),
        ("p95", "p95_us", LATENCY_CEILING, "max"),
        ("p99", "p99_us", LATENCY_CEILING, "max"),
        ("buffered-upload throughput", "buffered_upload_rps", UPLOAD_THROUGHPUT_FLOOR, "min"),
        ("buffered-upload p95", "buffered_upload_p95_us", UPLOAD_LATENCY_CEILING, "max"),
        ("buffered-upload p99", "buffered_upload_p99_us", UPLOAD_LATENCY_CEILING, "max"),
        ("HeapAlloc", "heap_mib", 1.0, "max"),
        ("RSS", "rss_mib", 1.0, "max"),
        ("idle goroutines", "goroutines", 1.0, "max"),
    )

    for count in EXPECTED_COUNTS:
        pair = results.get(str(count))
        print(f"{count} idle connections:")
        if not isinstance(pair, dict):
            fail(f"{count} connections: scenario result missing", failures)
            continue
        standard, reactor = pair.get("standard"), pair.get("reactor")
        if not isinstance(standard, dict) or not isinstance(reactor, dict):
            fail(f"{count} connections: Standard/Reactor result missing", failures)
            continue

        incomplete = False
        for backend, result in (("Standard", standard), ("Reactor", reactor)):
            run_count = result.get("run_count")
            if run_count != EXPECTED_RUNS:
                fail(f"{count} connections: {backend} samples {run_count!r}/{EXPECTED_RUNS}", failures)
                incomplete = True
        if incomplete:
            continue

        for name, key, limit, direction in metrics:
            standard_value, reactor_value = standard.get(key), reactor.get(key)
            if not isinstance(standard_value, (int, float)) or not isinstance(reactor_value, (int, float)):
                fail(f"{count} connections: missing/non-numeric metric {name}", failures)
                continue
            value_ratio = ratio(float(reactor_value), float(standard_value), f"{name} at {count}", failures)
            if value_ratio is None:
                continue
            passed = value_ratio >= limit if direction == "min" else value_ratio <= limit
            print(f"  {'PASS' if passed else 'FAIL'} {name}: Reactor/Standard={value_ratio:.3f}")
            if not passed:
                failures.append(f"{count} connections: {name} (ratio={value_ratio:.3f}, limit={'≥' if direction == 'min' else '≤'}{limit:.3f})")

        standard_errors, reactor_errors = standard.get("errors"), reactor.get("errors")
        if standard_errors != 0 or reactor_errors != 0:
            fail(f"{count} connections: request errors Standard={standard_errors!r} Reactor={reactor_errors!r}", failures)
        else:
            print("  PASS errors: 0")

    if failures:
        print("\nTransport performance acceptance FAILED:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("\nTransport performance acceptance PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
