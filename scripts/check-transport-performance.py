#!/usr/bin/env python3
"""Fail CI when the native Reactor misses the agreed Standard parity gate."""
from __future__ import annotations
import json
import sys
from pathlib import Path

snapshot = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
failures: list[str] = []
if not snapshot.get("complete", True):
    failures.append("benchmark matrix is incomplete; missing or partial scenario results cannot pass")

# Allow small hosted-runner noise, but not material regressions.
THROUGHPUT_FLOOR = 0.97
LATENCY_CEILING = 1.05
UPLOAD_THROUGHPUT_FLOOR = 0.95
UPLOAD_LATENCY_CEILING = 1.05

for count in snapshot["connection_counts"]:
    pair = snapshot["results"][str(count)]
    standard, reactor = pair["standard"], pair["reactor"]
    if standard.get("run_count", 0) != 3 or reactor.get("run_count", 0) != 3:
        print(f"  FAIL incomplete samples: Standard={standard.get('run_count', 0)}/3 Reactor={reactor.get('run_count', 0)}/3")
        continue
    checks = [
        ("throughput", reactor["rps"] >= standard["rps"] * THROUGHPUT_FLOOR,
         reactor["rps"] / standard["rps"]),
        ("p95", reactor["p95_us"] <= standard["p95_us"] * LATENCY_CEILING,
         reactor["p95_us"] / standard["p95_us"]),
        ("p99", reactor["p99_us"] <= standard["p99_us"] * LATENCY_CEILING,
         reactor["p99_us"] / standard["p99_us"]),
        ("buffered-upload throughput",
         reactor["buffered_upload_rps"] >= standard["buffered_upload_rps"] * UPLOAD_THROUGHPUT_FLOOR,
         reactor["buffered_upload_rps"] / standard["buffered_upload_rps"]),
        ("buffered-upload p95",
         reactor["buffered_upload_p95_us"] <= standard["buffered_upload_p95_us"] * UPLOAD_LATENCY_CEILING,
         reactor["buffered_upload_p95_us"] / standard["buffered_upload_p95_us"]),
        ("buffered-upload p99",
         reactor["buffered_upload_p99_us"] <= standard["buffered_upload_p99_us"] * UPLOAD_LATENCY_CEILING,
         reactor["buffered_upload_p99_us"] / standard["buffered_upload_p99_us"]),
        ("HeapAlloc", reactor["heap_mib"] <= standard["heap_mib"],
         reactor["heap_mib"] / standard["heap_mib"]),
        ("RSS", reactor["rss_mib"] <= standard["rss_mib"],
         reactor["rss_mib"] / standard["rss_mib"]),
        ("idle goroutines", reactor["goroutines"] <= standard["goroutines"],
         reactor["goroutines"] / standard["goroutines"]),
    ]
    print(f"{count} idle connections:")
    for name, passed, ratio in checks:
        print(f"  {'PASS' if passed else 'FAIL'} {name}: Reactor/Standard={ratio:.3f}")
        if not passed:
            failures.append(f"{count} connections: {name}")
    if standard["errors"] or reactor["errors"]:
        failures.append(f"{count} connections: request errors Standard={standard['errors']} Reactor={reactor['errors']}")
        print(f"  FAIL errors: Standard={standard['errors']} Reactor={reactor['errors']}")
    else:
        print("  PASS errors: 0")

if failures:
    print("\nTransport performance acceptance FAILED:")
    for failure in failures:
        print(f"  - {failure}")
    raise SystemExit(1)
print("\nTransport performance acceptance PASSED")
