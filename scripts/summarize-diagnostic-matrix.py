#!/usr/bin/env python3
"""Summarize the four untraced Standard/Reactor diagnostic control samples."""
from __future__ import annotations

import json
import pathlib
import re
import subprocess
import sys

root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "artifacts/transport-diagnostics")
rows = []
for backend in ("standard", "reactor"):
    for stats in (0, 1):
        prefix = root / f"{backend}-stats-{stats}"
        result = json.loads(prefix.with_suffix(".benchmark.json").read_text())
        profile = subprocess.check_output(
            ["go", "tool", "pprof", "-top", "-nodecount=1", str(root / "transportprofile"), str(prefix) + ".cpu.pprof"],
            text=True,
        )
        match = re.search(r"Total samples = ([0-9.]+)([a-zµ]+)", profile)
        if not match:
            raise SystemExit(f"cannot parse CPU samples from {prefix}.cpu.pprof")
        scale = {"s": 1.0, "ms": 1e-3, "us": 1e-6, "µs": 1e-6, "ns": 1e-9}[match.group(2)]
        cpu_seconds = float(match.group(1)) * scale
        requests = int(result["requests"])
        rows.append((backend, stats, requests, float(result["requests_per_second"]), cpu_seconds, cpu_seconds / max(requests, 1) * 1e6))

lines = [
    "# Standard/Reactor diagnostic overhead (untraced samples)",
    "",
    "These are single diagnostic samples, not performance-gate results. Compare repeated hosted runs before drawing conclusions.",
    "",
    "| Backend | Stats | Requests | RPS | CPU samples (s) | CPU samples / request (µs) |",
    "|---|---:|---:|---:|---:|---:|",
]
for backend, stats, requests, rps, cpu, per_request in rows:
    lines.append(f"| {backend} | {stats} | {requests} | {rps:.1f} | {cpu:.4f} | {per_request:.3f} |")

by_key = {(backend, stats): row for row in rows for backend, stats in [(row[0], row[1])]}
for backend in ("standard", "reactor"):
    off, on = by_key[(backend, 0)], by_key[(backend, 1)]
    rps_delta = (on[3] / off[3] - 1) * 100 if off[3] else 0
    cpu_delta = (on[5] / off[5] - 1) * 100 if off[5] else 0
    lines += ["", f"{backend} stats=1 vs stats=0: RPS {rps_delta:+.2f}%; CPU samples/request {cpu_delta:+.2f}%."]

(root / "comparison.md").write_text("\n".join(lines) + "\n")
print("\n".join(lines))
