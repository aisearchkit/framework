#!/usr/bin/env python3
"""Aggregate and gate transport performance on small and standard GH runners."""
from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

PROFILES = ("small-1cpu", "standard-4cpu")
SCENARIOS = ("small-request", "upload-64k")
COUNTS_DEFAULT = (512, 1024, 4096)


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc


def read_kv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key] = value
    return values


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("artifact_root", type=Path)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--expected-counts", default="512,1024,4096")
    args = parser.parse_args()
    counts = tuple(int(v) for v in args.expected_counts.split(",") if v)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    failures: list[str] = []
    snapshot = {
        "profiles": {},
        "expected_profiles": list(PROFILES),
        "expected_scenarios": list(SCENARIOS),
        "expected_connection_counts": list(counts),
        "complete": False,
    }
    lines = [
        "# Cross-hardware HTTP transport performance",
        "",
        "Acceptance requires Reactor throughput to be no worse than Standard and both p95/p99 latencies to be no higher, for every workload and idle-connection count on both runner sizes.",
        "",
        "| Runner | Workload | Idle connections | Reactor/Standard throughput | p95 latency | p99 latency | Errors |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]

    for profile in PROFILES:
        snapshot["profiles"][profile] = {"runner": {}, "scenarios": {}}
        for scenario in SCENARIOS:
            artifact = args.artifact_root / f"transport-capacity-{profile}-{scenario}"
            summary_path = artifact / "summary.json"
            environment = read_kv(artifact / "environment.txt")
            runner = read_json(artifact / "runner-capacity.json") if (artifact / "runner-capacity.json").is_file() else {}
            profile_entry = snapshot["profiles"][profile]
            runner_metadata = {
                "nproc": int(runner.get("available_cpus", 0) or 0),
                "affinity_cpus": runner.get("affinity_cpus"),
                "cpuset_cpus": runner.get("cpuset_cpus"),
                "cpu_quota": runner.get("cpu_quota"),
                "cpu_period": runner.get("cpu_period"),
                "memory_total_bytes": runner.get("memory_total_bytes"),
                "cpu_model": runner.get("cpu_model", "unknown"),
                "memory_limit_bytes": runner.get("memory_limit_bytes"),
                "kernel": runner.get("kernel", "unknown"),
            }
            profile_entry["runner"][scenario] = runner_metadata
            expected_cpu = 1 if profile == "small-1cpu" else 4
            actual_cpu = runner_metadata["nproc"]
            if actual_cpu != expected_cpu:
                message = f"{profile}: expected {expected_cpu} available CPUs, runner reports {actual_cpu}"
                if message not in failures:
                    failures.append(message)

            if not summary_path.is_file():
                failures.append(f"missing artifact: {profile}/{scenario}/summary.json")
                profile_entry["scenarios"][scenario] = {"complete": False, "results": {}}
                continue
            try:
                summary = read_json(summary_path)
            except ValueError as exc:
                failures.append(str(exc))
                profile_entry["scenarios"][scenario] = {"complete": False, "results": {}}
                continue

            scenario_complete = summary.get("scenario") == scenario
            scenario_complete &= tuple(summary.get("connection_counts", [])) == counts
            scenario_complete &= summary.get("runs") == 3
            scenario_complete &= summary.get("gomaxprocs") == actual_cpu
            expected_poller = scenario == "upload-64k"
            scenario_complete &= summary.get("epoll_worker_poller") is expected_poller
            scenario_complete &= summary.get("epoll_worker_io") is expected_poller
            scenario_results = summary.get("results", {})
            profile_entry["scenarios"][scenario] = {
                "runner": runner_metadata,
                "complete": bool(scenario_complete),
                "metric": summary.get("metric"),
                "gomaxprocs": int(summary.get("gomaxprocs", environment.get("gomaxprocs", "0")) or 0),
                "epoll_workers": summary.get("epoll_workers"),
                "epoll_worker_io": summary.get("epoll_worker_io"),
                "epoll_worker_poller": summary.get("epoll_worker_poller"),
                "worker_policy": environment.get("reactor_workers", "unknown"),
                "results": scenario_results,
            }
            if not scenario_complete:
                failures.append(f"{profile}/{scenario}: incomplete or mismatched scenario metadata")

            for count in counts:
                pair = scenario_results.get(str(count), {})
                standard = pair.get("standard", {})
                reactor = pair.get("reactor", {})
                if standard.get("run_count") != 3 or reactor.get("run_count") != 3:
                    failures.append(f"{profile}/{scenario}/{count}: expected three paired runs per backend")
                    continue
                if standard.get("errors") != 0 or reactor.get("errors") != 0:
                    failures.append(f"{profile}/{scenario}/{count}: request errors Standard={standard.get('errors')} Reactor={reactor.get('errors')}")
                metrics = {}
                for key in ("rps", "p95_us", "p99_us"):
                    sv, rv = standard.get(key), reactor.get(key)
                    if not isinstance(sv, (int, float)) or not isinstance(rv, (int, float)) or not math.isfinite(sv) or not math.isfinite(rv) or sv <= 0 or rv < 0:
                        failures.append(f"{profile}/{scenario}/{count}: invalid {key} Standard={sv!r} Reactor={rv!r}")
                        metrics[key] = None
                    else:
                        metrics[key] = rv / sv
                rps, p95, p99 = metrics["rps"], metrics["p95_us"], metrics["p99_us"]
                if rps is not None and rps < 1.0:
                    failures.append(f"{profile}/{scenario}/{count}: Reactor throughput below Standard ({rps:.3f}x)")
                if p95 is not None and p95 > 1.0:
                    failures.append(f"{profile}/{scenario}/{count}: Reactor p95 above Standard ({p95:.3f}x)")
                if p99 is not None and p99 > 1.0:
                    failures.append(f"{profile}/{scenario}/{count}: Reactor p99 above Standard ({p99:.3f}x)")
                def fmt(value):
                    return "n/a" if value is None else f"{value:.3f}x"
                lines.append(f"| {profile} | {scenario} | {count} | {fmt(rps)} | {fmt(p95)} | {fmt(p99)} | {standard.get('errors', 'n/a')}/{reactor.get('errors', 'n/a')} |")

    snapshot["complete"] = not any(
        not snapshot["profiles"].get(profile, {}).get("scenarios", {}).get(scenario, {}).get("complete", False)
        for profile in PROFILES for scenario in SCENARIOS
    )
    snapshot["accepted"] = snapshot["complete"] and not failures
    snapshot["failures"] = failures
    (args.output_dir / "snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    if failures:
        lines += ["", "## Acceptance: FAILED", ""] + [f"- {failure}" for failure in failures]
    else:
        lines += ["", "## Acceptance: PASSED", "", "Reactor met or exceeded Standard throughput and p95/p99 latency for every workload, idle-connection count, and runner profile."]
    (args.output_dir / "comparison.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    if failures:
        print("\nCross-hardware transport acceptance FAILED", file=sys.stderr)
        return 1
    print("\nCross-hardware transport acceptance PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
