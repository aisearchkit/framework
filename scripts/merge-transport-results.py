#!/usr/bin/env python3
"""Merge independent per-connection GitHub Actions benchmark artifacts."""
from __future__ import annotations
import argparse
import json
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("artifact_root", type=Path)
    parser.add_argument("output_dir", type=Path)
    parser.add_argument("--expected-counts", default="512,1024,4096")
    args = parser.parse_args()
    expected = [int(value) for value in args.expected_counts.split(",") if value]
    args.output_dir.mkdir(parents=True, exist_ok=True)
    merged = {backend: {"backend": backend, "runs": []} for backend in ("standard", "reactor")}
    status = {"expected_connection_counts": expected, "scenarios": []}
    failures = []

    for count in expected:
        artifact = args.artifact_root / f"transport-performance-{count}"
        scenario = {"connections": count, "artifact_found": artifact.is_dir(), "backends": {}}
        for backend in ("standard", "reactor"):
            path = artifact / f"{backend}.json"
            runs = []
            if path.is_file():
                try:
                    payload = json.loads(path.read_text(encoding="utf-8"))
                    runs = payload.get("runs", [])
                except (OSError, json.JSONDecodeError) as exc:
                    failures.append(f"{count}: invalid {backend}.json: {exc}")
            if not runs and artifact.is_dir():
                # The stress wrapper may stop on a failed pair before writing
                # its backend aggregate. Preserve any completed OS-process
                # samples so the HTML can show partial evidence, not just a
                # generic missing-artifact message.
                for raw_path in sorted(artifact.glob(f"{backend}-{count}-run*.json")):
                    try:
                        runs.append(json.loads(raw_path.read_text(encoding="utf-8")))
                    except (OSError, json.JSONDecodeError) as exc:
                        failures.append(f"{count}: invalid {raw_path.name}: {exc}")
            scenario["backends"][backend] = {"runs": len(runs), "complete": len(runs) == 3}
            merged[backend]["runs"].extend(runs)
            if len(runs) != 3:
                failures.append(f"{count}: expected 3 {backend} runs, found {len(runs)}")
        status["scenarios"].append(scenario)

    for backend, payload in merged.items():
        (args.output_dir / f"{backend}.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    status["complete"] = not failures
    status["failures"] = failures
    (args.output_dir / "matrix-status.json").write_text(json.dumps(status, indent=2) + "\n", encoding="utf-8")

    print("## Parallel benchmark aggregation")
    for scenario in status["scenarios"]:
        count = scenario["connections"]
        states = ", ".join(f"{name}: {data['runs']}/3" for name, data in scenario["backends"].items())
        print(f"- {count} connections — {states}")
    if failures:
        print("\nIncomplete benchmark matrix:")
        for failure in failures:
            print(f"- {failure}")
        return 1
    print("\nAll three connection scenarios contain three independent Standard/Reactor pairs.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
