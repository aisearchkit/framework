#!/usr/bin/env python3
"""Compare isolated Standard and Reactor transport stress reports."""

import json
import statistics
import sys
from pathlib import Path


def load(path: Path) -> dict:
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def median(values):
    values = [value for value in values if value is not None]
    return statistics.median(values) if values else None


def fmt(value, suffix=""):
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:,.2f}{suffix}"
    return f"{value:,}{suffix}"


def delta(standard, reactor):
    if standard in (None, 0) or reactor is None:
        return "n/a"
    return f"{(reactor / standard - 1) * 100:+.1f}%"


def index_reports(data):
    indexed = {}
    for report in data["runs"]:
        for sample in report.get("idle_snapshots", []):
            indexed.setdefault(sample["connections"], []).append((report, sample))
    return indexed


def aggregate(entries):
    return {
        "goroutines": median([sample.get("goroutine_delta") for _, sample in entries]),
        "heap_mib": median([sample.get("heap_delta_bytes", 0) / (1 << 20) for _, sample in entries]),
        "rss_mib": median([sample.get("rss_delta_bytes", 0) / (1 << 20) for _, sample in entries]),
        "rps": median([report.get("latency", {}).get("requests_per_second") for report, _ in entries]),
        "p50": median([report.get("latency", {}).get("p50_us") for report, _ in entries]),
        "p95": median([report.get("latency", {}).get("p95_us") for report, _ in entries]),
        "p99": median([report.get("latency", {}).get("p99_us") for report, _ in entries]),
        "errors": sum(
            report.get("latency", {}).get("errors", 0)
            + report.get("concurrent_streaming_upload", {}).get("errors", 0)
            for report, _ in entries
        ),
    }


def main():
    if len(sys.argv) != 4:
        raise SystemExit("usage: compare-transport-results.py standard.json reactor.json output.md")
    standard = index_reports(load(Path(sys.argv[1])))
    reactor = index_reports(load(Path(sys.argv[2])))
    lines = [
        "# Daily HTTP transport performance comparison",
        "",
        "Each value is the median of independent Standard/Reactor OS-process runs. RSS and heap include both server and load generator. Shared GitHub-hosted runner results are observational; do not treat small changes as deterministic regressions.",
        "",
        "| Idle connections | Metric | Standard | Reactor | Reactor vs Standard |",
        "|---:|---|---:|---:|---:|",
    ]
    for count in sorted(set(standard) & set(reactor)):
        s, r = aggregate(standard[count]), aggregate(reactor[count])
        rows = [
            ("Goroutine delta", "goroutines", ""),
            ("Heap delta", "heap_mib", " MiB"),
            ("RSS delta", "rss_mib", " MiB"),
            ("Throughput", "rps", " req/s"),
            ("p50", "p50", " us"),
            ("p95", "p95", " us"),
            ("p99", "p99", " us"),
        ]
        for label, key, suffix in rows:
            lines.append(
                f"| {count:,} | {label} | {fmt(s[key], suffix)} | "
                f"{fmt(r[key], suffix)} | {delta(s[key], r[key])} |"
            )
        lines.append(f"| {count:,} | Request/upload errors | {s['errors']} | {r['errors']} | — |")
    lines.extend([
        "",
        "## Interpretation",
        "",
        "- Positive throughput delta is an improvement; negative latency/resource deltas are improvements.",
        "- Streaming upload, TLS, and other fallback workloads are not evidence of native Reactor performance when they use Standard fallback.",
        "- Compare trends across multiple daily runs and inspect the raw JSON artifacts before attributing small differences to code changes.",
        "",
    ])
    output = "\n".join(lines)
    Path(sys.argv[3]).write_text(output, encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
