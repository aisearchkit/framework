#!/usr/bin/env python3
"""Create Markdown, JSON and a downloadable self-contained SVG performance report."""

import argparse
import html
import json
import statistics
from datetime import datetime, timezone
from pathlib import Path

METRICS = {
    "rps": ("Throughput", "req/s", True),
    "p50_us": ("p50 latency", "µs", False),
    "p95_us": ("p95 latency", "µs", False),
    "p99_us": ("p99 latency", "µs", False),
    "heap_mib": ("HeapAlloc delta", "MiB", False),
    "rss_mib": ("RSS delta", "MiB", False),
    "goroutines": ("Goroutine delta", "count", False),
}


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def load_backend(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def aggregate(data, count):
    runs = [run for run in data["runs"] if any(s.get("connections") == count for s in run.get("idle_snapshots", []))]
    snapshots = [next(s for s in run["idle_snapshots"] if s.get("connections") == count) for run in runs]
    if not runs:
        return {key: None for key in ("rps", "p50_us", "p95_us", "p99_us", "heap_mib", "rss_mib", "goroutines", "buffered_upload_rps", "buffered_upload_p95_us", "buffered_upload_p99_us", "errors")} | {"run_count": 0}
    return {
        "rps": median([r.get("latency", {}).get("requests_per_second") for r in runs]),
        "p50_us": median([r.get("latency", {}).get("p50_us") for r in runs]),
        "p95_us": median([r.get("latency", {}).get("p95_us") for r in runs]),
        "p99_us": median([r.get("latency", {}).get("p99_us") for r in runs]),
        "heap_mib": median([s.get("heap_delta_bytes", 0) / (1 << 20) for s in snapshots]),
        "rss_mib": median([s.get("rss_delta_bytes", 0) / (1 << 20) for s in snapshots]),
        "goroutines": median([s.get("goroutine_delta") for s in snapshots]),
        "buffered_upload_rps": median([r.get("buffered_upload", {}).get("requests_per_second") for r in runs]),
        "buffered_upload_p95_us": median([r.get("buffered_upload", {}).get("p95_us") for r in runs]),
        "buffered_upload_p99_us": median([r.get("buffered_upload", {}).get("p99_us") for r in runs]),
        "errors": sum(r.get("latency", {}).get("errors", 0) + r.get("concurrent_streaming_upload", {}).get("errors", 0) + r.get("buffered_upload", {}).get("errors", 0) for r in runs),
        "run_count": len(runs),
    }


def build_snapshot(standard_path, reactor_path, commit, run_url, expected_counts=None):
    standard, reactor = load_backend(standard_path), load_backend(reactor_path)
    s_counts = {s["connections"] for r in standard["runs"] for s in r.get("idle_snapshots", [])}
    r_counts = {s["connections"] for r in reactor["runs"] for s in r.get("idle_snapshots", [])}
    observed_counts = s_counts | r_counts
    counts = sorted(set(expected_counts or observed_counts) | observed_counts)
    standard_upload_size = next((run.get("upload_size_bytes", 0) for run in standard["runs"] if run.get("upload_size_bytes")), 0)
    reactor_upload_size = next((run.get("upload_size_bytes", 0) for run in reactor["runs"] if run.get("upload_size_bytes")), 0)
    if standard_upload_size and reactor_upload_size and standard_upload_size != reactor_upload_size:
        raise ValueError(f"upload size mismatch: Standard={standard_upload_size}, Reactor={reactor_upload_size}")
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "upload_size_bytes": standard_upload_size or reactor_upload_size,
        "epoll_workers": next((run.get("epoll_workers", 0) for run in reactor["runs"] if run.get("epoll_workers")), 0),
        "gomaxprocs": next((run.get("gomaxprocs", 0) for run in reactor["runs"] if run.get("gomaxprocs")), 0),
        "commit": commit,
        "run_url": run_url,
        "connection_counts": counts,
        "expected_connection_counts": sorted(set(expected_counts or counts)),
        "complete": all(
            len([r for r in standard["runs"] if any(x.get("connections") == c for x in r.get("idle_snapshots", []))]) == 3
            and len([r for r in reactor["runs"] if any(x.get("connections") == c for x in r.get("idle_snapshots", []))]) == 3
            for c in (expected_counts or counts)
        ),
        "results": {str(c): {"standard": aggregate(standard, c), "reactor": aggregate(reactor, c)} for c in counts},
    }


def fmt(value, unit=""):
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:,.2f}{(' ' + unit) if unit else ''}"
    return f"{value:,}{(' ' + unit) if unit else ''}"


def pct(a, b):
    if a in (None, 0) or b is None:
        return "n/a"
    return f"{(b / a - 1) * 100:+.1f}%"


def upload_label(snapshot):
    size = snapshot.get("upload_size_bytes", 0)
    if size and size % (1 << 10) == 0:
        return f"{size // (1 << 10)} KiB buffered upload"
    return f"{fmt(size, 'bytes')} buffered upload" if size else "Buffered upload"


def make_markdown(snapshot):
    upload_name = upload_label(snapshot)
    lines = [
        "# HTTP transport performance comparison", "",
        f"Sample: {snapshot['timestamp']} · commit `{snapshot['commit']}` · GOMAXPROCS={snapshot.get('gomaxprocs', 0)} · Reactor workers={snapshot.get('epoll_workers', 0)}", "",
        f"Matrix completeness: {'COMPLETE' if snapshot.get('complete') else 'INCOMPLETE'} · expected scenarios: {', '.join(map(str, snapshot.get('expected_connection_counts', [])))}", "",
        "Medians of independent Standard/Reactor OS-process runs. Hosted-runner results are observational; inspect repeated trends before treating small differences as regressions.", "",
        "| Idle connections | Metric | Standard | Reactor | Reactor vs Standard |", "|---:|---|---:|---:|---:|",
    ]
    for count in snapshot["connection_counts"]:
        pair = snapshot["results"][str(count)]
        for key, (label, unit, _) in METRICS.items():
            a, b = pair["standard"].get(key), pair["reactor"].get(key)
            lines.append(f"| {count:,} | {label} | {fmt(a, unit)} | {fmt(b, unit)} | {pct(a, b)} |")
        for key, suffix, unit in (("buffered_upload_rps", "throughput", "req/s"), ("buffered_upload_p95_us", "p95", "µs"), ("buffered_upload_p99_us", "p99", "µs")):
            a, b = pair["standard"].get(key), pair["reactor"].get(key)
            lines.append(f"| {count:,} | {upload_name} {suffix} | {fmt(a, unit)} | {fmt(b, unit)} | {pct(a, b)} |")
        lines.append(f"| {count:,} | Samples (of 3) | {pair['standard'].get('run_count', 0)} | {pair['reactor'].get('run_count', 0)} | — |")
        lines.append(f"| {count:,} | Errors | {fmt(pair['standard'].get('errors'))} | {fmt(pair['reactor'].get('errors'))} | — |")
    lines += ["", "Higher throughput and lower latency/resource usage are better. Streaming-upload and TLS fallback paths must not be interpreted as native Reactor measurements.", ""]
    return "\n".join(lines)


def chart_svg(snapshot, metric):
    title, unit, _ = METRICS[metric]
    counts = snapshot["connection_counts"]
    width, height = 760, 290
    left, right, top, bottom = 86, 26, 38, 58
    plot_w, plot_h = width - left - right, height - top - bottom
    series = {name: [(c, snapshot["results"][str(c)][name].get(metric)) for c in counts] for name in ("standard", "reactor")}
    values = [float(v) for points in series.values() for _, v in points if v is not None]
    if not values:
        return f'<section class="chart"><h3>{html.escape(title)}</h3><p>No data</p></section>'
    low, high = min(values), max(values)
    pad = (high - low) * .14 if high != low else max(abs(high) * .14, 1)
    low, high = low - pad, high + pad
    x = {c: left + i * plot_w / max(len(counts) - 1, 1) for i, c in enumerate(counts)}
    y = lambda v: top + (high - v) * plot_h / (high - low)
    parts = [f'<section class="chart"><h3>{html.escape(title)} <small>({html.escape(unit)})</small></h3>', f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{html.escape(title)} compared across idle connection counts">']
    for i in range(5):
        value = low + (high - low) * i / 4
        yy = y(value)
        parts.append(f'<line class="grid" x1="{left}" y1="{yy:.1f}" x2="{width-right}" y2="{yy:.1f}"/><text x="{left-10}" y="{yy+4:.1f}" text-anchor="end">{value:.1f}</text>')
    for count, xx in x.items():
        parts.append(f'<text x="{xx:.1f}" y="{height-22}" text-anchor="middle">{count:,}</text>')
    for name, css in (("standard", "standard"), ("reactor", "reactor")):
        points = [(c, float(v)) for c, v in series[name] if v is not None]
        if points:
            poly = " ".join(f'{x[c]:.1f},{y(v):.1f}' for c, v in points)
            parts.append(f'<polyline class="{css}" points="{poly}"/>')
            for count, value in points:
                parts.append(f'<circle class="{css}-dot" cx="{x[count]:.1f}" cy="{y(value):.1f}" r="5"><title>{name.title()} · {count:,} idle connections · {value:.2f} {unit}</title></circle>')
    parts.append('</svg><div class="legend"><span class="standard-key">Standard</span><span class="reactor-key">Reactor</span></div></section>')
    return "".join(parts)


def make_html(snapshot, history):
    charts = ''.join(chart_svg(snapshot, key) for key in METRICS)
    upload_name = html.escape(upload_label(snapshot))
    rows = []
    for count in snapshot["connection_counts"]:
        pair = snapshot["results"][str(count)]
        s, r = pair["standard"], pair["reactor"]
        rows.append(f'<tr><td>{count:,}</td><td>{fmt(s.get("rps"))}</td><td>{fmt(r.get("rps"))}</td><td>{pct(s.get("rps"), r.get("rps"))}</td><td>{fmt(s.get("p95_us"), "µs")}</td><td>{fmt(r.get("p95_us"), "µs")}</td><td>{fmt(s.get("p99_us"), "µs")}</td><td>{fmt(r.get("p99_us"), "µs")}</td><td>{fmt(s.get("buffered_upload_rps"))}</td><td>{fmt(r.get("buffered_upload_rps"))}</td><td>{s.get("run_count", 0)}/3 · {r.get("run_count", 0)}/3</td><td>{fmt(s.get("errors"))}/{fmt(r.get("errors"))}</td></tr>')
    hist_rows = ''.join(f'<tr><td>{html.escape(item.get("timestamp", "")[:19].replace("T", " "))}</td><td><code>{html.escape(item.get("commit", "")[:12])}</code></td><td>{html.escape(item.get("run_url", ""))}</td></tr>' for item in reversed(history))
    embedded = json.dumps({"latest": snapshot, "history": history}, ensure_ascii=False).replace("</", "<\\/")
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>HTTP transport performance</title><style>
:root{{color-scheme:light dark;font:14px/1.5 system-ui,sans-serif}}body{{max-width:1240px;margin:30px auto;padding:0 18px}}h1{{margin-bottom:2px}}small,.muted{{color:GrayText}}.note{{padding:12px;border-left:3px solid #888;background:#8881;margin:18px 0}}.charts{{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:14px}}.chart{{border:1px solid #8886;border-radius:10px;padding:12px;min-width:0}}.chart h3{{margin:0 0 8px;font-size:15px}}svg{{width:100%;height:auto}}svg text{{font:11px system-ui;fill:currentColor}}.grid{{stroke:currentColor;opacity:.16;stroke-dasharray:3 4}}polyline{{fill:none;stroke-width:2.8;stroke-linecap:round;stroke-linejoin:round}}.standard{{stroke:#3987d6}}.reactor{{stroke:#e18a35}}.standard-dot{{fill:#3987d6}}.reactor-dot{{fill:#e18a35}}.legend{{display:flex;gap:20px;margin-left:10%;font-size:12px}}.standard-key:before,.reactor-key:before{{content:"";display:inline-block;width:18px;height:3px;vertical-align:middle;margin-right:6px}}.standard-key:before{{background:#3987d6}}.reactor-key:before{{background:#e18a35}}table{{border-collapse:collapse;width:100%;margin:12px 0}}th,td{{padding:8px;border-bottom:1px solid #8885;text-align:right;white-space:nowrap}}th:first-child,td:first-child{{text-align:left}}code{{font-size:12px}}@media(max-width:500px){{.charts{{grid-template-columns:1fr}}body{{padding:0 10px}}}}</style></head><body>
<h1>HTTP transport performance</h1><p class="muted">{html.escape(snapshot['timestamp'])} · commit <code>{html.escape(snapshot['commit'][:12])}</code> · {len(history)} historical runs available</p>
<p><a href="../transport-profiles/flamegraphs.html">Open all CPU / heap / block / mutex flame graphs ↗</a></p>
<p class="note"><strong>Matrix status: {'COMPLETE' if snapshot.get('complete') else 'INCOMPLETE — performance gate cannot pass'}.</strong> Each plotted point is the median of independent process runs. X-axis: idle connections. Higher throughput and lower latency/memory are better. GitHub-hosted runner variance means small differences are observational, not a hard regression verdict.</p>
<div class="charts">{charts}</div><h2>Exact values</h2><div style="overflow-x:auto"><table><thead><tr><th>Idle connections</th><th>Standard req/s</th><th>Reactor req/s</th><th>RPS delta</th><th>Standard p95</th><th>Reactor p95</th><th>Standard p99</th><th>Reactor p99</th><th>{upload_name} Standard RPS</th><th>{upload_name} Reactor RPS</th><th>Samples S/R</th><th>Errors S/R</th></tr></thead><tbody>{''.join(rows)}</tbody></table></div>
<h2>Run history</h2><div style="overflow-x:auto"><table><thead><tr><th>Timestamp</th><th>Commit</th><th>Run</th></tr></thead><tbody>{hist_rows}</tbody></table></div>
<p class="muted">Self-contained HTML with inline SVG and embedded JSON; no external JS, fonts, CDN or chart service. The artifact also includes raw JSON, Markdown, and a separate <a href="../transport-profiles/flamegraphs.html">single-file flame graph report</a> embedding every generated SVG.</p><script type="application/json" id="benchmark-data">{embedded}</script></body></html>'''


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("standard_json", type=Path)
    parser.add_argument("reactor_json", type=Path)
    parser.add_argument("markdown_output", type=Path)
    parser.add_argument("--history-dir", type=Path)
    parser.add_argument("--commit", default="unknown")
    parser.add_argument("--run-url", default="")
    parser.add_argument("--expected-counts", default="")
    args = parser.parse_args()
    expected = [int(value) for value in args.expected_counts.split(",") if value] or None
    snapshot = build_snapshot(args.standard_json, args.reactor_json, args.commit, args.run_url, expected)
    history = []
    if args.history_dir and args.history_dir.exists():
        for path in sorted(args.history_dir.glob("*.json")):
            try:
                item = json.loads(path.read_text(encoding="utf-8"))
                if "results" in item and "timestamp" in item and item.get("run_url") != args.run_url:
                    history.append(item)
            except (OSError, json.JSONDecodeError):
                continue
    history = sorted(history + [snapshot], key=lambda item: item["timestamp"])
    args.markdown_output.parent.mkdir(parents=True, exist_ok=True)
    args.markdown_output.write_text(make_markdown(snapshot), encoding="utf-8")
    args.markdown_output.with_name("index.html").write_text(make_html(snapshot, history), encoding="utf-8")
    args.markdown_output.with_name("snapshot.json").write_text(json.dumps(snapshot, indent=2), encoding="utf-8")
    print(args.markdown_output.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
