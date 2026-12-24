#!/usr/bin/env python3
"""Build a navigable HTML report that groups all transport flamegraph SVGs."""
from __future__ import annotations
import html
import pathlib
import sys

root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "artifacts/transport-profiles")
files = sorted(root.glob("*.flamegraph.svg"))
if not files:
    raise SystemExit(f"no flamegraph SVG files found in {root}")

def label(path: pathlib.Path) -> str:
    name = path.name.removesuffix(".flamegraph.svg")
    parts = name.split(".")
    backend = parts[0].capitalize()
    profile = " ".join(p.replace("_", " ").capitalize() for p in parts[1:])
    return f"{backend} · {profile}"

cards = []
for path in files:
    name = html.escape(path.name)
    title = html.escape(label(path))
    svg = path.read_text(encoding="utf-8")
    # Embed each generated SVG inline so flamegraphs.html is a truly standalone
    # report and remains useful when downloaded without its sibling files.
    cards.append(f'''<section class="card"><header><h2>{title}</h2><a href="{name}" target="_blank" rel="noopener">Original SVG ↗</a></header><div class="flamegraph">{svg}</div></section>''')

page = '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Transport Flame Graphs</title><style>
:root{color-scheme:dark;background:#10151d;color:#e7edf5;font:15px/1.5 system-ui,sans-serif}body{margin:0;padding:28px;max-width:1600px;margin-inline:auto}h1{margin:0 0 6px;font-size:28px}.intro{color:#a9b7c8;margin:0 0 24px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,680px),1fr));gap:18px}.card{background:#18212d;border:1px solid #2b394a;border-radius:12px;overflow:hidden;min-width:0}.card header{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:12px 16px;border-bottom:1px solid #2b394a}.card h2{font-size:16px;margin:0}.card a{color:#80c7ff;text-decoration:none;white-space:nowrap}.flamegraph{width:100%;height:420px;overflow:auto;background:#fff}.flamegraph svg{display:block;max-width:none;height:auto;min-width:100%}.foot{margin-top:22px;color:#8796a8;font-size:13px}@media(max-width:700px){body{padding:14px}.flamegraph{height:320px}}
</style></head><body><h1>Transport flame graphs</h1><p class="intro">All generated SVG flame graphs are embedded inline in this single HTML file. Scroll each panel or open the original SVG separately for full-size inspection.</p><main class="grid">''' + "\n".join(cards) + '''</main><p class="foot">Generated from isolated Standard and Reactor profiling processes. This HTML embeds every SVG; original SVGs and raw .pprof/.txt files are also retained alongside it.</p></body></html>'''
(root / "flamegraphs.html").write_text(page, encoding="utf-8")
print(f"Wrote {root / 'flamegraphs.html'} ({len(files)} flame graphs)")
