#!/usr/bin/env python3
"""Render a self-contained SVG flame graph from `go tool pprof -raw` output."""

import html
import re
import sys
from pathlib import Path

SAMPLE = re.compile(r"^\s*(.*?)\s*:\s*(.*?)\s*$")
LOCATION = re.compile(r"^\s*(\d+):\s+0x[0-9a-fA-F]+\s+M=\d+\s+(.+?)\s*$")
INLINE = re.compile(r"^\s{13}([^ ].*?)\s+/.+?:\d+:\d+\s+s=\d+\s*$")


class Node:
    def __init__(self, name):
        self.name = name
        self.value = 0
        self.children = {}


def parse(raw):
    locations = {}
    samples = []
    section = ""
    current_location = None
    for line in raw.splitlines():
        if line == "Locations":
            section = "locations"
            continue
        if line == "Mappings":
            section = "mappings"
            continue
        if section == "locations":
            match = LOCATION.match(line)
            if match:
                current_location = int(match.group(1))
                locations[current_location] = [match.group(2).split(" /")[0]]
                continue
            match = INLINE.match(line)
            if match and current_location is not None:
                locations[current_location].append(match.group(1))
        elif not section:
            match = SAMPLE.match(line)
            if match:
                values, ids = match.groups()
                fields = values.split()
                try:
                    weight = int(fields[1] if len(fields) > 1 else fields[0])
                    stack = [int(item) for item in ids.split() if item.isdigit()]
                except (ValueError, IndexError):
                    continue
                if stack and weight > 0:
                    samples.append((weight, stack))
    if not samples or not locations:
        return None, None
    return locations, samples


def render(raw, output):
    locations, samples = parse(raw)
    if not samples or not locations:
        Path(output).write_text('''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 800 80"><text x="12" y="42" font-family="sans-serif">No samples were collected for this profile.</text></svg>''', encoding="utf-8")
        return
    root = Node("root")
    total = 0
    for weight, ids in samples:
        # pprof raw stacks are leaf-to-root; flame graphs render root-to-leaf.
        frames = []
        for location_id in reversed(ids):
            frames.extend(reversed(locations.get(location_id, [f"location {location_id}"])))
        node = root
        node.value += weight
        for frame in frames:
            node = node.children.setdefault(frame, Node(frame))
            node.value += weight
        total += weight

    width = 1600
    row_height = 22
    max_depth = 1
    def depth(node, level=0):
        nonlocal max_depth
        max_depth = max(max_depth, level)
        for child in node.children.values():
            depth(child, level + 1)
    depth(root)
    height = (max_depth + 2) * row_height + 36
    pieces = [f'<svg xmlns="http://www.w3.org/2000/svg" width="100%" viewBox="0 0 {width} {height}" role="img">', '<style>text{font:12px sans-serif;fill:#111;pointer-events:none}.frame{stroke:#fff;stroke-width:.7}.frame:hover{stroke:#111;stroke-width:2}.caption{font:16px sans-serif;fill:currentColor}</style>', '<text class="caption" x="8" y="22">CPU flame graph · hover a frame to inspect its full stack</text>']

    palette = ("#f4a582", "#92c5de", "#b2abd2", "#a6dba0", "#fddbc7", "#c2e699", "#fdae6b")
    def draw(node, x, y, available, stack):
        children = sorted(node.children.values(), key=lambda child: child.value, reverse=True)
        cursor = x
        for index, child in enumerate(children):
            child_width = available * child.value / node.value if node.value else 0
            if child_width < 0.5:
                continue
            yy = y + row_height
            color = palette[(sum(map(ord, child.name)) + len(stack)) % len(palette)]
            title = html.escape("; ".join(stack + [child.name]))
            label = html.escape(child.name)
            pieces.append(f'<g><title>{title}\n{child.value:,} samples ({child.value / total * 100:.2f}%)</title><rect class="frame" x="{cursor:.2f}" y="{yy}" width="{max(child_width, 0):.2f}" height="{row_height-1}" fill="{color}" rx="1"/>')
            if child_width > 36:
                pieces.append(f'<text x="{cursor+4:.2f}" y="{yy+15}">{label}</text>')
            pieces.append('</g>')
            draw(child, cursor, yy, child_width, stack + [child.name])
            cursor += child_width
    draw(root, 0, 25, width, [])
    pieces.append('</svg>')
    Path(output).write_text("\n".join(pieces), encoding="utf-8")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: profile-flamegraph.py pprof-raw.txt output.svg")
    render(Path(sys.argv[1]).read_text(encoding="utf-8"), sys.argv[2])
