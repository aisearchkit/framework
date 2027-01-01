#!/usr/bin/env python3
"""Report effective Linux CPU and memory limits, including cgroup quotas."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path

CGROUP = Path('/sys/fs/cgroup')


def parse_cpu_list(value: str) -> int:
    total = 0
    for item in value.strip().split(','):
        if not item:
            continue
        if '-' in item:
            first, last = (int(part) for part in item.split('-', 1))
            total += last - first + 1
        else:
            int(item)
            total += 1
    return total


def read_int(path: Path) -> int | None:
    try:
        value = path.read_text(encoding='ascii').strip()
    except OSError:
        return None
    if not value or value == 'max':
        return None
    try:
        return int(value)
    except ValueError:
        return None


def main() -> int:
    try:
        affinity_count = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        affinity_count = os.cpu_count() or 1
    candidates = [max(1, affinity_count)]

    cpuset_path = CGROUP / 'cpuset.cpus.effective'
    cpuset_count = None
    try:
        cpuset_count = parse_cpu_list(cpuset_path.read_text(encoding='ascii'))
    except (OSError, ValueError):
        pass
    if cpuset_count:
        candidates.append(cpuset_count)

    cpu_quota = None
    cpu_period = None
    try:
        quota_text, period_text = (CGROUP / 'cpu.max').read_text(encoding='ascii').split()
        cpu_period = int(period_text)
        if quota_text != 'max':
            cpu_quota = int(quota_text)
            if cpu_quota > 0 and cpu_period > 0:
                candidates.append(max(1, math.ceil(cpu_quota / cpu_period)))
    except (OSError, ValueError):
        pass

    available_cpus = min(candidates)
    memory_limit = read_int(CGROUP / 'memory.max')
    memory_total = None
    try:
        for line in Path('/proc/meminfo').read_text(encoding='ascii').splitlines():
            if line.startswith('MemTotal:'):
                memory_total = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError, IndexError):
        pass
    cpu_model = 'unknown'
    try:
        for line in Path('/proc/cpuinfo').read_text(encoding='utf-8', errors='replace').splitlines():
            if line.startswith('model name'):
                cpu_model = line.split(':', 1)[1].strip()
                break
    except OSError:
        pass

    print(json.dumps({
        'available_cpus': available_cpus,
        'affinity_cpus': affinity_count,
        'cpuset_cpus': cpuset_count,
        'cpu_quota': cpu_quota,
        'cpu_period': cpu_period,
        'memory_limit_bytes': memory_limit,
        'memory_total_bytes': memory_total,
        'cpu_model': cpu_model,
        'kernel': os.uname().release,
    }, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
