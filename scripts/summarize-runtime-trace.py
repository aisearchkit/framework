#!/usr/bin/env python3
"""Summarize named regions and dispatcher/worker events from a Go trace."""
from __future__ import annotations

import argparse
import collections
import re
import subprocess
import sys

REGION_BEGIN = re.compile(r'RegionBegin Time=(\d+).*Type="([^"]+)"')
REGION_END = re.compile(r'RegionEnd Time=(\d+).*Type="([^"]+)"')
STATE = re.compile(r'StateTransition Time=(\d+) GoID=(\d+) ([A-Za-z]+)->([A-Za-z]+) Reason="([^"]*)"')
WORKER_TASK = re.compile(r'G=(\d+).*TaskBegin Time=(\d+).*Type="epoll\.worker\.([0-9]+)"')
WORKER_METRIC = re.compile(r'Log Time=(\d+).*Category="epoll\.worker" Message="(queue-wait|turn-run) shard=(-?\d+) (queue_wait_ns|worker_run_ns)=(\d+)"')
QUEUE_EVENT = re.compile(
    r'G=(\d+).*Log Time=(\d+).*Task=(\d+).*Category="epoll.queue" '
    r'Message="(frame-header-complete|frame-complete|jobs-enqueued|overflow-enqueued|overflow-promoted|worker-started|worker-finished)"'
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", help="Go runtime trace file")
    args = parser.parse_args()
    command = ["go", "tool", "trace", "-d=parsed", args.trace]
    worker_ids: set[str] = set()
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    for line in proc.stdout:
        worker_task = WORKER_TASK.search(line)
        if worker_task:
            worker_ids.add(worker_task.group(1))
        event = QUEUE_EVENT.search(line)
        if event and event.group(4) == "worker-started":
            worker_ids.add(event.group(1))
    stderr = proc.stderr.read() if proc.stderr else ""
    status = proc.wait()
    if status:
        sys.stderr.write(stderr)
        return status

    starts: dict[str, list[int]] = collections.defaultdict(list)
    durations: dict[str, list[int]] = collections.defaultdict(list)
    tasks: dict[str, dict[str, int]] = {}
    worker_wakes: dict[str, list[int]] = collections.defaultdict(list)
    worker_runs: dict[str, list[int]] = collections.defaultdict(list)
    queue_wait_samples: list[int] = []
    worker_run_samples: list[int] = []
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert proc.stdout is not None
    for line in proc.stdout:
        metric = WORKER_METRIC.search(line)
        if metric:
            value = int(metric.group(5))
            if metric.group(2) == "queue-wait" and metric.group(4) == "queue_wait_ns":
                queue_wait_samples.append(value)
            elif metric.group(2) == "turn-run" and metric.group(4) == "worker_run_ns":
                worker_run_samples.append(value)
        state = STATE.search(line)
        if state and state.group(2) in worker_ids:
            timestamp, gid, before, after, reason = state.groups()
            if before == "Waiting" and after == "Runnable":
                worker_wakes[gid].append(int(timestamp))
            elif before == "Runnable" and after == "Running":
                worker_runs[gid].append(int(timestamp))
        match = REGION_BEGIN.search(line)
        if match:
            starts[match.group(2)].append(int(match.group(1)))
            continue
        match = REGION_END.search(line)
        if match:
            name, end = match.group(2), int(match.group(1))
            if starts[name]:
                durations[name].append(end - starts[name].pop())
            continue
        match = QUEUE_EVENT.search(line)
        if match:
            gid, timestamp, task_id, event = match.group(1), int(match.group(2)), match.group(3), match.group(4)
            tasks.setdefault(task_id, {})[event] = timestamp
    stderr = proc.stderr.read() if proc.stderr else ""
    status = proc.wait()
    if status:
        sys.stderr.write(stderr)
        return status

    print(f"Trace: {args.trace}")
    if durations:
        print("\nPhase regions (aggregated across the capture):")
        print("| Region | Count | Total ms | Avg us | P95 us | Max us |")
        print("|---|---:|---:|---:|---:|---:|")
        for name, samples in sorted(durations.items()):
            ordered = sorted(samples)
            p95 = ordered[min(len(ordered) - 1, int((len(ordered) - 1) * .95))]
            print(
                f"| `{name}` | {len(samples)} | {sum(samples) / 1e6:.3f} | "
                f"{sum(samples) / len(samples) / 1e3:.3f} | "
                f"{p95 / 1e3:.3f} | {max(samples) / 1e3:.3f} |"
            )
    else:
        print("\nNo named Reactor phase regions found (expected for Standard).")

    def report_wait(label: str, samples: list[int]) -> None:
        if not samples:
            return
        samples.sort()
        p50 = samples[min(len(samples) - 1, int((len(samples) - 1) * .50))]
        p95 = samples[min(len(samples) - 1, int((len(samples) - 1) * .95))]
        p99 = samples[min(len(samples) - 1, int((len(samples) - 1) * .99))]
        print(
            f"{label}: n={len(samples)} avg={sum(samples) / len(samples) / 1e3:.3f} us "
            f"p50={p50 / 1e3:.3f} us p95={p95 / 1e3:.3f} us "
            f"p99={p99 / 1e3:.3f} us max={max(samples) / 1e3:.3f} us"
        )

    frame_wait = [e["frame-complete"] - e["frame-header-complete"] for e in tasks.values()
                  if "frame-header-complete" in e and "frame-complete" in e]
    print("\nRequest frame assembly:")
    report_wait("header complete → full frame", frame_wait)

    jobs_wait = [e["worker-started"] - e["jobs-enqueued"] for e in tasks.values()
                 if "jobs-enqueued" in e and "worker-started" in e]
    overflow_wait = [e["overflow-promoted"] - e["overflow-enqueued"] for e in tasks.values()
                     if "overflow-enqueued" in e and "overflow-promoted" in e]
    promoted_jobs_wait = [e["worker-started"] - e["overflow-promoted"] for e in tasks.values()
                          if "overflow-promoted" in e and "worker-started" in e]
    total_overflow_wait = [e["worker-started"] - e["overflow-enqueued"] for e in tasks.values()
                           if "overflow-enqueued" in e and "worker-started" in e]
    print("\nGo runtime worker scheduling:")
    runnable_wait = []
    for gid in worker_ids:
        wakes, runs = worker_wakes.get(gid, []), worker_runs.get(gid, [])
        ri = 0
        for wake in wakes:
            while ri < len(runs) and runs[ri] < wake:
                ri += 1
            if ri < len(runs):
                runnable_wait.append(runs[ri] - wake)
                ri += 1
    report_wait("worker Waiting → Runnable → Running", runnable_wait)
    print(f"Worker goroutines identified: {len(worker_ids)}")

    print("\nDispatcher/worker queue breakdown:")
    report_wait("jobs channel wait", jobs_wait)
    report_wait("overflow queue wait", overflow_wait)
    report_wait("overflow promoted → worker start", promoted_jobs_wait)
    report_wait("total overflow → worker start", total_overflow_wait)
    service = [e["worker-finished"] - e["worker-started"] for e in tasks.values()
               if "worker-started" in e and "worker-finished" in e]
    report_wait("worker handler service time (legacy connection events)", service)
    report_wait("worker queue residence (stats samples)", queue_wait_samples)
    report_wait("worker turn duration (stats samples)", worker_run_samples)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
