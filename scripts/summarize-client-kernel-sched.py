#!/usr/bin/env python3
"""Correlate Go Runtime M transitions with Linux sched tracepoints.

Input perf script output must be recorded with CLOCK_MONOTONIC, e.g.:
  perf record --clockid mono -a -e sched:sched_wakeup -e sched:sched_switch ...
"""
import bisect
import re
import sys
from collections import defaultdict

if len(sys.argv) != 3:
    raise SystemExit(f"usage: {sys.argv[0]} parsed-go-trace.txt perf-script.txt")

go_path, perf_path = sys.argv[1:]
wake_transitions = []
run_transitions = []
state_re = re.compile(r"M=(-?\d+) P=(-?\d+) G=-?\d+ StateTransition Time=(\d+) GoID=(\d+) (Waiting->Runnable|Runnable->Running)")
for line in open(go_path, encoding="utf-8", errors="replace"):
    m = state_re.search(line)
    if m:
        m_id, p_id, ts, gid, transition = m.groups()
        item = (int(ts), int(m_id), int(p_id), int(gid))
        (wake_transitions if transition == "Waiting->Runnable" else run_transitions).append(item)

# perf script default prefix: comm pid/tid [cpu] seconds: event: trace fields
prefix_re = re.compile(r"^\s*(.*?)\s+(\d+)(?:/(\d+))?\s+\[(\d+)\]\s+([0-9]+(?:\.[0-9]+)?):\s+([^:]+(?::[^:]+)?):\s*(.*)$")
by_tid = defaultdict(list)
for line in open(perf_path, encoding="utf-8", errors="replace"):
    m = prefix_re.match(line)
    if not m:
        continue
    _, pid, tid, _, seconds, event, fields = m.groups()
    tid = int(tid or pid)
    ts = int(float(seconds) * 1_000_000_000)
    if event.endswith("sched_wakeup"):
        target = re.search(r"\bpid=(\d+)", fields)
        if target:
            by_tid[int(target.group(1))].append((ts, "wake", ""))
    elif event.endswith("sched_switch"):
        prev = re.search(r"\bprev_pid=(\d+)", fields)
        nxt = re.search(r"\bnext_pid=(\d+)", fields)
        state = re.search(r"\bprev_state=(\S+)", fields)
        if prev:
            by_tid[int(prev.group(1))].append((ts, "out", state.group(1) if state else ""))
        if nxt:
            by_tid[int(nxt.group(1))].append((ts, "in", ""))

for events in by_tid.values():
    events.sort()


def dispatch_for_running_thread(tid, ts):
    """Explain how the latest switch-in before ts became runnable."""
    events = by_tid.get(tid, [])
    times = [event[0] for event in events]
    stop = bisect.bisect_right(times, ts)
    prior = events[:stop]
    last_in_idx = max((i for i, event in enumerate(prior) if event[1] == "in"), default=-1)
    if last_in_idx < 0:
        return ("no-switch-in", None, None)
    switch_in = prior[last_in_idx][0]
    last_out_idx = max((i for i, event in enumerate(prior) if event[1] == "out"), default=-1)
    if last_out_idx > last_in_idx:
        return ("not-running-at-runtime-event", None, None)
    last_out = prior[last_out_idx] if last_out_idx >= 0 else None
    wake = next((event for event in reversed(prior[last_out_idx + 1:last_in_idx]) if event[1] == "wake"), None)
    if wake:
        return ("wakeup-to-switch", switch_in - wake[0], switch_in)
    if last_out and last_out[2].startswith("R"):
        return ("preempted-to-switch", switch_in - last_out[0], switch_in)
    if last_out:
        return ("blocked-to-switch", switch_in - last_out[0], switch_in)
    return ("no-observed-wakeup", None, switch_in)


def pending_dispatch(tid, start, end):
    """Return off-CPU wait after start if this M must run before end."""
    events = by_tid.get(tid, [])
    times = [event[0] for event in events]
    split = bisect.bisect_right(times, start)
    stop = bisect.bisect_right(times, end)
    before = events[:split]
    after = events[split:stop]
    last_in = max((e[0] for e in before if e[1] == "in"), default=-1)
    last_out = max((e[0] for e in before if e[1] == "out"), default=-1)
    if last_in > last_out:
        return ("already-running", 0, last_in)
    switch_event = next((e for e in after if e[1] == "in"), None)
    if switch_event is None:
        return ("no-switch-in", None, None)
    switch_in = switch_event[0]
    # The most recent switch-out before this switch-in defines why the M slept.
    prior_out = next((e for e in reversed(before + [e for e in after if e[0] < switch_in] ) if e[1] == "out"), None)
    candidates = [e for e in before + [e for e in after if e[0] < switch_in] if e[1] == "wake" and (prior_out is None or e[0] > prior_out[0])]
    if candidates:
        return ("wakeup-to-switch", switch_in - candidates[-1][0], switch_in)
    if prior_out and prior_out[2].startswith("R"):
        return ("preempted-to-switch", switch_in - prior_out[0], switch_in)
    if prior_out:
        return ("blocked-to-switch", switch_in - prior_out[0], switch_in)
    return ("unknown-offcpu", None, switch_in)


def stats(label, values):
    values = sorted(v for v in values if v is not None)
    if not values:
        print(f"{label}: no samples")
        return
    def q(p):
        return values[min(len(values) - 1, int((len(values) - 1) * p))] / 1000
    print(f"{label}: n={len(values)} p50/p95/p99=" + "/".join(f"{q(p):.2f}" for p in (.50, .95, .99)) + " us")

wake_mapped = []
netpoll_after_switch = []
wakeup_wait = []
preempt_wait = []
run_mapped = []
run_dispatch_wait = []
run_already = 0
for ts, m_id, p_id, gid in wake_transitions:
    tid = m_id  # Go 1.27.5 Linux trace ThreadID is m.procid, i.e. gettid().
    if tid <= 0 or tid not in by_tid:
        continue
    wake_mapped.append((ts, m_id, p_id, tid))
    kind, wait_ns, switch_in = dispatch_for_running_thread(tid, ts)
    if kind == "wakeup-to-switch":
        wakeup_wait.append(wait_ns)
        netpoll_after_switch.append(ts - switch_in)
    elif kind == "preempted-to-switch":
        preempt_wait.append(wait_ns)
        netpoll_after_switch.append(ts - switch_in)

for ts, m_id, p_id, gid in run_transitions:
    tid = m_id
    if tid <= 0 or tid not in by_tid:
        continue
    run_mapped.append((ts, m_id, p_id, tid))
    # The corresponding G became runnable at its preceding Waiting->Runnable.
    starts = [w[0] for w in wake_transitions if w[3] == gid and w[0] <= ts]
    if not starts:
        continue
    kind, wait_ns, _ = pending_dispatch(tid, starts[-1], ts)
    if kind == "already-running":
        run_already += 1
    elif kind in ("wakeup-to-switch", "preempted-to-switch", "blocked-to-switch") and wait_ns is not None:
        run_dispatch_wait.append(wait_ns)

print(f"Go Waiting->Runnable transitions={len(wake_transitions)}; mapped to Linux TID={len(wake_mapped)} ({100*len(wake_mapped)/max(1,len(wake_transitions)):.1f}%)")
print(f"Go Runnable->Running transitions={len(run_transitions)}; mapped to Linux TID={len(run_mapped)} ({100*len(run_mapped)/max(1,len(run_transitions)):.1f}%)")
stats("Netpoll M sched_wakeup -> sched_switch-in", wakeup_wait)
stats("Netpoll M preempted -> sched_switch-in", preempt_wait)
stats("Netpoll M switch-in -> Waiting->Runnable", netpoll_after_switch)
stats("Runnable G runner M off-CPU dispatch wait", run_dispatch_wait)
print(f"Runnable G runner M already on-CPU at G wake={run_already}")
print("M/TID mapping: direct; Go 1.27.5 Linux runtime trace writes m.procid (gettid) as ThreadID.")
print("Only M IDs with sched trace events are included; inspect coverage before interpreting percentiles.")
