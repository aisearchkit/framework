#!/usr/bin/env python3
"""Correlate first-byte RX timestamps with Go Runtime Trace scheduler events."""
import re
import sys
from collections import defaultdict

if len(sys.argv) != 2:
    raise SystemExit(f"usage: {sys.argv[0]} parsed-trace.txt")

logs = defaultdict(lambda: {"enter": [], "return": []})
transitions = defaultdict(list)
log_re = re.compile(r"G=(\d+) .*?Log Time=(\d+) .*?Category=\"transportstress\.read\" Message=\"([^\"]+)\"")
state_re = re.compile(r"M=(-?\d+) P=(-?\d+) G=-?\d+ StateTransition Time=(\d+) GoID=(\d+) (Running->Waiting|Waiting->Runnable|Runnable->Running)(?: Reason=\"([^\"]*)\")?")
for line in open(sys.argv[1], encoding="utf-8", errors="replace"):
    match = log_re.search(line)
    if match:
        gid, trace_ns, message = match.groups()
        phase = re.search(r"phase=(read-enter|read-return)", message)
        if not phase:
            continue
        fields = dict(re.findall(r"(kernel_rx_unix_ns|read_enter_unix_ns|go_read_unix_ns|unix_ns)=(\d+)", message))
        logs[int(gid)]["enter" if phase.group(1) == "read-enter" else "return"].append((int(trace_ns), {k: int(v) for k, v in fields.items()}))
        continue
    match = state_re.search(line)
    if match:
        m_id, p_id, trace_ns, gid, transition, reason = match.groups()
        transitions[int(gid)].append((int(trace_ns), transition, reason or "", int(m_id), int(p_id)))

samples = []
for gid, events in logs.items():
    enters = sorted(events["enter"])
    returns = sorted(events["return"])
    states = sorted(transitions[gid])
    enter_idx = 0
    for return_trace, fields in returns:
        while enter_idx + 1 < len(enters) and enters[enter_idx + 1][0] < return_trace:
            enter_idx += 1
        if not enters or enters[enter_idx][0] >= return_trace:
            continue
        enter_trace, _ = enters[enter_idx]
        kernel_rx = fields.get("kernel_rx_unix_ns")
        go_read = fields.get("go_read_unix_ns")
        if not kernel_rx or not go_read:
            continue
        # Both values are captured from CLOCK_REALTIME around this trace event.
        # The per-event offset avoids assuming trace's monotonic clock epoch.
        rx_trace = return_trace + kernel_rx - go_read
        network_waits = [event for event in states if event[1] == "Running->Waiting" and event[2] == "network" and enter_trace <= event[0] <= return_trace]
        if not network_waits:
            continue
        network_wait = network_waits[-1][0]
        wake_event = next((event for event in states if event[1] == "Waiting->Runnable" and network_wait <= event[0] <= return_trace), None)
        if wake_event is None:
            continue
        running_event = next((event for event in states if event[1] == "Runnable->Running" and wake_event[0] <= event[0] <= return_trace), None)
        if running_event is None:
            continue
        wake, _, _, wake_m, wake_p = wake_event
        running, _, _, run_m, run_p = running_event
        samples.append({
            "rx_to_runnable": wake - rx_trace,
            "read_to_netpoll_wait": network_wait - enter_trace,
            "runnable_to_running": running - wake,
            "running_to_read": return_trace - running,
            "rx_to_read": go_read - kernel_rx,
            "read_wait": return_trace - enter_trace,
            "wake_m": wake_m,
            "wake_p": wake_p,
            "run_m": run_m,
            "run_p": run_p,
        })


def report(label, key):
    values = sorted(sample[key] for sample in samples)
    if not values:
        print(f"{label}: no correlated samples")
        return
    def q(p):
        return values[min(len(values) - 1, int((len(values) - 1) * p))] / 1000
    print(f"{label}: n={len(values)} p50/p95/p99=" + "/".join(f"{q(p):.2f}" for p in (.50, .95, .99)) + " us")

print(f"correlated first-byte read waits={len(samples)}")
report("Read call -> Runtime network wait", "read_to_netpoll_wait")
report("kernel RX -> Waiting-to-Runnable", "rx_to_runnable")
report("Runnable -> Running", "runnable_to_running")
report("Running -> Read return", "running_to_read")
report("kernel RX -> Go Read return", "rx_to_read")
report("Read enter -> Read return", "read_wait")

if samples:
    wake_ps = [sample["wake_p"] for sample in samples]
    wake_ms = [sample["wake_m"] for sample in samples]
    run_ms = [sample["run_m"] for sample in samples]
    run_ps = [sample["run_p"] for sample in samples]
    no_p = sum(p < 0 for p in wake_ps)
    print(f"Netpoll wake context: M={len(set(wake_ms))} unique; P={len(set(wake_ps))} unique; P=-1(no P)={no_p}/{len(wake_ps)} ({100*no_p/len(wake_ps):.1f}%)")
    print(f"Runnable execution context: M={len(set(run_ms))} unique; P={len(set(run_ps))} unique")
    print("Linux M/TID mapping: direct (Go 1.27.5 Linux runtime trace ThreadID uses m.procid/gettid)")
