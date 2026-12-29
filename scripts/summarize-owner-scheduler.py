#!/usr/bin/env python3
"""Summarize owner goroutine scheduler waits and direct-write syscall time from Go trace text."""
import collections
import re
import sys

owners = []
handler_gids = collections.defaultdict(list)
client_worker_gids = collections.defaultdict(list)
socket_read_gids = collections.defaultdict(list)
phase_markers = {}
transitions = collections.defaultdict(list)
regions = collections.defaultdict(list)
for line in sys.stdin:
    match = re.search(r'G=(\d+) Log Time=(\d+).*?Category="epoll.owner" Message="poller-start id=(\d+)"', line)
    if match:
        owners.append((int(match.group(3)), int(match.group(1)), int(match.group(2))))
    match = re.search(r'G=(\d+) Log Time=(\d+).*?Category="transportstress.client-worker" Message="start"', line)
    if match:
        client_worker_gids[int(match.group(1))].append(int(match.group(2)))
    match = re.search(r'G=(\d+) Log Time=(\d+).*?Category="transportstress.socket-read" Message="kernel-rx-to-user-ns=(\d+)"', line)
    if match:
        socket_read_gids[int(match.group(1))].append((int(match.group(2)), int(match.group(3))))
    match = re.search(r'G=(\d+) Log Time=(\d+).*?Category="transportstress.handler" Message="request"', line)
    if match:
        handler_gids[int(match.group(1))].append(int(match.group(2)))
    match = re.search(r'Log Time=(\d+).*?Category="transportstress.phase" Message="([^"]+)"', line)
    if match:
        phase_markers[match.group(2)] = int(match.group(1))
    match = re.search(r'StateTransition Time=(\d+).*?GoID=(\d+) ([A-Za-z]+)->([A-Za-z]+)', line)
    if match:
        transitions[int(match.group(2))].append((int(match.group(1)), match.group(3), match.group(4)))
    match = re.search(r'G=(\d+) Region(Begin|End) Time=(\d+).*?Type="epoll.output.direct-write"', line)
    if match:
        regions[int(match.group(1))].append((int(match.group(3)), match.group(2)))

window_start = phase_markers.get('latency-start', 0)
window_end = phase_markers.get('latency-complete', 2**63-1)
print(f'goroutine_scheduler_latency unit=ns source=go_runtime_trace phase_start={window_start} phase_end={window_end}')
reported = set()
for poller_id, gid, started in owners:
    reported.add(gid)
    kind = f'owner-{poller_id}'
    candidates = [gid]
    for candidate in candidates:
        runnable_at = None
        syscall_at = None
        waits = []
        syscalls = []
        for timestamp, old, new_state in transitions[candidate]:
            if timestamp < window_start or timestamp > window_end:
                continue
            if new_state == 'Runnable': runnable_at = timestamp
            elif old == 'Runnable' and new_state == 'Running' and runnable_at is not None:
                waits.append(timestamp-runnable_at); runnable_at=None
            if old == 'Running' and new_state == 'Syscall': syscall_at=timestamp
            elif old == 'Syscall' and new_state == 'Running' and syscall_at is not None:
                syscalls.append((syscall_at,timestamp)); syscall_at=None
        region_events=sorted(regions[candidate]); direct_ranges=[]; region_start=None
        for timestamp, event_kind in region_events:
            if event_kind == 'Begin': region_start=timestamp
            elif region_start is not None:
                direct_ranges.append((region_start,timestamp)); region_start=None
        direct_syscalls=[b-a for a,b in syscalls if window_start <= a <= window_end and any(x <= a <= y for x,y in direct_ranges)]
        waits.sort(); direct_syscalls.sort()
        def pct(values,p): return values[min(len(values)-1,max(0,int((len(values)-1)*p)))] if values else 0
        print(f'kind={kind} gid={candidate} runnable_n={len(waits)} runnable_p50={pct(waits,.50)} runnable_p95={pct(waits,.95)} runnable_p99={pct(waits,.99)} runnable_max={max(waits,default=0)} direct_write_syscall_n={len(direct_syscalls)} direct_write_p50={pct(direct_syscalls,.50)} direct_write_p95={pct(direct_syscalls,.95)} direct_write_p99={pct(direct_syscalls,.99)} direct_write_max={max(direct_syscalls,default=0)}')

other_handlers = sorted(gid for gid, times in handler_gids.items() if gid not in reported and any(window_start <= t <= window_end for t in times))
all_waits=[]
for gid in other_handlers:
    runnable_at=None
    for timestamp,old,new_state in transitions[gid]:
        if timestamp < window_start or timestamp > window_end: continue
        if new_state == 'Runnable': runnable_at=timestamp
        elif old == 'Runnable' and new_state == 'Running' and runnable_at is not None:
            all_waits.append(timestamp-runnable_at); runnable_at=None
all_waits.sort()
def group_pct(p): return all_waits[min(len(all_waits)-1,max(0,int((len(all_waits)-1)*p)))] if all_waits else 0
print(f'kind=handler-workers goroutines={len(other_handlers)} runnable_n={len(all_waits)} runnable_p50={group_pct(.50)} runnable_p95={group_pct(.95)} runnable_p99={group_pct(.99)} runnable_max={max(all_waits,default=0)}')
client_gids = sorted(gid for gid,times in client_worker_gids.items() if any(window_start <= t <= window_end for t in times))
client_waits=[]
for gid in client_gids:
    runnable_at=None
    for timestamp,old,new_state in transitions[gid]:
        if timestamp < window_start or timestamp > window_end: continue
        if new_state == 'Runnable': runnable_at=timestamp
        elif old == 'Runnable' and new_state == 'Running' and runnable_at is not None:
            client_waits.append(timestamp-runnable_at); runnable_at=None
client_waits.sort()
def client_pct(p): return client_waits[min(len(client_waits)-1,max(0,int((len(client_waits)-1)*p)))] if client_waits else 0
print(f'kind=client-workers goroutines={len(client_gids)} runnable_n={len(client_waits)} runnable_p50={client_pct(.50)} runnable_p95={client_pct(.95)} runnable_p99={client_pct(.99)} runnable_max={max(client_waits,default=0)}')

read_gids = sorted(gid for gid, samples in socket_read_gids.items() if any(window_start <= t <= window_end for t, _ in samples))
read_waits=[]
read_delays=[]
matched_waits=[]
matched_delays=[]
for gid in read_gids:
    ordered_transitions=sorted(transitions[gid])
    previous_sample=window_start
    for sample_time,delay in sorted(socket_read_gids[gid]):
        if sample_time < window_start or sample_time > window_end: continue
        read_delays.append(delay)
        candidates=[timestamp-runnable_at for timestamp,old,new_state in ordered_transitions
                    if previous_sample < timestamp <= sample_time and old == 'Runnable' and new_state == 'Running'
                    for runnable_at in [next((t for t,o,n in reversed(ordered_transitions)
                                               if previous_sample < t < timestamp and n == 'Runnable'), None)]
                    if runnable_at is not None]
        if candidates:
            matched_waits.append(candidates[-1])
            matched_delays.append(delay)
        previous_sample=sample_time
    runnable_at=None
    for timestamp,old,new_state in ordered_transitions:
        if timestamp < window_start or timestamp > window_end: continue
        if new_state == 'Runnable': runnable_at=timestamp
        elif old == 'Runnable' and new_state == 'Running' and runnable_at is not None:
            read_waits.append(timestamp-runnable_at); runnable_at=None
read_waits.sort(); read_delays.sort(); matched_waits.sort(); matched_delays.sort()
def read_pct(values,p): return values[min(len(values)-1,max(0,int((len(values)-1)*p)))] if values else 0
print(f'kind=socket-read-loop goroutines={len(read_gids)} timestamp_samples={len(read_delays)} rx_to_user_p50={read_pct(read_delays,.50)} rx_to_user_p95={read_pct(read_delays,.95)} rx_to_user_p99={read_pct(read_delays,.99)} runnable_n={len(read_waits)} runnable_p50={read_pct(read_waits,.50)} runnable_p95={read_pct(read_waits,.95)} runnable_p99={read_pct(read_waits,.99)} runnable_max={max(read_waits,default=0)} matched_n={len(matched_waits)} matched_runnable_p50={read_pct(matched_waits,.50)} matched_runnable_p95={read_pct(matched_waits,.95)} matched_runnable_p99={read_pct(matched_waits,.99)} matched_rx_to_user_p95={read_pct(matched_delays,.95)}')

if not phase_markers.get('latency-start') or not phase_markers.get('latency-complete'):
    print('error=missing_latency_phase_markers', file=sys.stderr)
    sys.exit(2)
