#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-tx-trace}"
PORT="${PORT:-18432}"
REQUESTS="${REQUESTS:-10000}"
CONCURRENCY="${CONCURRENCY:-64}"
IDLE_CONNECTIONS="${IDLE_CONNECTIONS:-1024}"
HOLD="${HOLD:-1s}"
TRACE_PROFILE="${TRACE_PROFILE:-1}"
SERVER_TRACE_PROFILE="${SERVER_TRACE_PROFILE:-$TRACE_PROFILE}"
CLIENT_TRACE_PROFILE="${CLIENT_TRACE_PROFILE:-$TRACE_PROFILE}"
SERVER_GOMAXPROCS="${SERVER_GOMAXPROCS:-4}"
CLIENT_GOMAXPROCS="${CLIENT_GOMAXPROCS:-2}"
WORKERS="${FRAMEWORK_EPOLL_WORKERS:-4}"
SERVER_BACKEND="${SERVER_BACKEND:-reactor}"
SCHEDULER_LOAD="${SCHEDULER_LOAD:-0}"
KERNEL_SCHED_TRACE="${KERNEL_SCHED_TRACE:-0}"
if [[ "$KERNEL_SCHED_TRACE" == "1" ]]; then
  command -v perf >/dev/null || { echo "KERNEL_SCHED_TRACE=1 requires Linux perf" >&2; exit 1; }
  [[ "$CLIENT_TRACE_PROFILE" == "1" ]] || { echo "KERNEL_SCHED_TRACE=1 requires CLIENT_TRACE_PROFILE=1" >&2; exit 1; }
fi
mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportstress"
(cd "$ROOT" && go build -o "$BIN" ./cmd/transportstress)
ADDR="127.0.0.1:$PORT"
server_trace_args=()
client_trace_args=()
if [[ "$SERVER_TRACE_PROFILE" == "1" ]]; then
  server_trace_args=(-trace-profile "$OUT_DIR/server.trace")
fi
if [[ "$CLIENT_TRACE_PROFILE" == "1" ]]; then
  client_trace_args=(-trace-profile "$OUT_DIR/client.trace")
fi
GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_EPOLL_WORKERS="$WORKERS" \
  FRAMEWORK_EPOLL_WORKER_POLLER=1 FRAMEWORK_EPOLL_WORKER_IO=0 \
  FRAMEWORK_EPOLL_TX_TIMESTAMP=1 \
  "$BIN" -backend "$SERVER_BACKEND" -server-only -listen "$ADDR" "${server_trace_args[@]}" \
  >"$OUT_DIR/server.log" 2>&1 &
SERVER_PID=$!
PERF_PID=""
CLIENT_PID=""
stop_perf() {
  if [[ -n "$PERF_PID" ]]; then
    kill -INT "$PERF_PID" 2>/dev/null || true
    wait "$PERF_PID" 2>/dev/null || true
    PERF_PID=""
  fi
}
cleanup() {
  if [[ -n "$CLIENT_PID" ]]; then
    kill -TERM "$CLIENT_PID" 2>/dev/null || true
    wait "$CLIENT_PID" 2>/dev/null || true
  fi
  stop_perf
  kill -TERM "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT
ready=0
for _ in $(seq 1 100); do
  if grep -q '^READY ' "$OUT_DIR/server.log"; then ready=1; break; fi
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then cat "$OUT_DIR/server.log" >&2; exit 1; fi
  sleep .1
done
[[ "$ready" == 1 ]] || { cat "$OUT_DIR/server.log" >&2; exit 1; }
if [[ "$KERNEL_SCHED_TRACE" == "1" ]]; then
  perf record -a --clockid mono -o "$OUT_DIR/client-sched.data" \
    -e sched:sched_wakeup -e sched:sched_switch -- sleep 3600 \
    >"$OUT_DIR/perf-record.log" 2>&1 &
  PERF_PID=$!
  sleep .25
  if ! kill -0 "$PERF_PID" 2>/dev/null; then
    wait "$PERF_PID" || true
    PERF_PID=""
    cat "$OUT_DIR/perf-record.log" >&2
    exit 1
  fi
fi
GOMAXPROCS="$CLIENT_GOMAXPROCS" FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP=1 \
  FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP_LOG=1 \
  "$BIN" -backend "$SERVER_BACKEND" -client-url "http://$ADDR" \
  -connections "$IDLE_CONNECTIONS" -hold "$HOLD" -churn 0 \
  -requests "$REQUESTS" -concurrency "$CONCURRENCY" -scheduler-load "$SCHEDULER_LOAD" \
  -latency-only -tls=false "${client_trace_args[@]}" \
  >"$OUT_DIR/client.json" 2>"$OUT_DIR/client.log" &
CLIENT_PID=$!
CLIENT_STATUS=0
wait "$CLIENT_PID" || CLIENT_STATUS=$?
CLIENT_PID=""
stop_perf
[[ "$CLIENT_STATUS" == "0" ]] || exit "$CLIENT_STATUS"
if [[ "$KERNEL_SCHED_TRACE" == "1" ]]; then
  perf script -i "$OUT_DIR/client-sched.data" -F comm,pid,tid,cpu,time,event,trace >"$OUT_DIR/client-sched.txt"
fi
cleanup
trap - EXIT
if [[ "$CLIENT_TRACE_PROFILE" == "1" ]]; then
  export PATH="/usr/local/go/bin:$PATH"
  go tool trace -d=parsed "$OUT_DIR/client.trace" >"$OUT_DIR/client.trace.txt"
  python3 "$(dirname "$0")/summarize-client-netpoll-trace.py" "$OUT_DIR/client.trace.txt"
  if [[ "$KERNEL_SCHED_TRACE" == "1" ]]; then
    python3 "$(dirname "$0")/summarize-client-kernel-sched.py" "$OUT_DIR/client.trace.txt" "$OUT_DIR/client-sched.txt"
  fi
  first_byte_file="$OUT_DIR/client.trace.txt"
  first_byte_pattern='transportstress.first-byte'
else
  first_byte_file="$OUT_DIR/client.log"
  first_byte_pattern='\[RX_TIMESTAMP\]'
fi
printf 'TX timestamp records: '
grep -c '\[TX_TIMESTAMP\]' "$OUT_DIR/server.log" || true
printf 'Client first-byte records: '
grep -c "$first_byte_pattern" "$first_byte_file" || true
printf 'Outputs: %s\n' "$OUT_DIR"
python3 - "$OUT_DIR" <<'PY'
import pathlib, re, sys
from collections import defaultdict
root = pathlib.Path(sys.argv[1])
tx = defaultdict(list)
rx = defaultdict(list)
flush_to_tx = []
for line in (root / "server.log").read_text(errors="replace").splitlines():
    match = re.search(r"remote=127\.0\.0\.1:(\d+).*?flush_unix_ns=(\d+) tx_unix_ns=(\d+)", line)
    if match:
        port, flush_ns, tx_ns = match.groups()
        tx[port].append((int(tx_ns), int(flush_ns)))
for line in (root / "client.log").read_text(errors="replace").splitlines():
    match = re.search(r"\[RX_TIMESTAMP\] local=127\.0\.0\.1:(\d+).*?kernel_rx_unix_ns=(\d+).*?go_read_unix_ns=(\d+)", line)
    if match:
        port, rx_ns, read_ns = match.groups()
        rx[port].append((int(rx_ns), int(read_ns)))

def report(name, values):
    values = sorted(values)
    if not values:
        print(f"{name}: no matched samples")
        return
    def quantile(p):
        return values[min(len(values) - 1, int((len(values) - 1) * p))] / 1000
    print(f"{name}: n={len(values)} p50/p95/p99=" + "/".join(f"{quantile(p):.2f}" for p in (.50, .95, .99)) + " us")

flush_to_tx = [tx_ns - flush_ns for samples in tx.values() for tx_ns, flush_ns in samples]
tx_to_rx = []
rx_to_read = []
matched = 0
for port, receives in rx.items():
    sends = sorted(tx.get(port, []))
    receives.sort()
    cursor = 0
    preceding = None
    for rx_ns, read_ns in receives:
        while cursor < len(sends) and sends[cursor][0] <= rx_ns:
            preceding = sends[cursor][0]
            cursor += 1
        if preceding is not None:
            tx_to_rx.append(rx_ns - preceding)
            rx_to_read.append(read_ns - rx_ns)
            matched += 1
print(f"paired client first bytes={matched}; server TX connections={len(tx)}; client RX connections={len(rx)}")
report("TX minus Flush", flush_to_tx)
report("server TX to client kernel RX", tx_to_rx)
report("client kernel RX to Go Read", rx_to_read)
PY
