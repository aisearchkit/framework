#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-latency-diagnostics}"
CONNECTIONS="${CONNECTIONS:-4096}"
REQUESTS="${REQUESTS:-200000}"
CONCURRENCY="${CONCURRENCY:-64}"
HOLD="${HOLD:-1s}"
SERVER_GOMAXPROCS="${SERVER_GOMAXPROCS:-4}"
CLIENT_GOMAXPROCS="${CLIENT_GOMAXPROCS:-2}"
WORKERS="${FRAMEWORK_EPOLL_WORKERS:-4}"
PORT_BASE="${PORT_BASE:-18280}"
mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportstress"
(cd "$ROOT" && go build -o "$BIN" ./cmd/transportstress)
BACKENDS="${BACKENDS:-standard reactor}"
for backend in $BACKENDS; do
  port="$PORT_BASE"; [[ "$backend" == reactor ]] && port=$((PORT_BASE+1))
  prefix="$OUT_DIR/$backend"
  env_args=(GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_TRANSPORTSTRESS_REQUEST_TIMESTAMPS=1)
  if [[ "$backend" == reactor ]]; then
    env_args+=(FRAMEWORK_EPOLL_WORKERS="$WORKERS" FRAMEWORK_EPOLL_WORKER_POLLER=1 FRAMEWORK_EPOLL_WORKER_IO=0 FRAMEWORK_EPOLL_STATS=1 FRAMEWORK_TRANSPORTSTRESS_REQUEST_TIMESTAMPS=1)
  fi
  env "${env_args[@]}" "$BIN" -backend "$backend" -server-only -listen "127.0.0.1:$port" >"$prefix.server.log" 2>&1 &
  server_pid=$!
  cleanup() { kill -TERM "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; }
  trap cleanup EXIT
  ready=0
  for _ in $(seq 1 100); do
    if grep -q '^READY ' "$prefix.server.log"; then ready=1; break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then cat "$prefix.server.log" >&2; exit 1; fi
    sleep .1
  done
  [[ "$ready" == 1 ]] || { cat "$prefix.server.log" >&2; exit 1; }
  env GOMAXPROCS="$CLIENT_GOMAXPROCS" FRAMEWORK_TRANSPORTSTRESS_REQUEST_TIMESTAMPS=1 FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP="${FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP:-}" "$BIN" -backend "$backend" -client-url "http://127.0.0.1:$port" \
    -connections "$CONNECTIONS" -hold "$HOLD" -churn 0 -requests "$REQUESTS" \
    -concurrency "$CONCURRENCY" -upload-size 65536 -latency-only -tls=false \
    >"$prefix.client.json" 2>"$prefix.client.log"
  cleanup
  trap - EXIT
done
python3 - "$OUT_DIR" <<'PY'
import json, pathlib, sys
root=pathlib.Path(sys.argv[1])
for backend in ('standard','reactor'):
    report=json.loads((root/f'{backend}.client.json').read_text())
    latency=report['latency']
    print(f"{backend}: rps={latency['requests_per_second']:.1f} p50={latency['p50_us']}us p95={latency['p95_us']}us p99={latency['p99_us']}us server-start p50/p95/p99={latency.get('server_start_p50_us',0)}/{latency.get('server_start_p95_us',0)}/{latency.get('server_start_p99_us',0)}us residual p50/p95/p99={latency.get('server_residual_p50_us',0)}/{latency.get('server_residual_p95_us',0)}/{latency.get('server_residual_p99_us',0)}us client-write={latency.get('client_write_p50_us',0)}/{latency.get('client_write_p95_us',0)}/{latency.get('client_write_p99_us',0)}us write-to-handler={latency.get('write_to_handler_p50_us',0)}/{latency.get('write_to_handler_p95_us',0)}/{latency.get('write_to_handler_p99_us',0)}us handler-to-first-byte={latency.get('handler_to_first_byte_p50_us',0)}/{latency.get('handler_to_first_byte_p95_us',0)}/{latency.get('handler_to_first_byte_p99_us',0)}us write-to-first-byte={latency.get('write_to_first_byte_p50_us',0)}/{latency.get('write_to_first_byte_p95_us',0)}/{latency.get('write_to_first_byte_p99_us',0)}us first-byte={latency.get('first_byte_p50_us',0)}/{latency.get('first_byte_p95_us',0)}/{latency.get('first_byte_p99_us',0)}us after-first-byte={latency.get('after_first_byte_p50_us',0)}/{latency.get('after_first_byte_p95_us',0)}/{latency.get('after_first_byte_p99_us',0)}us kernel-rx-to-user={latency.get('kernel_rx_to_user_p50_us',0)}/{latency.get('kernel_rx_to_user_p95_us',0)}/{latency.get('kernel_rx_to_user_p99_us',0)}us errors={latency['errors']}")
PY
printf 'Diagnostics written to %s\n' "$OUT_DIR"
