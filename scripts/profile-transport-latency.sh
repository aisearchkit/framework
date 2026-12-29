#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-latency-cpu}"
CONNECTIONS="${CONNECTIONS:-4096}"
REQUESTS="${REQUESTS:-400000}"
CONCURRENCY="${CONCURRENCY:-64}"
HOLD="${HOLD:-2s}"
GOMAXPROCS="${GOMAXPROCS:-4}"
WORKERS="${FRAMEWORK_EPOLL_WORKERS:-4}"
PORT_BASE="${PORT_BASE:-18180}"
mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportstress"
(cd "$ROOT" && go build -o "$BIN" ./cmd/transportstress)
for backend in standard reactor; do
  port="$PORT_BASE"; [[ "$backend" == reactor ]] && port=$((PORT_BASE+1))
  prefix="$OUT_DIR/$backend"
  env_args=(GOMAXPROCS="$GOMAXPROCS")
  if [[ "$backend" == reactor ]]; then
    env_args+=(FRAMEWORK_EPOLL_WORKERS="$WORKERS" FRAMEWORK_EPOLL_WORKER_POLLER=1 FRAMEWORK_EPOLL_WORKER_IO=0)
  fi
  env "${env_args[@]}" "$BIN" -backend "$backend" -server-only -listen "127.0.0.1:$port" -cpu-profile "$prefix.cpu.pprof" >"$prefix.server.log" 2>&1 &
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
  env "${env_args[@]}" "$BIN" -backend "$backend" -client-url "http://127.0.0.1:$port" \
    -connections "$CONNECTIONS" -hold "$HOLD" -churn 0 -requests "$REQUESTS" \
    -concurrency "$CONCURRENCY" -upload-size 65536 -cpu-profile enabled -latency-only -tls=false \
    >"$prefix.client.json" 2>"$prefix.client.log"
  cleanup
  trap - EXIT
  go tool pprof -top -nodecount=60 "$BIN" "$prefix.cpu.pprof" >"$prefix.cpu.top.txt"
  go tool pprof -raw "$BIN" "$prefix.cpu.pprof" >"$prefix.cpu.raw.txt"
done
printf 'Latency CPU profiles written to %s\n' "$OUT_DIR"
