#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-traces}"
CONNECTIONS="${CONNECTIONS:-4096}"
HOLD="${HOLD:-2s}"
CHURN="${CHURN:-300}"
REQUESTS="${REQUESTS:-5000}"
CONCURRENCY="${CONCURRENCY:-64}"
UPLOAD_SIZE="${UPLOAD_SIZE:-65536}"
GOMAXPROCS="${GOMAXPROCS:-2}"
EPOLL_WORKERS="${FRAMEWORK_EPOLL_WORKERS:-16}"

mkdir -p "$OUT_DIR"
go build -o "$OUT_DIR/transportstress" "$ROOT/cmd/transportstress"

for backend in standard reactor; do
  echo "Tracing $backend with an external client (diagnostic only)..." >&2
  port=18180
  [[ "$backend" == reactor ]] && port=18181
  prefix="$OUT_DIR/$backend"
  env_args=(GOMAXPROCS="$GOMAXPROCS")
  if [[ "$backend" == reactor ]]; then
    env_args+=(FRAMEWORK_EPOLL_WORKERS="$EPOLL_WORKERS" FRAMEWORK_EPOLL_WORKER_POLLER="${FRAMEWORK_EPOLL_WORKER_POLLER:-1}" FRAMEWORK_EPOLL_STATS="${FRAMEWORK_EPOLL_STATS:-1}" FRAMEWORK_EPOLL_CPU_STATS="${FRAMEWORK_EPOLL_CPU_STATS:-1}")
  fi
  env "${env_args[@]}" "$OUT_DIR/transportstress" -backend "$backend" -server-only \
    -listen "127.0.0.1:$port" -trace-profile "$prefix.trace" >"$prefix.server.log" 2>&1 &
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
  env GOMAXPROCS=2 FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP=1 "$OUT_DIR/transportstress" -backend "$backend" \
    -client-url "http://127.0.0.1:$port" -connections "$CONNECTIONS" -hold "$HOLD" \
    -churn "$CHURN" -requests "$REQUESTS" -concurrency "$CONCURRENCY" \
    -upload-size "$UPLOAD_SIZE" -latency-only -trace-profile "$prefix.client.trace" -tls=false >"$prefix.json" 2>"$prefix.client.log"
  cleanup
  trap - EXIT
  python3 "$ROOT/scripts/summarize-runtime-trace.py" "$prefix.trace" >"$prefix.phases.md"
  go tool trace -d=parsed "$prefix.trace" | python3 "$ROOT/scripts/summarize-owner-scheduler.py" >"$prefix.owner-scheduler.txt"
  go tool trace -d=parsed "$prefix.client.trace" | python3 "$ROOT/scripts/summarize-owner-scheduler.py" >"$prefix.client-scheduler.txt"
done

cat > "$OUT_DIR/README.txt" <<EOF
Standard and Reactor servers were traced in separate OS processes while an
independent client held the configured idle connection population open during
the isolated small-request latency phase (uploads and churn are excluded). The Go runtime trace includes server scheduling and
syscall data; Reactor additionally includes named request-path regions and
poller goroutine identity markers. The owner-scheduler report pairs each marked
poller's Runnable and Running transitions and isolates syscall transitions
that overlap direct-write regions.
Trace instrumentation perturbs scheduling. Use these files for attribution only;
run scripts/transport-stress.sh without tracing for performance acceptance.
EOF
printf 'Trace artifacts written to %s\n' "$OUT_DIR"
