#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-/tmp/framework-transport-stress}"
CONNECTIONS="${CONNECTIONS:-512,1024,4096}"
HOLD="${HOLD:-2s}"
CHURN="${CHURN:-500}"
REQUESTS="${REQUESTS:-400000}"
CONCURRENCY="${CONCURRENCY:-64}"
UPLOAD_SIZE="${UPLOAD_SIZE:-65536}"
UPLOAD_ROUNDS="${UPLOAD_ROUNDS:-100}"
RUNS="${RUNS:-3}"
SCENARIO_TIMEOUT="${SCENARIO_TIMEOUT:-180s}"
SERVER_GOMAXPROCS="${SERVER_GOMAXPROCS:-$(nproc)}"
CLIENT_GOMAXPROCS="${CLIENT_GOMAXPROCS:-2}"
EPOLL_WORKERS="${EPOLL_WORKERS:-}"
EPOLL_WORKER_IO="${EPOLL_WORKER_IO:-0}"
EPOLL_WORKER_POLLER="${EPOLL_WORKER_POLLER:-0}"
EPOLL_RUNTIME_HANDOFF="${EPOLL_RUNTIME_HANDOFF:-0}"
EPOLL_STATS="${EPOLL_STATS:-0}"
EPOLL_LOCK_STATS="${EPOLL_LOCK_STATS:-0}"
EPOLL_WRITE_BATCH_LIMIT="${EPOLL_WRITE_BATCH_LIMIT:-64}"
EPOLL_WORKER_SUBMIT_BATCH="${EPOLL_WORKER_SUBMIT_BATCH:-1}"
PORT_BASE="${PORT_BASE:-21000}"
SERVER_CPUSET="${SERVER_CPUSET:-}"
CLIENT_CPUSET="${CLIENT_CPUSET:-}"

mkdir -p "$OUT_DIR"
go build -o "$OUT_DIR/transportstress" "$ROOT/cmd/transportstress"

run_pair() {
  local backend="$1" count="$2" run="$3" port="$4"
  local effective_workers="$EPOLL_WORKERS"
  local server_worker_env=()
  local effective_worker_write_body="${EPOLL_WORKER_WRITE_BODY:-0}"
  if [[ -n "$EPOLL_WORKERS" ]]; then
    server_worker_env=("FRAMEWORK_EPOLL_WORKERS=$EPOLL_WORKERS")
  elif (( SERVER_GOMAXPROCS > 4 )); then
    effective_workers=4
  elif (( SERVER_GOMAXPROCS > 0 )); then
    effective_workers="$SERVER_GOMAXPROCS"
  else
    effective_workers=1
  fi
  local label="${backend}-${count}-run${run}"
  local output="$OUT_DIR/${label}.json"
  local server_log="$OUT_DIR/${label}.server.log"
  local server_pid=""

  cleanup() {
    if [[ -n "$server_pid" ]] && kill -0 "$server_pid" 2>/dev/null; then
      kill -TERM "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
    fi
  }
  trap cleanup RETURN

  echo "Starting isolated $backend server for $count idle connections (run $run/$RUNS)..." >&2
  if [[ "$backend" == reactor ]]; then
    if [[ -n "$SERVER_CPUSET" ]]; then
      taskset -c "$SERVER_CPUSET" env GOMAXPROCS="$SERVER_GOMAXPROCS" "${server_worker_env[@]}" FRAMEWORK_EPOLL_WORKER_WRITE_BODY="$effective_worker_write_body" \
        FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
        FRAMEWORK_EPOLL_STATS="$EPOLL_STATS" FRAMEWORK_EPOLL_LOCK_STATS="$EPOLL_LOCK_STATS" FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT="$EPOLL_WRITE_BATCH_LIMIT" FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH="$EPOLL_WORKER_SUBMIT_BATCH" \
        "$OUT_DIR/transportstress" -backend "$backend" -server-only -listen "127.0.0.1:$port" >"$server_log" 2>&1 &
    else
      env GOMAXPROCS="$SERVER_GOMAXPROCS" "${server_worker_env[@]}" FRAMEWORK_EPOLL_WORKER_WRITE_BODY="$effective_worker_write_body" \
        FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
        FRAMEWORK_EPOLL_STATS="$EPOLL_STATS" FRAMEWORK_EPOLL_LOCK_STATS="$EPOLL_LOCK_STATS" FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT="$EPOLL_WRITE_BATCH_LIMIT" FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH="$EPOLL_WORKER_SUBMIT_BATCH" \
        "$OUT_DIR/transportstress" -backend "$backend" -server-only -listen "127.0.0.1:$port" >"$server_log" 2>&1 &
    fi
  else
    if [[ -n "$SERVER_CPUSET" ]]; then
      taskset -c "$SERVER_CPUSET" env GOMAXPROCS="$SERVER_GOMAXPROCS" "$OUT_DIR/transportstress" -backend "$backend" \
        -server-only -listen "127.0.0.1:$port" >"$server_log" 2>&1 &
    else
      GOMAXPROCS="$SERVER_GOMAXPROCS" "$OUT_DIR/transportstress" -backend "$backend" -server-only \
        -listen "127.0.0.1:$port" >"$server_log" 2>&1 &
    fi
  fi
  server_pid=$!

  local ready=0
  for _ in $(seq 1 150); do
    if grep -q '^READY ' "$server_log"; then ready=1; break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then
      cat "$server_log" >&2
      return 1
    fi
    sleep 0.1
  done
  if [[ "$ready" != 1 ]]; then
    cat "$server_log" >&2
    echo "server failed to become ready: $backend/$count/run$run" >&2
    return 1
  fi

  echo "Running independent client: $backend / $count idle / $REQUESTS requests / $UPLOAD_ROUNDS x $UPLOAD_SIZE uploads..." >&2
  if [[ "$backend" == reactor ]]; then
    if [[ -n "$CLIENT_CPUSET" ]]; then
      taskset -c "$CLIENT_CPUSET" env GOMAXPROCS="$CLIENT_GOMAXPROCS" FRAMEWORK_EPOLL_SERVER_GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_EPOLL_WORKERS="$effective_workers" \
        FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
        FRAMEWORK_EPOLL_STATS="$EPOLL_STATS" FRAMEWORK_EPOLL_LOCK_STATS="$EPOLL_LOCK_STATS" FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT="$EPOLL_WRITE_BATCH_LIMIT" FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH="$EPOLL_WORKER_SUBMIT_BATCH" \
        timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
        "$OUT_DIR/transportstress" -backend "$backend" -client-url "http://127.0.0.1:$port" \
        -connections "$count" -hold "$HOLD" -churn "$CHURN" -requests "$REQUESTS" \
        -concurrency "$CONCURRENCY" -upload-size "$UPLOAD_SIZE" -upload-rounds "$UPLOAD_ROUNDS" -tls=false >"$output"
    else
      GOMAXPROCS="$CLIENT_GOMAXPROCS" FRAMEWORK_EPOLL_SERVER_GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_EPOLL_WORKERS="$effective_workers" \
        FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
        FRAMEWORK_EPOLL_STATS="$EPOLL_STATS" FRAMEWORK_EPOLL_LOCK_STATS="$EPOLL_LOCK_STATS" FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT="$EPOLL_WRITE_BATCH_LIMIT" FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH="$EPOLL_WORKER_SUBMIT_BATCH" \
        timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
        "$OUT_DIR/transportstress" -backend "$backend" -client-url "http://127.0.0.1:$port" \
        -connections "$count" -hold "$HOLD" -churn "$CHURN" -requests "$REQUESTS" \
        -concurrency "$CONCURRENCY" -upload-size "$UPLOAD_SIZE" -upload-rounds "$UPLOAD_ROUNDS" -tls=false >"$output"
    fi
  else
    if [[ -n "$CLIENT_CPUSET" ]]; then
      taskset -c "$CLIENT_CPUSET" env GOMAXPROCS="$CLIENT_GOMAXPROCS" \
        timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
        "$OUT_DIR/transportstress" -backend "$backend" -client-url "http://127.0.0.1:$port" \
        -connections "$count" -hold "$HOLD" -churn "$CHURN" -requests "$REQUESTS" \
        -concurrency "$CONCURRENCY" -upload-size "$UPLOAD_SIZE" -upload-rounds "$UPLOAD_ROUNDS" -tls=false >"$output"
    else
      GOMAXPROCS="$CLIENT_GOMAXPROCS" timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
        "$OUT_DIR/transportstress" -backend "$backend" -client-url "http://127.0.0.1:$port" \
        -connections "$count" -hold "$HOLD" -churn "$CHURN" -requests "$REQUESTS" \
        -concurrency "$CONCURRENCY" -upload-size "$UPLOAD_SIZE" -upload-rounds "$UPLOAD_ROUNDS" -tls=false >"$output"
    fi
  fi

  cleanup
  server_pid=""
  trap - RETURN
  python3 - "$output" <<'PY'
import json, sys
x=json.load(open(sys.argv[1], encoding='utf-8'))
l=x['latency']; u=x['buffered_upload']; idle=x['idle_snapshots'][-1]
print(f"  {x['backend']}: request={l['requests_per_second']:.0f} req/s p95={l['p95_us']}us p99={l['p99_us']}us; upload={u['requests_per_second']:.0f} req/s p95={u['p95_us']}us p99={u['p99_us']}us; heapΔ={idle['heap_delta_bytes']/1048576:.1f}MiB RSSΔ={idle['rss_delta_bytes']/1048576:.1f}MiB; errors={l['errors']+u['errors']}")
PY
}

for count in ${CONNECTIONS//,/ }; do
  for run in $(seq 1 "$RUNS"); do
    if (( run % 2 )); then backends=(standard reactor); else backends=(reactor standard); fi
    for backend in "${backends[@]}"; do
      # Port is unique for every process pair and connection population.
      offset=0
      [[ "$backend" == reactor ]] && offset=1
      port=$((PORT_BASE + count + run*100 + offset))
      run_pair "$backend" "$count" "$run" "$port"
    done
  done
done

for backend in standard reactor; do
  BACKEND="$backend" OUT_DIR="$OUT_DIR" CONNECTIONS="$CONNECTIONS" RUNS="$RUNS" python3 - <<'PYAGG'
import json, os
backend, out_dir = os.environ['BACKEND'], os.environ['OUT_DIR']
counts = os.environ['CONNECTIONS'].split(',')
runs = int(os.environ['RUNS'])
results = []
for count in counts:
    for run in range(1, runs + 1):
        path = os.path.join(out_dir, f'{backend}-{count}-run{run}.json')
        with open(path, encoding='utf-8') as f: results.append(json.load(f))
with open(os.path.join(out_dir, f'{backend}.json'), 'w', encoding='utf-8') as f:
    json.dump({'backend': backend, 'runs': results}, f, indent=2)
    f.write('\n')
PYAGG
done

printf 'Process-isolated results written to:\n  %s\n  %s\n' "$OUT_DIR/standard.json" "$OUT_DIR/reactor.json"
