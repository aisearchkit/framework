#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG="${1:-}"
if [[ -z "$CONFIG" || ! -f "$CONFIG" ]]; then
  echo "usage: $0 <scenario.env> [output-dir]" >&2
  exit 2
fi
# Configs are shipped with this test kit and intentionally use shell assignments.
# shellcheck disable=SC1090
source "$CONFIG"

: "${SCENARIO:?SCENARIO is required}"
: "${CONNECTIONS:?CONNECTIONS is required}"
: "${RUNS:?RUNS is required}"
: "${HOLD:?HOLD is required}"
: "${CONCURRENCY:?CONCURRENCY is required}"
: "${SERVER_GOMAXPROCS:?SERVER_GOMAXPROCS is required}"
: "${CLIENT_GOMAXPROCS:?CLIENT_GOMAXPROCS is required}"
: "${EPOLL_WORKERS:?EPOLL_WORKERS is required}"
: "${EPOLL_WORKER_POLLER:?EPOLL_WORKER_POLLER is required}"
: "${EPOLL_WORKER_IO:?EPOLL_WORKER_IO is required}"
: "${EPOLL_RUNTIME_HANDOFF:?EPOLL_RUNTIME_HANDOFF is required}"

case "$SCENARIO" in
  small-request) mode=(-latency-only); workload_args=(-requests "${REQUESTS:-400000}") ;;
  upload-64k) mode=(-upload-only); workload_args=(-upload-size "${UPLOAD_SIZE:-65536}" -upload-rounds "${UPLOAD_ROUNDS:-100}") ;;
  *) echo "unsupported SCENARIO: $SCENARIO" >&2; exit 2 ;;
esac

BIN="${TRANSPORTSTRESS_BIN:-$ROOT/transportstress}"
if [[ ! -x "$BIN" ]]; then
  echo "transportstress binary is missing or not executable: $BIN" >&2
  exit 2
fi
OUT_DIR="${2:-${OUT_DIR:-$ROOT/results/$SCENARIO}}"
mkdir -p "$OUT_DIR"

if [[ "$(uname -s)" != Linux ]]; then
  echo "this test kit requires Linux (native epoll transport)" >&2
  exit 2
fi
OPEN_FILES="$(ulimit -n)"
if [[ "$OPEN_FILES" != unlimited ]] && (( OPEN_FILES < 10000 )); then
  echo "warning: open-file limit is $OPEN_FILES; 4096 idle connections plus workload sockets may exceed it" >&2
  echo "raise it before testing, for example: ulimit -n 65535" >&2
fi

cleanup_server() {
  if [[ -n "${SERVER_PID:-}" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  SERVER_PID=""
}
trap cleanup_server EXIT
{
  echo "scenario=$SCENARIO"
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "kernel=$(uname -a)"
  echo "cpu_count=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc)"
  echo "memory_kib=$(awk '/MemTotal:/ {print $2}' /proc/meminfo)"
  echo "open_files=$OPEN_FILES"
  echo "connections=$CONNECTIONS"
  echo "runs=$RUNS"
  echo "hold=$HOLD"
  echo "concurrency=$CONCURRENCY"
  echo "requests=${REQUESTS:-}"
  echo "upload_size=${UPLOAD_SIZE:-65536}"
  echo "upload_rounds=${UPLOAD_ROUNDS:-100}"
  echo "scenario_timeout=${SCENARIO_TIMEOUT:-300s}"
  echo "server_gomaxprocs=$SERVER_GOMAXPROCS"
  echo "client_gomaxprocs=$CLIENT_GOMAXPROCS"
  echo "reactor_workers=$EPOLL_WORKERS"
  echo "reactor_worker_poller=$EPOLL_WORKER_POLLER"
  echo "reactor_worker_io=$EPOLL_WORKER_IO"
  echo "runtime_handoff=$EPOLL_RUNTIME_HANDOFF"
  echo "binary=$BIN"
} > "$OUT_DIR/environment.txt"

run_case() {
  local backend="$1" count="$2" run="$3" port="$4"
  local label="${SCENARIO}-${backend}-${count}-run${run}"
  local output="$OUT_DIR/${label}.json"
  local server_log="$OUT_DIR/${label}.server.log"
  local ready=0

  echo "[$SCENARIO] backend=$backend idle=$count run=$run/$RUNS server_GOMAXPROCS=$SERVER_GOMAXPROCS client_GOMAXPROCS=$CLIENT_GOMAXPROCS" >&2
  if [[ "$backend" == reactor ]]; then
    env GOMAXPROCS="$SERVER_GOMAXPROCS" \
      FRAMEWORK_EPOLL_WORKERS="$EPOLL_WORKERS" \
      FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" \
      FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" \
      FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
      FRAMEWORK_EPOLL_STATS=0 FRAMEWORK_EPOLL_LOCK_STATS=0 \
      "$BIN" -backend reactor -server-only -listen "127.0.0.1:$port" \
      >"$server_log" 2>&1 &
  else
    env -u FRAMEWORK_EPOLL_WORKERS -u FRAMEWORK_EPOLL_WORKER_POLLER \
      -u FRAMEWORK_EPOLL_WORKER_IO -u FRAMEWORK_EPOLL_RUNTIME_HANDOFF \
      GOMAXPROCS="$SERVER_GOMAXPROCS" "$BIN" -backend standard \
      -server-only -listen "127.0.0.1:$port" >"$server_log" 2>&1 &
  fi
  SERVER_PID=$!

  for _ in $(seq 1 200); do
    if grep -q '^READY ' "$server_log"; then ready=1; break; fi
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
      cat "$server_log" >&2
      return 1
    fi
    sleep 0.1
  done
  if [[ "$ready" != 1 ]]; then
    cat "$server_log" >&2
    echo "server failed to become ready: $label" >&2
    return 1
  fi

  timeout --signal=TERM --kill-after=10s "${SCENARIO_TIMEOUT:-300s}" \
    env GOMAXPROCS="$CLIENT_GOMAXPROCS" \
      FRAMEWORK_EPOLL_WORKERS="$EPOLL_WORKERS" \
      FRAMEWORK_EPOLL_WORKER_POLLER="$EPOLL_WORKER_POLLER" \
      FRAMEWORK_EPOLL_WORKER_IO="$EPOLL_WORKER_IO" \
      FRAMEWORK_EPOLL_RUNTIME_HANDOFF="$EPOLL_RUNTIME_HANDOFF" \
      "$BIN" -backend "$backend" -client-url "http://127.0.0.1:$port" \
      -connections "$count" -hold "$HOLD" -churn 0 \
      -concurrency "$CONCURRENCY" -tls=false \
      -upload-size "${UPLOAD_SIZE:-65536}" -upload-rounds "${UPLOAD_ROUNDS:-100}" \
      "${workload_args[@]}" "${mode[@]}" >"$output" \
      2>"$OUT_DIR/${label}.client.log"

  cleanup_server
  python3 - "$output" "$SCENARIO" <<'PY'
import json, sys
from pathlib import Path
x=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
scenario=sys.argv[2]
m=x['latency'] if scenario == 'small-request' else x['buffered_upload']
print(f"  {x['backend']}: {m['requests_per_second']:.1f} req/s p50/p95/p99={m['p50_us']}/{m['p95_us']}/{m['p99_us']} us errors={m['errors']}")
if m['errors']:
    raise SystemExit(f"workload reported {m['errors']} errors: {m.get('error_sample', '')}")
if not x.get('idle_snapshots'):
    raise SystemExit('missing idle connection snapshot')
PY
}

index=0
for count in ${CONNECTIONS//,/ }; do
  for run in $(seq 1 "$RUNS"); do
    if (( run % 2 )); then backends=(standard reactor); else backends=(reactor standard); fi
    for backend in "${backends[@]}"; do
      offset=0
      [[ "$backend" == reactor ]] && offset=1
      port=$((PORT_BASE + index*100 + run*2 + offset))
      run_case "$backend" "$count" "$run" "$port"
    done
  done
  index=$((index + 1))
done

python3 - "$OUT_DIR" "$SCENARIO" "$CONNECTIONS" "$RUNS" <<'PY'
import json, statistics, sys
from pathlib import Path
root, scenario, counts, runs = Path(sys.argv[1]), sys.argv[2], [int(v) for v in sys.argv[3].split(',')], int(sys.argv[4])
metric = 'latency' if scenario == 'small-request' else 'buffered_upload'
rows=[]
for count in counts:
    pair={}
    for backend in ('standard','reactor'):
        samples=[]
        for run in range(1,runs+1):
            path=root/f'{scenario}-{backend}-{count}-run{run}.json'
            data=json.loads(path.read_text(encoding='utf-8'))
            result=data[metric]
            idle=data['idle_snapshots'][-1]
            samples.append({
                'rps': result['requests_per_second'], 'p50_us': result['p50_us'],
                'p95_us': result['p95_us'], 'p99_us': result['p99_us'],
                'errors': result['errors'], 'heap_delta_bytes': idle['heap_delta_bytes'],
                'rss_delta_bytes': idle['rss_delta_bytes'], 'goroutine_delta': idle['goroutine_delta'],
            })
        pair[backend]={k:statistics.median(s[k] for s in samples) for k in samples[0]}
        pair[backend]['run_count']=runs
    rows.append((count,pair))
lines=[f'# {scenario} Standard / Reactor comparison','',f'- Runs per backend and connection count: {runs}',f'- Idle connection counts: {counts}',f'- Metric: {metric}','', '| Idle connections | Backend | req/s | p50 µs | p95 µs | p99 µs | errors | Heap Δ MiB | RSS Δ MiB | Goroutine Δ |','|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|']
for count,pair in rows:
    for backend in ('standard','reactor'):
        m=pair[backend]
        lines.append(f"| {count} | {backend} | {m['rps']:.1f} | {m['p50_us']:.1f} | {m['p95_us']:.1f} | {m['p99_us']:.1f} | {m['errors']:.0f} | {m['heap_delta_bytes']/1048576:.1f} | {m['rss_delta_bytes']/1048576:.1f} | {m['goroutine_delta']:.0f} |")
    a,b=pair['standard'],pair['reactor']
    lines.append(f"| {count} | Reactor / Standard | {b['rps']/a['rps']:.3f}x | {b['p50_us']/a['p50_us']:.3f}x | {b['p95_us']/a['p95_us']:.3f}x | {b['p99_us']/a['p99_us']:.3f}x | — | — | — | — |")
(root/'summary.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
(root/'summary.json').write_text(json.dumps({'scenario':scenario,'metric':metric,'runs':runs,'connection_counts':counts,'results':{str(c):p for c,p in rows}},indent=2)+'\n',encoding='utf-8')
print('\n'+ '\n'.join(lines))
PY

echo "Raw JSON, logs and summary written to: $OUT_DIR"
