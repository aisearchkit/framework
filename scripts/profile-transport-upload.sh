#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-/tmp/framework-transport-upload-profile}"
CONNECTIONS="${CONNECTIONS:-512,1024,4096}"
RUNS="${RUNS:-3}"
HOLD="${HOLD:-1s}"
CONCURRENCY="${CONCURRENCY:-64}"
UPLOAD_SIZE="${UPLOAD_SIZE:-65536}"
UPLOAD_ROUNDS="${UPLOAD_ROUNDS:-300}"
SERVER_GOMAXPROCS="${SERVER_GOMAXPROCS:-4}"
CLIENT_GOMAXPROCS="${CLIENT_GOMAXPROCS:-2}"
SCENARIO_TIMEOUT="${SCENARIO_TIMEOUT:-180s}"
PORT_BASE="${PORT_BASE:-26000}"

mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportstress"
(cd "$ROOT" && go build -o "$BIN" ./cmd/transportstress)
SERVER_PID=""
cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  SERVER_PID=""
}
trap cleanup EXIT

run_case() {
  local backend="$1" count="$2" run="$3" port="$4"
  local label="${backend}-${count}-run${run}"
  local output="$OUT_DIR/${label}.json"
  local server_log="$OUT_DIR/${label}.server.log"
  local profile="$OUT_DIR/${label}.cpu.pprof"

  echo "Starting isolated $backend upload-profile server: idle=$count run=$run/$RUNS" >&2
  if [[ "$backend" == reactor ]]; then
    env GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_EPOLL_WORKERS=4 \
      FRAMEWORK_EPOLL_WORKER_POLLER=1 FRAMEWORK_EPOLL_WORKER_IO=0 \
      FRAMEWORK_EPOLL_RUNTIME_HANDOFF=0 FRAMEWORK_EPOLL_STATS=1 \
      "$BIN" -backend "$backend" -server-only -listen "127.0.0.1:$port" \
      -cpu-profile "$profile" >"$server_log" 2>&1 &
  else
    env GOMAXPROCS="$SERVER_GOMAXPROCS" FRAMEWORK_TRANSPORT_READ_STATS=1 \
      "$BIN" -backend "$backend" -server-only -listen "127.0.0.1:$port" \
      -cpu-profile "$profile" >"$server_log" 2>&1 &
  fi
  SERVER_PID=$!

  local ready=0
  for _ in $(seq 1 150); do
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

  timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
    env GOMAXPROCS="$CLIENT_GOMAXPROCS" \
    "$BIN" -backend "$backend" -client-url "http://127.0.0.1:$port" \
    -connections "$count" -hold "$HOLD" -concurrency "$CONCURRENCY" \
    -upload-size "$UPLOAD_SIZE" -upload-rounds "$UPLOAD_ROUNDS" \
    -upload-only -cpu-profile "$profile" >"$output"

  cleanup
  go tool pprof -top -nodecount=30 "$BIN" "$profile" >"$OUT_DIR/${label}.cpu.top.txt"
  python3 - "$output" <<'PY'
import json, sys
x=json.load(open(sys.argv[1], encoding='utf-8'))
u=x['buffered_upload']
print(f"  {x['backend']}: upload={u['requests_per_second']:.0f} req/s p95={u['p95_us']}us p99={u['p99_us']}us errors={u['errors']}")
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

python3 - "$OUT_DIR" "$CONNECTIONS" "$RUNS" <<'PY'
import json, os, statistics, sys
root, counts, runs = sys.argv[1], [int(x) for x in sys.argv[2].split(',')], int(sys.argv[3])
print('\nUpload-only profile medians (diagnostic; not the formal acceptance matrix):')
print('| Idle connections | Backend | Upload req/s | p95 µs | p99 µs |')
print('|---:|---|---:|---:|---:|')
medians = {}
for count in counts:
    medians[count] = {}
    for backend in ('standard', 'reactor'):
        samples = []
        for run in range(1, runs + 1):
            path = os.path.join(root, f'{backend}-{count}-run{run}.json')
            data = json.load(open(path, encoding='utf-8'))['buffered_upload']
            samples.append((data['requests_per_second'], data['p95_us'], data['p99_us']))
        values = tuple(statistics.median(v[i] for v in samples) for i in range(3))
        medians[count][backend] = values
        print(f'| {count} | {backend} | {values[0]:.0f} | {values[1]:.0f} | {values[2]:.0f} |')
    standard, reactor = medians[count]['standard'], medians[count]['reactor']
    print(f'| {count} | Reactor / Standard | {reactor[0]/standard[0]:.3f}x | {reactor[1]/standard[1]:.3f}x | {reactor[2]/standard[2]:.3f}x |')
PY

printf "\nRaw JSON, server logs, CPU profiles and pprof summaries: %s\n" "$OUT_DIR"
