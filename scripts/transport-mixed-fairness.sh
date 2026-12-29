#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
OUT_DIR=${OUT_DIR:-"$ROOT/artifacts/transport-mixed-fairness-$(date +%Y%m%d-%H%M%S)"}
RUNS=${RUNS:-3}
CONNECTIONS=${CONNECTIONS:-4096}
DURATION=${DURATION:-15s}
SERVER_GOMAXPROCS=${SERVER_GOMAXPROCS:-4}
CLIENT_GOMAXPROCS=${CLIENT_GOMAXPROCS:-2}
READERS=${READERS:-64}
UPLOADERS=${UPLOADERS:-16}
UPLOAD_SIZE=${UPLOAD_SIZE:-65536}
PIPELINED_READERS=${PIPELINED_READERS:-16}
PIPELINE_DEPTH=${PIPELINE_DEPTH:-32}
SLOW_CLIENTS=${SLOW_CLIENTS:-256}
EPOLL_STATS=${EPOLL_STATS:-0}
EPOLL_WORKERS=${EPOLL_WORKERS:-4}

mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportstress"
(
  cd "$ROOT"
  export PATH="/usr/local/go/bin:$PATH"
  go build -o "$BIN" ./cmd/transportstress
)

run_one() {
  local backend=$1 round=$2
  local server_log="$OUT_DIR/${backend}-${round}-server.log"
  local client_json="$OUT_DIR/${backend}-${round}-client.json"
  local client_log="$OUT_DIR/${backend}-${round}-client.log"
  local pid address rc=0
  local -a server_env=("GOMAXPROCS=$SERVER_GOMAXPROCS" "FRAMEWORK_EPOLL_SERVER_GOMAXPROCS=$SERVER_GOMAXPROCS")
  if [[ "$backend" == reactor ]]; then
    server_env+=("FRAMEWORK_EPOLL_WORKER_POLLER=1" "FRAMEWORK_EPOLL_WORKER_IO=0" "FRAMEWORK_EPOLL_RUNTIME_HANDOFF=0" "FRAMEWORK_EPOLL_WORKERS=$EPOLL_WORKERS" "FRAMEWORK_EPOLL_STATS=$EPOLL_STATS")
  fi

  env "${server_env[@]}" "$BIN" -backend "$backend" -server-only -listen "127.0.0.1:0" >"$server_log" 2>&1 &
  pid=$!
  for _ in $(seq 1 100); do
    address=$(awk '/^READY / {print $2; exit}' "$server_log")
    [[ -n "$address" ]] && break
    sleep 0.1
  done
  if [[ -z "${address:-}" ]]; then
    cat "$server_log" >&2
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    return 1
  fi

  env "GOMAXPROCS=$CLIENT_GOMAXPROCS" "$BIN" -backend "$backend" \
    -client-url "http://$address" -connections "$CONNECTIONS" -hold 0 -churn 0 \
    -requests 1 -concurrency 64 -upload-size "$UPLOAD_SIZE" -upload-rounds 1 -tls=false \
    -mixed-duration "$DURATION" -mixed-readers "$READERS" -mixed-uploaders "$UPLOADERS" \
    -slow-clients "$SLOW_CLIENTS" -mixed-pipelined-readers "$PIPELINED_READERS" \
    -pipeline-depth "$PIPELINE_DEPTH" >"$client_json" 2>"$client_log" || rc=$?

  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  if (( rc != 0 )); then
    cat "$client_log" >&2
    cat "$server_log" >&2
    return "$rc"
  fi

  python3 - "$backend" "$round" "$client_json" <<'PY'
import json, sys
x = json.load(open(sys.argv[3]))
print(sys.argv[1], "run", sys.argv[2], end=" ")
for key in ("mixed_read", "mixed_upload", "mixed_pipeline"):
    v = x[key]
    print(f"{key}=rps:{v['requests_per_second']:.0f}/p95:{v['p95_us']}us/p99:{v['p99_us']}us/errors:{v['errors']}", end=" ")
print()
PY
}

for round in $(seq 1 "$RUNS"); do
  if (( round % 2 == 1 )); then
    run_one standard "$round"
    run_one reactor "$round"
  else
    run_one reactor "$round"
    run_one standard "$round"
  fi
done

python3 - "$OUT_DIR" <<'PY'
import glob, json, os, statistics, sys
root = sys.argv[1]
for backend in ("standard", "reactor"):
    files = sorted(glob.glob(os.path.join(root, f"{backend}-*-client.json")))
    if not files:
        continue
    rows = [json.load(open(path)) for path in files]
    print(f"{backend} median ({len(rows)} runs)")
    for key in ("mixed_read", "mixed_upload", "mixed_pipeline"):
        values = [row[key] for row in rows]
        print(f"  {key}: rps={statistics.median(v['requests_per_second'] for v in values):.0f} "
              f"p95={statistics.median(v['p95_us'] for v in values):.0f}us "
              f"p99={statistics.median(v['p99_us'] for v in values):.0f}us")
print(f"results: {root}")
PY
