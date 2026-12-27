#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_ROOT="${OUT_ROOT:-$ROOT/artifacts/worker-submit-sweep-$(date +%Y%m%d-%H%M%S)}"
CONNECTIONS="${CONNECTIONS:-4096}"
BATCHES="${BATCHES:-1 8}"
RUNS="${RUNS:-3}"
REQUESTS="${REQUESTS:-120000}"
UPLOAD_ROUNDS="${UPLOAD_ROUNDS:-50}"
UPLOAD_SIZE="${UPLOAD_SIZE:-65536}"
SERVER_GOMAXPROCS="${SERVER_GOMAXPROCS:-$(nproc)}"
CLIENT_GOMAXPROCS="${CLIENT_GOMAXPROCS:-2}"

mkdir -p "$OUT_ROOT"
{
  echo "commit=$(git -C "$ROOT" rev-parse HEAD)"
  echo "date=$(date -Is)"
  echo "kernel=$(uname -sr)"
  echo "cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
  echo "gomaxprocs_server=$SERVER_GOMAXPROCS"
  echo "gomaxprocs_client=$CLIENT_GOMAXPROCS"
  echo "connections=$CONNECTIONS runs=$RUNS requests=$REQUESTS upload_rounds=$UPLOAD_ROUNDS upload_size=$UPLOAD_SIZE"
  echo "dispatcher_write_batch_limit=64"
} > "$OUT_ROOT/environment.txt"

for batch in $BATCHES; do
  for mode in throughput diagnostics; do
    out="$OUT_ROOT/$mode/worker-batch-$batch"
    mkdir -p "$out"
    echo "=== worker submit batch=$batch mode=$mode (dispatcher limit fixed at 64) ==="
    if [[ "$mode" == throughput ]]; then stats=0; else stats=1; fi
    OUT_DIR="$out" CONNECTIONS="$CONNECTIONS" RUNS="$RUNS" REQUESTS="$REQUESTS" \
      UPLOAD_ROUNDS="$UPLOAD_ROUNDS" UPLOAD_SIZE="$UPLOAD_SIZE" HOLD=2s CHURN=0 \
      CONCURRENCY=64 SERVER_GOMAXPROCS="$SERVER_GOMAXPROCS" CLIENT_GOMAXPROCS="$CLIENT_GOMAXPROCS" \
      EPOLL_STATS="$stats" EPOLL_WRITE_BATCH_LIMIT=64 EPOLL_WORKER_SUBMIT_BATCH="$batch" \
      "$ROOT/scripts/transport-stress.sh" 2>&1 | tee "$out/run.log"
  done
done
printf '\nSweep artifacts: %s\n' "$OUT_ROOT"
