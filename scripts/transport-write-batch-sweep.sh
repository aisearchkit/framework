#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_ROOT="${OUT_ROOT:-$ROOT/artifacts/write-batch-sweep-$(date +%Y%m%d-%H%M%S)}"
CONNECTIONS="${CONNECTIONS:-4096}"
LIMITS="${LIMITS:-16 32 64 128}"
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
} > "$OUT_ROOT/environment.txt"

for limit in $LIMITS; do
  for mode in throughput diagnostics; do
    out="$OUT_ROOT/$mode/limit-$limit"
    mkdir -p "$out"
    echo "=== limit=$limit mode=$mode ==="
    if [[ "$mode" == throughput ]]; then stats=0; else stats=1; fi
    OUT_DIR="$out" CONNECTIONS="$CONNECTIONS" RUNS="$RUNS" REQUESTS="$REQUESTS" \
      UPLOAD_ROUNDS="$UPLOAD_ROUNDS" UPLOAD_SIZE="$UPLOAD_SIZE" HOLD=2s CHURN=0 \
      CONCURRENCY=64 SERVER_GOMAXPROCS="$SERVER_GOMAXPROCS" CLIENT_GOMAXPROCS="$CLIENT_GOMAXPROCS" \
      EPOLL_STATS="$stats" EPOLL_WRITE_BATCH_LIMIT="$limit" \
      "$ROOT/scripts/transport-stress.sh" 2>&1 | tee "$out/run.log"
    for log in "$out"/reactor-*-run*.server.log; do
      [[ -f "$log" ]] || continue
      grep -E '^epoll-(stats|worker-latency)' "$log" >> "$out/reactor-latencies.txt" || true
    done
  done
done

printf '\nSweep artifacts: %s\n' "$OUT_ROOT"
