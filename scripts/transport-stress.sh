#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-/tmp/framework-transport-stress}"
CONNECTIONS="${CONNECTIONS:-512,1024,4096}"
HOLD="${HOLD:-30s}"
CHURN="${CHURN:-5000}"
REQUESTS="${REQUESTS:-10000}"
CONCURRENCY="${CONCURRENCY:-64}"
UPLOAD_SIZE="${UPLOAD_SIZE:-1048576}"
TLS="${TLS:-true}"
RUNS="${RUNS:-1}"
SCENARIO_TIMEOUT="${SCENARIO_TIMEOUT:-180s}"

mkdir -p "$OUT_DIR"
go build -o "$OUT_DIR/transportstress" "$ROOT/cmd/transportstress"

# Each backend AND connection population gets a fresh OS process. Pair the
# independent Standard/Reactor runs by connection count and alternate order to
# reduce time-of-day/host-load bias without sharing process state.
for count in ${CONNECTIONS//,/ }; do
  for run in $(seq 1 "$RUNS"); do
    if (( run % 2 )); then
      backends=(standard reactor)
    else
      backends=(reactor standard)
    fi
    for backend in "${backends[@]}"; do
      output="$OUT_DIR/${backend}-${count}-run${run}.json"
      echo "Running $backend with $count idle connections (run $run/$RUNS)..." >&2
      timeout --signal=TERM --kill-after=10s "$SCENARIO_TIMEOUT" \
        "$OUT_DIR/transportstress" -backend "$backend" -connections "$count" -hold "$HOLD" \
        -churn "$CHURN" -requests "$REQUESTS" -concurrency "$CONCURRENCY" \
        -upload-size "$UPLOAD_SIZE" -tls="$TLS" > "$output"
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
        with open(path, encoding='utf-8') as f:
            results.append(json.load(f))
with open(os.path.join(out_dir, f'{backend}.json'), 'w', encoding='utf-8') as f:
    json.dump({'backend': backend, 'runs': results}, f, indent=2)
    f.write('\n')
PYAGG
done

printf 'Results written to:\n  %s\n  %s\n' "$OUT_DIR/standard.json" "$OUT_DIR/reactor.json"
