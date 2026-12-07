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
NETPOLL_BUFFER_SIZE="${NETPOLL_BUFFER_SIZE:-1024}"
NETPOLL_LINK_BUFFER_CAP="${NETPOLL_LINK_BUFFER_CAP:-1024}"
NETPOLL_RUNNER="${NETPOLL_RUNNER:-default}"
NETPOLL_POLLERS="${NETPOLL_POLLERS:-0}"
NETPOLL_WORKERS="${NETPOLL_WORKERS:-0}"

mkdir -p "$OUT_DIR"
go build -o "$OUT_DIR/transportstress" "$ROOT/cmd/transportstress"

# Each backend AND connection population gets a fresh OS process. This avoids
# allocator, goroutine, and stale-connection state leaking between populations.
for backend in standard reactor; do
  for count in ${CONNECTIONS//,/ }; do
    for run in $(seq 1 "$RUNS"); do
      output="$OUT_DIR/${backend}-${count}-run${run}.json"
      echo "Running $backend with $count idle connections (run $run/$RUNS)..." >&2
      netpoll_args=()
      if [[ "$backend" == "reactor" ]]; then
        if [[ "$NETPOLL_BUFFER_SIZE" -gt 0 ]]; then
          netpoll_args+=("-netpoll-buffer-size" "$NETPOLL_BUFFER_SIZE")
        fi
        if [[ "$NETPOLL_LINK_BUFFER_CAP" -gt 0 ]]; then
          netpoll_args+=("-netpoll-link-buffer-cap" "$NETPOLL_LINK_BUFFER_CAP")
        fi
        if [[ "$NETPOLL_RUNNER" != "default" ]]; then
          netpoll_args+=("-netpoll-runner" "$NETPOLL_RUNNER")
        fi
        if [[ "$NETPOLL_POLLERS" -gt 0 ]]; then
          netpoll_args+=("-netpoll-pollers" "$NETPOLL_POLLERS")
        fi
        if [[ "$NETPOLL_WORKERS" -gt 0 ]]; then
          netpoll_args+=("-netpoll-workers" "$NETPOLL_WORKERS")
        fi
      fi
      "$OUT_DIR/transportstress" -backend "$backend" -connections "$count" -hold "$HOLD" \
        -churn "$CHURN" -requests "$REQUESTS" -concurrency "$CONCURRENCY" \
        -upload-size "$UPLOAD_SIZE" -tls="$TLS" "${netpoll_args[@]}" > "$output"
    done
  done
  BACKEND="$backend" OUT_DIR="$OUT_DIR" CONNECTIONS="$CONNECTIONS" RUNS="$RUNS" python3 - <<'PY'
import glob, json, os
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
PY
done

printf 'Results written to:\n  %s\n  %s\n' "$OUT_DIR/standard.json" "$OUT_DIR/reactor.json"
