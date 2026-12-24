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
  echo "Tracing $backend (diagnostic only; never use traced results as a perf gate)..." >&2
  if [[ "$backend" == reactor ]]; then
    GOMAXPROCS="$GOMAXPROCS" FRAMEWORK_EPOLL_WORKERS="$EPOLL_WORKERS" \
      "$OUT_DIR/transportstress" -backend "$backend" -connections "$CONNECTIONS" \
      -hold "$HOLD" -churn "$CHURN" -requests "$REQUESTS" \
      -concurrency "$CONCURRENCY" -upload-size "$UPLOAD_SIZE" -tls=false \
      -trace-profile "$OUT_DIR/$backend.trace" > "$OUT_DIR/$backend.json"
  else
    GOMAXPROCS="$GOMAXPROCS" "$OUT_DIR/transportstress" -backend "$backend" \
      -connections "$CONNECTIONS" -hold "$HOLD" -churn "$CHURN" \
      -requests "$REQUESTS" -concurrency "$CONCURRENCY" \
      -upload-size "$UPLOAD_SIZE" -tls=false \
      -trace-profile "$OUT_DIR/$backend.trace" > "$OUT_DIR/$backend.json"
  fi
  python3 "$ROOT/scripts/summarize-runtime-trace.py" "$OUT_DIR/$backend.trace" \
    > "$OUT_DIR/$backend.phases.md"
done

cat > "$OUT_DIR/README.txt" <<EOF
Standard and Reactor traces were captured in separate OS processes.
The Go runtime trace includes scheduling/syscall data; Reactor additionally
includes named request-path regions and dispatcher-worker enqueue/start events.
Trace instrumentation perturbs scheduling. Use these files for attribution only;
run scripts/transport-stress.sh without tracing for performance acceptance.
EOF
printf 'Trace artifacts written to %s\n' "$OUT_DIR"
