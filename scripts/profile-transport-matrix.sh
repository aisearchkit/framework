#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-diagnostics}"
GOMAXPROCS="${GOMAXPROCS:-2}"
EPOLL_WORKERS="${FRAMEWORK_EPOLL_WORKERS:-}"
DURATION="${DURATION:-15s}"
PARALLELISM="${PARALLELISM:-8}"
mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportprofile"
(cd "$ROOT" && go build -o "$BIN" ./cmd/transportprofile)

{
  echo "go=$(go version)"
  echo "uname=$(uname -a)"
  echo "cpu=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
  echo "gomaxprocs=$GOMAXPROCS"
  echo "epoll_workers=${EPOLL_WORKERS:-default}"
  echo "reactor_io_mode=default-dispatcher-owned"
  echo "duration=$DURATION"
  echo "parallelism=$PARALLELISM"
  echo "runner=${RUNNER_NAME:-local}"
  echo "commit=${GITHUB_SHA:-$(git -C "$ROOT" rev-parse HEAD)}"
} > "$OUT_DIR/environment.txt"

run_case() {
  local backend="$1" stats="$2" trace_mode="$3"
  local label="${backend}-stats-${stats}"
  local suffix="${trace_mode:+-trace}"
  local prefix="$OUT_DIR/${label}${suffix}"
  local port=18080
  [[ "$backend" == reactor ]] && port=18081
  [[ "$stats" == 1 ]] && export FRAMEWORK_EPOLL_STATS=1 || unset FRAMEWORK_EPOLL_STATS || true
  export GOMAXPROCS
  if [[ -n "$EPOLL_WORKERS" ]]; then
    export FRAMEWORK_EPOLL_WORKERS="$EPOLL_WORKERS"
  else
    unset FRAMEWORK_EPOLL_WORKERS || true
  fi
  # Measure the configured/default Dispatcher-owned Reactor path. Do not
  # inherit Worker-owned IO or Worker Poller settings from the shell.
  unset FRAMEWORK_EPOLL_WORKER_IO FRAMEWORK_EPOLL_WORKER_POLLER
  local -a trace_args=()
  [[ -n "$trace_mode" ]] && trace_args=(-trace "$prefix.trace")

  echo "Running $label${suffix} on port $port" >&2
  "$BIN" server --backend "$backend" --addr "127.0.0.1:$port" \
    --profile-prefix "$prefix" "${trace_args[@]}" >"$prefix.server.log" 2>&1 &
  local server_pid=$!
  cleanup() {
    if kill -0 "$server_pid" 2>/dev/null; then
      kill -TERM "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
    fi
  }
  trap cleanup RETURN
  local ready=0
  for _ in $(seq 1 150); do
    if grep -q '^READY ' "$prefix.server.log" && curl --silent --fail --output /dev/null "http://127.0.0.1:$port/health"; then
      ready=1; break
    fi
    if ! kill -0 "$server_pid" 2>/dev/null; then cat "$prefix.server.log" >&2; return 1; fi
    sleep 0.1
  done
  [[ "$ready" == 1 ]] || { cat "$prefix.server.log" >&2; return 1; }
  "$BIN" client --url "http://127.0.0.1:$port/health" --duration "$DURATION" \
    --parallelism "$PARALLELISM" | tee "$prefix.benchmark.json"
  kill -TERM "$server_pid"
  wait "$server_pid"
  trap - RETURN

  if [[ -n "$trace_mode" ]]; then
    go tool trace -pprof=sched "$prefix.trace" > "$prefix.sched.pprof"
    go tool pprof -top -nodecount=40 "$BIN" "$prefix.sched.pprof" > "$prefix.sched.top.txt"
    python3 "$ROOT/scripts/summarize-runtime-trace.py" "$prefix.trace" > "$prefix.trace.summary.md"
  else
    go tool pprof -top -nodecount=40 "$BIN" "$prefix.cpu.pprof" > "$prefix.cpu.top.txt"
    go tool pprof -raw "$BIN" "$prefix.cpu.pprof" > "$prefix.cpu.raw.txt"
  fi
}

# Four untraced CPU-profile cases: same runner, same binary, same workload.
# Reverse backend order for the second stats pair to reduce systematic drift.
for stats in 0 1; do
  if [[ "$stats" == 0 ]]; then
    backends=(standard reactor)
  else
    backends=(reactor standard)
  fi
  for backend in "${backends[@]}"; do
    run_case "$backend" "$stats" ""
  done
done
# Four separate traced cases. Reverse the first pair's order relative to the
# untraced matrix. Trace-on results are attribution-only, never acceptance data.
for stats in 0 1; do
  if [[ "$stats" == 0 ]]; then
    backends=(reactor standard)
  else
    backends=(standard reactor)
  fi
  for backend in "${backends[@]}"; do
    run_case "$backend" "$stats" trace
  done
done

cat > "$OUT_DIR/README.txt" <<'TXT'
Eight isolated server-process samples were captured sequentially on one runner.
Backend order is alternated across stats pairs to reduce sequential runner drift.
The four non-traced runs contain raw CPU profiles and benchmark JSON. The four
trace runs contain raw Go execution traces, scheduler-delay pprof files, parsed
runtime trace events and benchmark JSON. All cases use the same Go binary,
GOMAXPROCS, worker count, client parallelism and duration.

The Standard stats=0/1 pair controls for environment differences; Reactor
stats=0/1 measures FRAMEWORK_EPOLL_STATS instrumentation overhead. Trace-on
samples are diagnostic only and are not valid performance-gate measurements.
Scheduler-delay profiles are derived from execution traces and are not CPU
profiles. Queue residence is not itself Worker runnable latency; use the
Worker goroutine Waiting -> Runnable -> Running transitions in the raw trace.

The Reactor stats=1 log additionally reports write_queue_enqueues (successful
per-connection queue insertions), write_queue_coalesced (duplicate insertions
suppressed by writeQueued), write_queue_batches and write_queue_batch_conns
(non-empty dispatcher batches and total connections drained), write_copy_bytes
(bytes appended into the output buffer), write_queue_wait_ns (summed enqueue-to
dispatcher-drain residence), and eventfd_write_calls/eventfd_read_calls
(successful syscall invocations). Divide counters by benchmark requests for
per-request values. Queue wait is an aggregate residence-time sum, not end-to-end
request latency. The default Reactor mode is Dispatcher-owned IO; Worker-owned
IO and Worker Poller environment flags are explicitly unset for every case.
TXT
