#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-profiles}"
BENCHTIME="${BENCHTIME:-20s}"
PARALLELISM="${PARALLELISM:-32}"
mkdir -p "$OUT_DIR"
BIN="$OUT_DIR/transportprofile"

(cd "$ROOT" && go build -o "$BIN" ./cmd/transportprofile)

for backend in standard reactor; do
  prefix="$OUT_DIR/$backend"
  port=18080
  [[ "$backend" == reactor ]] && port=18081
  address="127.0.0.1:$port"
  server_log="$prefix.server.log"
  echo "Profiling server-only $backend transport ($BENCHTIME, parallelism=$PARALLELISM)..." >&2
  FRAMEWORK_EPOLL_STATS=1 "$BIN" server --backend "$backend" --addr "$address" --profile-prefix "$prefix" >"$server_log" 2>&1 &
  server_pid=$!
  cleanup() {
    if kill -0 "$server_pid" 2>/dev/null; then
      kill -TERM "$server_pid" 2>/dev/null || true
      wait "$server_pid" 2>/dev/null || true
    fi
  }
  trap cleanup EXIT
  ready=0
  for _ in $(seq 1 100); do
    if grep -q '^READY ' "$server_log" && curl --silent --fail --output /dev/null "http://$address/health"; then
      ready=1
      break
    fi
    if ! kill -0 "$server_pid" 2>/dev/null; then
      cat "$server_log" >&2
      exit 1
    fi
    sleep 0.1
  done
  if [[ "$ready" != 1 ]]; then
    echo "server did not become ready: $backend" >&2
    cat "$server_log" >&2
    exit 1
  fi
  "$BIN" client --url "http://$address/health" --duration "$BENCHTIME" --parallelism "$PARALLELISM" | tee "$prefix.benchmark.txt"
  kill -TERM "$server_pid"
  wait "$server_pid"
  trap - EXIT

  for kind in cpu mem block mutex; do
    profile="$prefix.$kind.pprof"
    [[ -s "$profile" ]] || continue
    go tool pprof -top -nodecount=40 "$BIN" "$profile" > "$prefix.$kind.top.txt"
    go tool pprof -raw "$BIN" "$profile" > "$prefix.$kind.raw.txt"
    python3 "$ROOT/scripts/profile-flamegraph.py" "$prefix.$kind.raw.txt" "$prefix.$kind.flamegraph.svg"
    if [[ "$kind" == "mem" ]]; then
      go tool pprof -top -sample_index=alloc_space -nodecount=40 "$BIN" "$profile" > "$prefix.alloc_space.top.txt"
      go tool pprof -raw -sample_index=alloc_space "$BIN" "$profile" > "$prefix.alloc_space.raw.txt"
      python3 "$ROOT/scripts/profile-flamegraph.py" "$prefix.alloc_space.raw.txt" "$prefix.alloc_space.flamegraph.svg"
    fi
    if command -v dot >/dev/null 2>&1; then
      go tool pprof -svg "$BIN" "$profile" > "$prefix.$kind.callgraph.svg" 2>"$prefix.$kind.svg.log" || true
    fi
  done
done

cat > "$OUT_DIR/README.txt" <<'README_END'
CPU, heap, block and mutex profiles are captured from the server process only.
The load generator runs as a separate OS process, so client fasthttp and client
syscall costs do not contaminate server profiles. Each backend has a separate
server process and a separate client run. Client request counts and errors are
recorded in *.benchmark.txt. Heap profiles include in-use and alloc-space views.
Open flamegraphs.html to browse all generated SVGs in one standalone report.
README_END
python3 "$ROOT/scripts/build-flamegraph-report.py" "$OUT_DIR"
printf 'Server-only profiles written to %s\n' "$OUT_DIR"
