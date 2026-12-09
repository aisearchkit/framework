#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$ROOT/artifacts/transport-profiles}"
BENCHTIME="${BENCHTIME:-20s}"
PARALLELISM="${PARALLELISM:-32}"
mkdir -p "$OUT_DIR"

for backend in standard reactor; do
  prefix="$OUT_DIR/$backend"
  echo "Profiling $backend transport ($BENCHTIME, parallelism=$PARALLELISM)..." >&2
  (
    cd "$ROOT"
    go test ./httpx/transport -run '^$' \
      -bench "BenchmarkHTTPTransportParallel/$backend/parallelism_$PARALLELISM$" \
      -benchtime="$BENCHTIME" -count=1 -cpu=2 \
      -cpuprofile="$prefix.cpu.pprof" \
      -memprofile="$prefix.mem.pprof" \
      -blockprofile="$prefix.block.pprof" -blockprofilerate=1 \
      -mutexprofile="$prefix.mutex.pprof" -mutexprofilefraction=1
  ) | tee "$prefix.benchmark.txt"
  for kind in cpu mem block mutex; do
    profile="$prefix.$kind.pprof"
    [[ -s "$profile" ]] || continue
    go tool pprof -top -nodecount=40 "$profile" > "$prefix.$kind.top.txt"
    go tool pprof -raw "$profile" > "$prefix.$kind.raw.txt"
    python3 "$ROOT/scripts/profile-flamegraph.py" "$prefix.$kind.raw.txt" "$prefix.$kind.flamegraph.svg"
    if [[ "$kind" == "mem" ]]; then
      go tool pprof -top -sample_index=alloc_space -nodecount=40 "$profile" > "$prefix.alloc_space.top.txt"
      go tool pprof -raw -sample_index=alloc_space "$profile" > "$prefix.alloc_space.raw.txt"
      python3 "$ROOT/scripts/profile-flamegraph.py" "$prefix.alloc_space.raw.txt" "$prefix.alloc_space.flamegraph.svg"
    fi
    if command -v dot >/dev/null 2>&1; then
      go tool pprof -svg "$profile" > "$prefix.$kind.callgraph.svg" 2>"$prefix.$kind.svg.log" || true
    fi
  done
done

cat > "$OUT_DIR/README.txt" <<EOF
Profiles are isolated by backend and captured in separate test processes.
Files include CPU, heap, block, mutex pprof data, top reports, raw symbolized
stacks, self-contained SVG flame graphs, and pprof call graphs. Heap profiles
include both in-use and alloc-space flame graphs to distinguish retained memory
from allocation churn.
Open flamegraphs.html to browse every generated SVG embedded in one standalone HTML report. Individual *.cpu.flamegraph.svg and *.mem.flamegraph.svg files are also retained. For interactive analysis run: go tool pprof -http=:0 <binary> <profile>.
EOF
python3 "$ROOT/scripts/build-flamegraph-report.py" "$OUT_DIR"
printf 'Profiles written to %s\n' "$OUT_DIR"
