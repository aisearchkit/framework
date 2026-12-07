# Performance methodology and baseline

> Historical note: the initial socket-level and connection-lifecycle sections
> below measure the first `Netpoll + ServeConn` adapter. That implementation
> has been replaced. The current native Netpoll Reactor measurements and
> compatibility boundaries are recorded in the final section.

## Reproducibility

Run benchmarks on an otherwise idle machine. Record Go version, OS/architecture,
CPU model, available CPU quota, GOMAXPROCS, command, and at least three runs.
Use the same client, payload, keep-alive policy, server settings, and machine for
all backend comparisons. Do not compare results from different hosts as if they
were controlled A/B measurements.

Commands:

```sh
# In-process dispatch only; excludes socket I/O.
go test ./httpx -run '^$' -bench 'Benchmark(Handler|BareFasthttp|FrameworkNoContent)$' -benchmem -count=5

# End-to-end TCP, keep-alive, one benchmark caller.
go test ./httpx/transport -run '^$' -bench '^BenchmarkHTTPTransport$' -benchtime=2s -benchmem -count=5

# End-to-end TCP with 2, 8, and 32 parallel caller goroutines per P.
go test ./httpx/transport -run '^$' -bench '^BenchmarkHTTPTransportParallel$' -benchtime=3s -benchmem -count=5 -cpu=1,2,4

# CPU, block, and mutex profiles for equivalent sequential static-route tests.
make bench-http-profile

# Buffered uploads (64 KiB/1 MiB) and 1 MiB streaming request bodies.
go test ./httpx/transport -run '^$' -bench '^BenchmarkHTTPUpload$' -benchtime=2s -benchmem -count=5

# Connection lifecycle stress tests (idle keep-alive, churn, slow clients, uploads).
go test ./httpx/transport -run '^TestConnectionLifecycleStress$' -count=3 -timeout=5m

# Resource cost of 128 simultaneously idle keep-alive connections.
go test ./httpx/transport -run '^$' -bench '^BenchmarkIdleKeepAliveResourceCost$' -benchtime=3s -benchmem -count=5

# All microbenchmarks.
go test -run '^$' -bench=. -benchmem ./...
```

The socket benchmarks compare bare fasthttp and the framework's static 204 and
JSON handlers over the Standard and Reactor transports. The parallel benchmark
measures 2, 8, and 32 concurrent caller goroutines per P (selected by its
parallelism factor). These are localhost TCP microbenchmarks, not production
load tests. Upload benchmarks currently cover only single-client,
64 KiB/1 MiB localhost bodies; they do not cover production-scale uploads,
concurrent streaming, slow readers/writers, TLS, cross-host network latency,
or p50/p95/p99 distributions. Use a dedicated load tool and deployment-like
environment for those cases. The connection lifecycle stress suite adds bounded
functional/resource checks for 160 simultaneous idle keep-alive sockets, 600
connection create/request/close cycles, slow uploads alongside fast requests,
24 concurrent 256 KiB uploads, and a slow response reader. It records goroutine
and heap deltas for the idle-connection case. The corresponding idle-connection
benchmark reports steady-state goroutines, heap bytes, and the number of held
connections; these are process-wide measurements and should be compared on the
same host with the same Go version and CPU quota.

Report at least throughput, latency distribution, CPU, RSS/heap, goroutine
count, allocations, and behavior under slow clients and large bodies. Include
connection reuse and concurrency settings. Use `benchstat` to compare repeated
runs; do not infer wins from one run.

## Initial socket-level baseline

Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254 host, container-visible
`nproc=2`. The CPU model reports 24 cores, but this container sees only two
processors. Commands and results were collected on 2026-12-07. Values below are
medians of three runs; `ns/op` is one complete localhost HTTP request/response.

### Sequential caller (`-benchtime=2s -count=3`)

| Scenario | Standard | Reactor | Reactor delta |
|---|---:|---:|---:|
| Bare fasthttp 204 | 22.29 us/op | 34.53 us/op | +55% slower |
| Framework static route 204 | 21.38 us/op | 34.96 us/op | +64% slower |
| Framework JSON | 22.27 us/op | 34.07 us/op | +53% slower |

All scenarios reported 0 allocs/op except JSON, which reported 32 B/op and
2 allocs/op on both backends. The initial one-second smoke run showed the same
trend. The repeated results confirm that the initial Reactor-to-`ServeConn`
adapter was slower for sequential localhost requests.

### Parallel callers (`-benchtime=3s -count=3 -cpu=1,2,4`)

Framework static 204 results:

| GOMAXPROCS (`-cpu`) | Standard | Reactor | Observation |
|---:|---:|---:|---|
| 1 | 21.92 us/op | 165.44 us/op | Reactor severely regresses |
| 2 | 18.84 us/op | 13.52 us/op | Reactor faster in this run |
| 4 | 11.91 us/op | 14.94 us/op | Reactor slower |

Parallel results are scheduler- and contention-sensitive. In particular, the
large Reactor regression at one P and its mixed results at two/four P mean this
adapter is not a predictable general-purpose performance improvement.
Do not change the default based on the one favorable `-cpu=2` data point.

### Uploads (`-benchtime=2s -count=3`)

| Scenario | Standard | Reactor selection | Observation |
|---|---:|---:|---|
| Buffered 64 KiB | 40.28 us/op | 63.53 us/op | Reactor about 58% slower |
| Buffered 1 MiB | 221.16 us/op | 229.72 us/op | Reactor about 4% slower |
| Streaming 1 MiB | 370.52 us/op | 387.50 us/op | Reactor transparently falls back to Standard; small run variance |

Streaming mode intentionally uses the same Standard transport for both selected
configurations. This verifies the fallback path, not a Reactor-vs-Standard
performance difference. These upload benchmarks reuse one local client
connection and report client-side allocations; they do not measure server RSS,
retained per-connection buffers, concurrent uploads, or slow receivers. Those
need a dedicated load test before drawing memory-safety conclusions.

## Current conclusion

- `transport.Standard` remains the default and reference baseline.
- The initial ServeConn Reactor adapter had no repeatable general-purpose performance win:
  it is slower sequentially and for 64 KiB uploads, with mixed parallel results.
- The adapter preserves fasthttp protocol handling but still runs blocking
  `ServeConn` per accepted connection; it is not a native non-blocking
  fasthttp engine.
- Before optimizing Reactor, profile CPU and scheduler behavior and compare
  against a direct fasthttp listener under identical conditions.
- Do not make performance claims until large-body memory, concurrency,
  connection churn, tail latency, and production-like load are measured.

## Existing in-process microbenchmarks

The HTTP microbenchmarks separate a bare fasthttp handler from framework route
dispatch. They do not include socket I/O, TLS, client concurrency, or the
transport backend. Keep them as diagnostics for framework overhead, not as
end-to-end throughput claims.


## Reactor profiling findings (2026-12-07)

The parallel benchmark now varies caller concurrency independently from
GOMAXPROCS. On the two-P container, three 4-second runs produced these median
static 204 results:

| Caller goroutines | Standard | Reactor | Reactor delta |
|---:|---:|---:|---:|
| 2 (parallelism 1) | 19.28 us/op | 13.44 us/op | 30% faster |
| 8 (parallelism 4) | 17.12 us/op | 12.86 us/op | 25% faster |
| 32 (parallelism 16) | 12.15 us/op | 12.61 us/op | 4% slower |

This is a repeatable favorable region for Reactor on this specific two-P
localhost setup, not a general win. A scheduler-width sweep showed Reactor at
about 161 us/op with `-cpu=1` and parallelism 1, versus Standard at 22 us/op;
with `-cpu=4`, Reactor was 15.4 us/op versus Standard at 11.1 us/op for that
same factor. The container exposes two processors, so `-cpu=4` is oversubscribed,
but the one-P regression is still a significant portability/scaling warning.

CPU profiles for sequential static requests were dominated by kernel syscalls
on both implementations (about 72% of Reactor samples and 85% of Standard
samples in these runs). Reactor's profile additionally shows the adapter path
through `netpoll.Connection.Write`/`flush` and `sendmsg`; `ServeConn` is still
called synchronously from Netpoll's request callback. The block profile shows
the callback's `ServeConn` waiting in `netpoll.Connection.Read` / `waitRead`
while a keep-alive connection waits for its next request. In other words, the
current adapter is not a fully asynchronous HTTP engine: a Netpoll callback
worker remains occupied for the lifetime of each active keep-alive connection.

Changing Netpoll's global runner from its default gopool to goroutine-per-callback
was also measured experimentally; it did not improve the sequential benchmark.
The library-level global runner is not a safe per-App tuning point, so the
framework will not mutate it to chase this result.

### Engineering decision

- Keep Standard as the default.
- Keep Reactor explicitly experimental; do not describe it as generally faster.
- Reactor may be worth a separately documented opt-in for some concurrent,
  Linux, two-P workloads, but the crossover depends heavily on scheduler width
  and caller concurrency.
- Do not attempt micro-optimizations around `ServeConn` and claim this is now a
  native event-driven HTTP server. A meaningful next step would require an
  adapter that lets fasthttp's protocol parser consume asynchronous netpoll
  buffers without blocking one callback worker per keep-alive connection, or
  an explicit decision to use a different HTTP engine. That is a larger
  architectural change and needs its own prototype and benchmark gate.
- The first lifecycle stress suite now covers idle keep-alive, connection churn,
  slow uploads, concurrent buffered uploads, and slow response readers. Passing
  these bounded functional tests is not proof of production-scale resource
  efficiency: run the idle-connection resource benchmark repeatedly and collect
  RSS, FD count, CPU, and p50/p95/p99 latency under deployment-like load.
- TLS, long-duration soak, larger connection populations, and multi-quota host
  measurements remain outstanding before any decision to retain, redesign, or
  narrow Reactor.

## Connection lifecycle stress baseline (2026-12-07)

The first bounded lifecycle suite passes on both Standard and Reactor:

- 160 simultaneous idle HTTP/1.1 keep-alive connections, followed by a second
  request on every existing socket;
- 600 sequential create/request/close cycles;
- a slowly uploaded request concurrent with a fast request;
- 24 concurrent 256 KiB buffered uploads and a slow response reader concurrent
  with a fast request.

The 160-connection test observed a process goroutine delta of +161 for
Standard and +159 for Reactor in this run. Both implementations therefore
still have approximately one goroutine per active idle connection in this
adapter arrangement. Heap deltas from this test are not treated as comparable
because both backends run sequentially in one test process.

A short resource benchmark (`-benchtime=1s -count=2`) with 128 held idle
connections reported:

| Metric | Standard | Reactor |
|---|---:|---:|
| Goroutines (process-wide) | 146–150 | 151 |
| HeapAlloc after GC (process-wide) | 1.79–1.82 MB | 3.96 MB |
| Reused keep-alive request | 21.2–23.0 us/op | 42.0–50.2 us/op |

This is an exploratory two-run result on the same Linux/amd64, two-P container,
not a production-scale conclusion or an isolated per-connection allocation
measurement. The Reactor benchmark ran after Standard in the same process, so
process-wide heap/goroutine values can retain runtime and allocator history.
Nevertheless, the measurements show no idle-connection advantage for the
initial ServeConn adapter: goroutine counts are essentially unchanged, while
observed heap and request latency are higher. Repeat in separate processes and
at larger connection counts before making a final transport decision.

The slow-client and concurrent-upload cases currently validate bounded
functional isolation, not throughput or tail-latency SLOs. Follow-up work must
measure RSS, open file descriptors, CPU, and p50/p95/p99 under longer soak tests,
including TLS and streaming uploads, before deciding whether Reactor should be
retained, redesigned, or restricted to a narrow opt-in workload.

### Isolated connection lifecycle and load harness

For process-isolated backend comparisons, run:

```sh
make bench-http-lifecycle
```

The harness builds `cmd/transportstress` once, then starts a fresh operating-system
process for every backend and connection population. This isolates both backend
runs and the 512/1024/4096 connection scales from one another. By default it
opens 512, 1024, and 4096 simultaneous idle keep-alive connections, holds each
population for 30s, reuses every socket, performs 5000 create/request/close cycles, runs 10000
concurrent keep-alive requests at concurrency 64, and sends 64 concurrent
1 MiB chunked streaming uploads. It repeats the request and streaming-upload
workloads over TLS. Per-run output is written to
`/tmp/framework-transport-stress/{backend}-{connections}-run{n}.json`; aggregated
backend results are written to `standard.json` and `reactor.json`. Set `RUNS=2`
or higher to repeat each independent process run.

The JSON includes Go version, OS/architecture, CPU model, NumCPU, GOMAXPROCS,
process-wide RSS, HeapAlloc/HeapSys, goroutines and open file descriptors, plus
deltas from the no-idle-connection baseline. The process hosts both the server
and load-generating client, so absolute RSS/heap/FD figures include both sides;
the same client implementation and workload are used in each isolated backend
process. Every connection scale also runs in a fresh process, so its baseline
starts without leftovers from a previous scale.
`heap_mib_per_connection_including_client` is explicitly a combined process estimate, not a server-only allocation claim. Linux `/proc` is required
for RSS, CPU model and FD measurements. Environment overrides include
`CONNECTIONS`, `HOLD`, `CHURN`, `REQUESTS`, `CONCURRENCY`, `UPLOAD_SIZE`,
`TLS`, and `OUT_DIR`.

The harness forces HTTP/1.1 chunked request bodies and validates that fasthttp
actually exposes `Request.IsBodyStream()` before consuming the body stream.
Reactor's existing `StreamRequestBody` and TLS fallback behavior is recorded:
those workloads exercise the Standard serving path for either selected backend
and must not be presented as Reactor performance wins.

### Isolated stress measurements (2026-12-07)

Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254 host, container-visible
NumCPU=2 and GOMAXPROCS=2. Standard and Reactor were each run in fresh OS
processes; each connection scale was also a fresh process. The primary sweep
held each population open for 30 seconds. Every workload reported zero errors.
The process runs both server and client, so RSS/HeapAlloc include both sides;
all comparisons use the same client workload.

#### Idle keep-alive resource cost

| Backend | Idle connections | Goroutines (delta) | HeapAlloc delta | RSS delta | Open FD delta |
|---|---:|---:|---:|---:|---:|
| Standard | 512 | 516 (+513) | 8.18 MB | 12.21 MB | 1024 |
| Reactor | 512 | 516 (+513) | 15.91 MB | 18.12 MB | 1024 |
| Standard | 1024 | 1028 (+1025) | 16.35 MB | 23.65 MB | 2048 |
| Reactor | 1024 | 1028 (+1025) | 31.66 MB | 35.11 MB | 2048 |
| Standard | 4096 | 4100 (+4097) | 65.40 MB | 92.02 MB | 8192 |
| Reactor | 4096 | 4100 (+4097) | 126.24 MB | 137.29 MB | 8192 |

The goroutine count scales one-for-one with accepted idle connections for both
implementations. Reactor does not reduce this cost. At 4096 connections its
process HeapAlloc delta is about 1.93x Standard and RSS delta about 1.49x. Open
FD deltas are essentially two sockets per connection (client and server), with
three additional process FDs visible in the Reactor run. These results directly
contradict the expectation that the current adapter makes many idle
keep-alive connections cheaper.

#### Three-run repeat at 4096 idle connections

A second experiment ran three independent processes per backend, holding 4096
connections for 10 seconds in each run. Median results:

| Metric | Standard | Reactor | Reactor change |
|---|---:|---:|---:|
| HeapAlloc delta | 65.44 MB | 126.31 MB | +93% |
| RSS delta | 92.07 MB | 136.80 MB | +49% |
| Goroutines | 4100 | 4100 | no reduction |
| Open FD delta | 8192 | 8192 | same |
| 5000 connection churn | 0.610 s | 0.713 s | 17% slower |
| Keep-alive throughput | 61,236 req/s | 45,552 req/s | 26% lower |
| Request p50 | 0.974 ms | 1.269 ms | 30% higher |
| Request p95 | 1.829 ms | 2.860 ms | 56% higher |
| Request p99 | 3.381 ms | 4.308 ms | 27% higher |

The three runs show stable memory overhead and a consistent latency/throughput
regression for Reactor. Throughput varied between runs, so the table reports
medians, not the best result.

#### TLS and streaming uploads

The harness also exercised 10,000 keep-alive requests and 64 concurrent 1 MiB
chunked streaming uploads over both plain TCP and TLS. All completed with zero
errors. However, the current Reactor explicitly falls back to Standard when
`StreamRequestBody` is enabled and when the listener is TLS; therefore these
measurements validate fallback correctness and workload behavior, not a Reactor
performance comparison. One-run 4096-connection results were:

| Workload | Standard | Reactor selection | Interpretation |
|---|---:|---:|---|
| TLS request throughput | 28,592 req/s | 26,499 req/s | Both use Standard fallback |
| Plain streaming upload throughput | 1,358 req/s | 1,452 req/s | Both use Standard fallback |
| TLS streaming upload throughput | 519 req/s | 405 req/s | Both use Standard fallback |

These fallback deltas are run noise and must not be attributed to Reactor. The
non-TLS, non-streaming keep-alive workload is the valid Reactor A/B comparison.

#### Decision for the initial ServeConn adapter (superseded by native Reactor below)

The initial ServeConn Reactor adapter should not be optimized incrementally or
promoted as a general-purpose performance option. It adds roughly 93% heap cost at 4096
idle connections, does not reduce goroutine count, and is materially slower in
three repeated keep-alive load runs. Keep Standard as the default. Retain
Reactor only as an explicitly experimental implementation while deciding
whether there is a concrete supported niche that justifies its maintenance.

The native implementation and its updated measurements are documented below;
the preceding conclusion applies only to the original `ServeConn` adapter.


## Native Netpoll Reactor prototype (2026-12-07)

The original `Netpoll + fasthttp.ServeConn` adapter was replaced by a native
HTTP/1.x event-driven connection loop. `OnRequest` consumes the bytes currently
available in `netpoll.Reader`, keeps incomplete request data in per-connection
state, and returns when it needs another read event. Complete requests are
parsed with fasthttp's public `RequestHeader.Read` and `Request.ContinueReadBody`;
request bodies are consumed directly from Netpoll where possible. The existing
`fasthttp.RequestHandler` is invoked using a per-connection `RequestCtx`, and responses are
written through `netpoll.Writer`. No `ServeConn` call remains in the native
path.

### Idle connection lifecycle

Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254 host, container-visible
NumCPU=2 and GOMAXPROCS=2. Each backend and connection population ran in a
fresh OS process. The client workload is in the same process, so HeapAlloc and
RSS deltas include both client and server. One 5-second idle hold was used per
population.

| Idle connections | Standard goroutines | Native Reactor goroutines | Standard HeapAlloc delta | Reactor HeapAlloc delta | Standard RSS delta | Reactor RSS delta |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 516 | 4 | 7.8 MiB | 9.7 MiB | 11.5 MiB | 9.7 MiB |
| 1,024 | 1,028 | 4 | 15.6 MiB | 19.5 MiB | 22.5 MiB | 18.7 MiB |
| 4,096 | 4,100 | 4 | 62.4 MiB | 77.6 MiB | 87.4 MiB | 70.5 MiB |

Both backends held the same client/server socket count (two FDs per connection
in the process-wide measurement). The native Reactor reduces idle goroutines
from approximately one per connection to a small fixed runtime baseline. RSS
was lower in these runs, but HeapAlloc remained higher by about 24% at 4,096
connections. This indicates that Netpoll's per-connection buffers/state still
have a heap cost; the win is not free memory elimination.

### Parallel request benchmark

`BenchmarkHTTPTransportParallel`, three runs, `-benchtime=3s -cpu=2`. Values
below are medians of the latest run set. Parallelism is the benchmark's
parallel caller factor multiplied by the two visible Ps.

| Parallelism factor | Caller goroutines | Standard | Native Reactor | Reactor delta |
|---:|---:|---:|---:|---:|
| 1 | 2 | 19.56 us/op | 19.42 us/op | ~1% faster |
| 4 | 8 | 17.04 us/op | 14.00 us/op | ~18% faster |
| 16 | 32 | 11.92 us/op | 13.63 us/op | ~14% slower |

The result is workload- and scheduler-dependent. Reactor's strongest region in
this test is moderate concurrency, not the highest caller count. Do not
extrapolate the result to other CPU quotas or production network topologies.

### End-to-end stress and buffered uploads

A separate-process stress run with 512 idle connections, 10,000 requests,
64 concurrent clients, 1,000 churn cycles, and three runs reported zero errors.
The medians were 51.1k requests/s for Standard and 44.7k for Reactor (about
12.5% lower for Reactor). Reactor p50 was 1.27 ms versus 1.07 ms for Standard;
p95 was 3.12 ms versus 2.91 ms, and p99 was 5.00 ms versus 4.40 ms. Connection
churn took 0.151 s versus 0.138 s. All requests completed without errors. The
result confirms that eliminating idle goroutines does not guarantee higher
throughput under every load shape.

Buffered upload microbenchmarks also remain a weakness of the current native
path. Three-run medians:

| Buffered upload | Standard | Native Reactor | Reactor overhead |
|---|---:|---:|---:|
| 64 KiB | 45.9 us/op, 0 B/op | 86.0 us/op, 77 KiB/op | ~87% slower |
| 1 MiB | 228.8 us/op, 0 B/op | 675.3 us/op, 1.5 MiB/op | ~195% slower |

`StreamRequestBody` uses Standard fallback by design; the 1 MiB streaming
fallback medians were 394.0 us/op for Standard and 396.4 us/op for the Reactor
selection (both execute Standard). TLS and streaming fallback measurements are
correctness checks, not Reactor performance wins.

### Compatibility and engineering boundary

Native Reactor currently supports HTTP/1.x, fragmented requests, pipelining,
Content-Length/chunked buffered bodies, `Expect: 100-continue`, Keep-Alive,
read/idle/write timeouts, connection limits, and streamed responses. It falls
back to Standard for TLS, streaming request bodies, and fasthttp server hooks
that require its private connection loop, including custom `ReadBufferSize`,
TCP keepalive settings, `LazyRequestTime`, and specialized error logging.
`RequestCtx.Hijack`, `TimeoutError*`, server-shutdown cancellation through
`RequestCtx.Done`/`Err`, and standard per-connection
`ConnID`/`ConnTime`/`ConnRequestNum` semantics are not supported in native mode. Standard remains the default; Reactor is
experimental and should be selected only when idle-connection goroutine
reduction is valuable enough to justify the compatibility and workload tradeoffs.

### Earlier native-path optimization validation (superseded below)

The parser/response hot path was tightened after profiling:

- Reuse the incremental `bytes.Reader` stored in connection state instead of
  allocating one for every request.
- Retain and compact the per-connection pending-byte capacity across keep-alive
  requests rather than dropping it after each completed request.
- Reuse one connection-owned Netpoll writer adapter so `bufio.Writer.Reset`
  does not allocate an escaping adapter for every response.
- Reset the connection timeout timer instead of allocating a new timer for each
  request.

The focused bare-204 benchmark allocation count fell from 5 allocs/op and
192 B/op to 2 allocs/op and 48 B/op. With the optional CloudWeGo goroutine pool
selected by `USE_CLOUDWEGO_GOPOOL=true`, it measured 1 alloc/op and 32 B/op;
that switch configures Netpoll's process-global runner and is not enabled by
the framework automatically.

A fresh isolated-process stress sweep used 512/1024/4096 idle connections,
5-second holds, 1,000 churn cycles, 10,000 keep-alive requests, 64 concurrent
clients, and no TLS. Every workload completed with zero errors:

| Metric at 4096 idle connections | Standard | Native Reactor |
|---|---:|---:|
| Goroutines | 4,100 | 4 |
| HeapAlloc delta | 62.4 MiB | 78.2 MiB |
| RSS delta | 87.5 MiB | 70.8 MiB |
| Churn 1,000 connections | 0.116 s | 0.144 s |
| Keep-alive throughput | 56.4k req/s | 45.6k req/s |
| Request p50 | 1.03 ms | 1.31 ms |
| Request p95 | 2.15 ms | 2.80 ms |
| Request p99 | 3.93 ms | 3.52 ms |

The idle-goroutine objective is met, and RSS is lower in this run, but
HeapAlloc remains about 25% higher. The 64-client HTTP workload is about 19%
slower and p95 is about 30% higher; churn is also slower. These are single-run
measurements and should be repeated before drawing conclusions about small
latency differences.

The latest `-cpu=2` transport benchmarks show the same tradeoff. Bare 204
requests measured 21.6-24.1 us/op on Standard and 36.5-38.4 us/op on Reactor;
framework static 204 measured 21.3-22.0 us/op versus 37.0-39.6 us/op. At higher
parallelism the gap narrows and Reactor can match or slightly beat Standard,
but this is not a universal throughput win. Buffered uploads remain slower on
Reactor (64 KiB: 67.4 us vs 37.4 us; 1 MiB: 288.5 us vs 245.7 us).

Conclusion: the native implementation solves the original one-goroutine-per-
idle-connection failure mode, but it has not solved general request-throughput
performance. Keep Standard as the default. Reactor remains an experimental
high-idle-connection option; do not market it as a faster general-purpose HTTP
transport. Further throughput work must focus on Netpoll callback scheduling
and its write/flush path, with the same isolated A/B harness as the acceptance
gate.

### Final scheduler and write-path pass (2026-12-07)

The final pass reused `RequestCtx` per connection, removed the extra
`context.WithValue` allocation from Netpoll's per-connection callback context,
and tuned the native write adapter. Responses that fit in one `bufio.Writer`
flush use `Connection.Write` to combine append and flush; larger responses stay
in the LinkBuffer and are flushed once. Streamed responses retain per-chunk
flush semantics. A trial that copied large response bodies through
`Connection.Write` regressed 1 MiB response throughput and was discarded.

The Netpoll CPU/allocation profile still identifies callback scheduling as the
largest remaining cost. In the parallel-factor-4 profile, 87% of sampled
allocation space was under `netpoll.connection.onProcess` / its runner path;
`bytedance/gopkg` worker execution accounted for about 29% of total sampled
allocation space. The application parser and handler were not the dominant
allocation sources. Alternative runners were tested in isolated processes:
direct goroutine dispatch and CloudWeGo's pool were slower or less consistent
than the default. A bounded fixed-worker runner improved some runs but did not
reliably reach Standard throughput, so it remains a benchmark-harness-only
experiment and is not installed as a framework default.

#### Final 4096-connection stress A/B

Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254, two visible Ps,
`GOMAXPROCS=2`, Netpoll buffer settings were later found not to be explicitly passed by the
stress wrapper in this historical run; the library defaults (8 KiB initial
buffer / 4 KiB LinkBuffer node minimum) were in effect. Standard and Reactor
ran in separate processes with 4,096 idle Keep-Alive connections,
5-second hold, 10,000 requests, 64 concurrent clients, no TLS, and two runs.
No churn was included in this particular run to isolate steady-state request
throughput; a separate three-run sweep with 1,000 churn cycles is retained
above as the connection-churn measurement. Every request completed without
errors.

| Metric | Standard | Reactor | Reactor delta |
|---|---:|---:|---:|
| Goroutines | 4,100 | 4 | -99.9% |
| HeapAlloc delta | 62.38 MiB | 58.47 MiB | -6.3% |
| RSS delta | 87.69 MiB | 65.73 MiB | -25.0% |
| 64-client throughput | 57.53k req/s | 48.36k req/s | -15.9% |
| p50 | 1.04 ms | 1.24 ms | +19% |
| p95 | 2.03 ms | 2.67 ms | +31% |
| p99 | 3.09 ms | 3.95 ms | +28% |

The idle-resource goals are met, but 64-client throughput and tail-latency
acceptance criteria are still not met. The separate 1,000-churn sweep measured
about 0.13 s for Standard and 0.15 s for Reactor at 4,096 idle connections.

#### Latest transport microbenchmarks

Medians of three localhost runs (`-benchtime=2s -count=3 -cpu=2`). The
benchmark did not set buffer overrides, so Netpoll library defaults (8 KiB
initial buffer / 4 KiB LinkBuffer node minimum) were in effect:

| Workload | Standard | Reactor | Observation |
|---|---:|---:|---|
| Bare sequential 204 | 21.11 us/op | 37.02 us/op | Reactor 75% slower |
| Framework static 204 | 21.34 us/op | 33.40 us/op | Reactor 57% slower |
| Framework JSON | 22.42 us/op | 35.16 us/op | Reactor 57% slower |
| Parallel factor 1 | 17.88 us/op | 17.69 us/op | Approximately even |
| Parallel factor 4 | 15.91 us/op | 11.84 us/op | Reactor 26% faster |
| Parallel factor 16 | 10.78 us/op | 12.07 us/op | Reactor 12% slower |
| Buffered upload 64 KiB | 40.80 us/op | 59.44 us/op | Reactor 46% slower |
| Buffered upload 1 MiB | 225.21 us/op | 212.94 us/op | Reactor 5% faster |

The result remains workload- and concurrency-dependent. In particular, the
64-client end-to-end test does not reproduce the microbenchmark's factor-4
advantage. Keep Standard as the default. Reactor currently provides a
substantial idle-connection resource reduction, but it is not yet a
throughput-neutral replacement for Standard.

#### Acceptance status

| Goal | Status |
|---|---|
| 4,096 idle connections with low goroutine count | Met (4 goroutines) |
| HeapAlloc no higher than Standard | Met in the tuned test (58.47 vs 62.38 MiB) |
| Ordinary HTTP throughput at least Standard | Not met (64-client test -15.9%) |
| p95/p99 without meaningful regression | Not met (+31% / +28%) |
| HTTP protocol correctness | Covered tests, race detector, and vet pass; TLS and streaming request bodies continue to use Standard fallback |

Do not change the default transport or claim general-purpose Reactor
performance parity. The remaining work is architectural: reduce callback
scheduling cost without blocking Netpoll pollers, and improve the small-upload
path. These changes should be handled as a follow-up rather than hiding the
remaining acceptance gap.

### Scheduler callback lifecycle pass (2026-12-07)

The next pass removed the per-callback mutex acquisition from the native
Reactor's disconnect/lifecycle bookkeeping. Netpoll guarantees that only one
`OnRequest` callback runs at a time for a connection, while `OnDisconnect` may
run concurrently. The previous implementation used a mutex to coordinate the
active callback count and disconnect flag. The new implementation uses one
atomic state word (`active` / `disconnected` / `active|disconnected`): a single
CAS starts a callback, disconnect marks the state, and the final callback exit
releases the connection-retained `RequestCtx`. This preserves the lifetime
barrier without locking on every callback. A focused race test exercises both
ordering cases and 1,000 concurrent start/disconnect races per test run.

An isolated five-run comparison at 512 idle connections, 20,000 keep-alive
requests, 64 concurrent clients, and the harness's 64 KiB streaming-upload
check measured the old mutex implementation at 39.1k requests/s (p50 1.522 ms, p95 3.402 ms, p99
5.030 ms). The two-state atomic implementation measured 48.1k requests/s
(p50 1.236 ms, p95 2.745 ms, p99 3.695 ms), approximately 23% higher throughput
with lower latency at all three percentiles. All runs completed without
request errors. This is a real improvement to the Reactor callback lifecycle,
but does not by itself close the Standard throughput gap.

#### 4096 idle-connection validation after the scheduler change

Three independent Standard/Reactor process runs used Linux/amd64, Go 1.27.4,
AMD EPYC 9254, two visible Ps, 4,096 idle connections held for two seconds,
20,000 requests, 64 concurrent clients, no TLS, and no churn. Netpoll used a
4 KiB initial buffer and 1 KiB LinkBuffer node capacity.

| Metric | Standard | Reactor | Reactor delta |
|---|---:|---:|---:|
| Goroutines | 4,100 | 4 | -99.9% |
| HeapAlloc delta | 62.38 MiB | 58.45 MiB | -6.3% |
| RSS delta | 87.55 MiB | 66.10 MiB | -24.5% |
| 64-client throughput | 60.17k req/s | 50.89k req/s | -15.4% |
| p50 | 0.996 ms | 1.155 ms | +16.0% |
| p95 | 1.963 ms | 2.579 ms | +31.4% |
| p99 | 3.177 ms | 4.469 ms | +40.7% |

Errors were zero. The resource advantage remains substantial, but the Reactor
still misses the throughput and tail-latency parity goals at 4,096 idle
connections. Standard remains the default.

#### Upload and parallel microbenchmarks

Three-run medians (`-benchtime=3s -count=3 -cpu=2`) after the callback-state
change:

| Workload | Standard | Reactor | Observation |
|---|---:|---:|---|
| Parallel framework request, factor 4 | 15.63 us/op | 14.34 us/op | Reactor ~8% faster in this microbenchmark |
| Buffered upload 64 KiB | 42.61 us/op | 61.44 us/op | Reactor ~44% slower |
| Buffered upload 1 MiB | 221.50 us/op | 216.03 us/op | Approximately even; Reactor ~2% faster |

The end-to-end 64-client stress test still shows a Reactor regression even
though the factor-4 microbenchmark is faster. The 64 KiB buffered-upload path
remains a distinct weakness. Runner alternatives (direct goroutine dispatch,
CloudWeGo pool, and bounded fixed-worker pools) and larger Netpoll initial
buffers were also tested in isolated processes; none produced a sufficiently
consistent end-to-end gain to justify changing the production runner or
buffer defaults. Fixed worker pools are especially risky because request-body
reads can block while waiting for fragmented input. The default Netpoll runner and then-default library buffer settings were
retained at that stage; later profiling found that the stress harness had not
actually applied the intended buffer overrides.

Acceptance remains unchanged: low idle goroutine count and lower idle memory
are met; general HTTP throughput and p95/p99 parity are not. The next useful
architectural target is reducing Netpoll's per-event task/runner allocation
and scheduling overhead, followed by the 64 KiB body-read path. Do not change
the Standard default until independent-process stress shows no meaningful
throughput or tail-latency regression.

### Daily HTML curves and profiling artifacts

The scheduled `transport-performance` workflow produces a downloadable,
self-contained `index.html` with inline SVG curves comparing Standard and
Reactor at 512, 1,024, and 4,096 idle connections. It plots throughput, p50,
p95, p99, HeapAlloc, RSS, and goroutines, with an exact-value table and run
history. No CDN, external fonts, JavaScript chart library, or network access is
required to view it. The report and raw process JSON are retained as a 90-day
Actions artifact; daily JSON snapshots are persisted on `performance-data`.

The same workflow captures CPU, heap, block, and mutex profiles for Standard
and Reactor in separate benchmark processes. `scripts/profile-transport.sh`
creates pprof files, symbolized top/raw reports, pprof call-graph SVGs, and
self-contained SVG flame graphs. To reproduce locally:

```sh
BENCHTIME=30s ./scripts/profile-transport.sh
```

Open `artifacts/transport-profiles/{standard,reactor}.{cpu,mem,block,mutex}.flamegraph.svg`
in a browser. For interactive pprof exploration, use the `.pprof` files with
`go tool pprof -http=:0 <profile>` (or provide the matching test binary).


### Memory and scheduler correction pass (2026-12-07)

A follow-up audit found a measurement/configuration mismatch: the earlier
stress workflow documented 4 KiB / 1 KiB Netpoll buffers, but its environment
did not pass those values to `transportstress`. The actual Netpoll defaults
were 8 KiB initial buffers and 4 KiB LinkBuffer nodes. The stress script now
passes 1 KiB / 1 KiB explicitly, and Reactor applies those as its defaults
when the application has not supplied a custom configuration. The setting is
process-global inside Netpoll, so the exported configuration function remains
the supported override and must be called before starting Reactor servers.

The heap profile at 4,096 idle connections showed the previous large-buffer
configuration retaining about 74.9 MiB in-use heap in the combined client/server
process. `dirtmake.Bytes` (Netpoll LinkBuffer allocation) accounted for 46.8 MiB
(62.5%); per-client `bufio.Reader` allocations accounted for 15.1 MiB. With
1 KiB / 1 KiB buffers, a new isolated idle snapshot measured about 36.4 MiB
in-use heap. The request context is also now returned to the Reactor-wide
`sync.Pool` after each completed request instead of being pinned to every idle
connection.

Three independent process runs per backend and connection scale, with 3 s
idle hold, 500 churn cycles, 5,000 requests, concurrency 64, and no TLS, gave
these medians with 1 KiB / 1 KiB buffers:

| Metric | 512 connections | 1,024 connections | 4,096 connections |
|---|---:|---:|---:|
| Standard throughput | 45.12k req/s | 49.74k req/s | 49.35k req/s |
| Reactor throughput | 36.98k req/s | 41.82k req/s | 45.22k req/s |
| Reactor throughput delta | -18.0% | -15.9% | -8.4% |
| Standard HeapAlloc delta | 7.80 MiB | 15.61 MiB | 62.40 MiB |
| Reactor HeapAlloc delta | 4.81 MiB | 9.69 MiB | 38.24 MiB |
| Reactor HeapAlloc delta vs Standard | -38.4% | -37.9% | -38.7% |
| Reactor goroutine delta | 1 | 1 | 1 |

At 4,096 connections RSS delta was 44.59 MiB for Reactor vs 87.50 MiB for
Standard (-49.0%). Reactor p95 was still 16.9% higher and p99 35.5% higher.
At 1,024 connections p95 was 54.3% higher and p99 20.9% higher. No request
errors occurred. This is a meaningful idle-memory improvement, but not
performance parity.

Additional experiments were rejected: two Netpoll pollers sharply worsened
throughput and p99; disabling CloudWeGo's worker pool reduced allocations from
2 to 1 per request but was slower; reading every buffered body directly via
`Connection.Read` regressed 64 KiB upload throughput; and a 64 KiB body
`bufio.Reader` did not improve the 64 KiB upload case. The retained 64 KiB
buffered-upload microbenchmark remains roughly 50% slower on Reactor than
Standard. Do not describe the upload path as optimized.

Current microbenchmarks after returning RequestCtx to the shared pool still
show Reactor ahead for the factor-4 parallel request case (about 12.8 us/op vs
15.2 us/op), but 64 KiB buffered upload remains about 62 us/op vs 40.5 us/op
for Standard. The isolated 64-client load test still shows a throughput and
p95/p99 regression. Standard remains the default.

The Netpoll dependency is still present in this experimental implementation.
The next architectural milestone is to replace the dependency with an owned
Linux epoll event loop and scheduler, then implement and validate other OS
pollers or an explicit Standard fallback. That work is not complete and must
not be represented as a finished, Netpoll-independent Reactor.
