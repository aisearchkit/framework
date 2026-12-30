# Performance methodology and baseline

> Historical note: the initial socket-level and connection-lifecycle sections
> below measure earlier Netpoll-based prototypes. Those implementations have
> been removed. The current native Linux epoll implementation and its latest
> measurements are recorded in the final section.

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


## Historical Native Netpoll Reactor prototype (2026-12-07)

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

Historical note: the initial Reactor prototype still depended on CloudWeGo
Netpoll. The subsequent native Linux epoll integration described below removed
that dependency; non-Linux platforms use an explicit Standard fallback.


## Native Linux epoll integration (2026-12-07)

The HTTP/1.x request path now runs on the repository-owned Linux epoll loop.
`internal/epoll` owns the epoll descriptor, accepted socket registration,
connection input buffers, eventfd wakeups, and a bounded worker queue. The
Reactor's connection adapter implements the HTTP parser's reader/writer
contract. Response writes use `net.Conn.Write` (and therefore the Go runtime
poller for write backpressure); request reads are performed by the epoll loop.
The CloudWeGo `netpoll` module has been removed from `go.mod`.

The loop has a dispatcher-side `ReadyHandler` that owns incremental HTTP
framing. It accumulates input and checks headers, Content-Length, and chunked
framing before submitting a complete request to the bounded worker pool. An
incomplete upload therefore does not consume a worker on each EPOLLIN event.
The worker retains parser state across fragmented/pipelined requests and uses
`ErrWouldBlock` only when a later read is required. EOF removes read readiness
from level-triggered epoll before dispatching the final buffered request, which
avoids a permanent RDHUP busy loop and lets complete requests finish before
connection teardown. Non-Linux builds explicitly use Standard until a native
kqueue implementation exists.

### Latest isolated-process A/B

Environment: Linux/amd64, Go 1.27.x, AMD EPYC 9254, GOMAXPROCS=2. Each backend
and connection scale ran in three separate OS processes. Each run held 512,
1,024, or 4,096 idle connections for 3 seconds, performed 500 churn cycles,
5,000 requests at concurrency 64, and used no TLS.

| Metric | 512 | 1,024 | 4,096 |
|---|---:|---:|---:|
| Standard throughput | 47.61k req/s | 32.06k req/s | 51.94k req/s |
| Reactor throughput | 34.32k req/s | 31.31k req/s | 32.37k req/s |
| Reactor throughput delta | -27.9% | -2.3% | -37.7% |
| Reactor p95 delta | +0.5% | -31.4% | +42.5% |
| Reactor p99 delta | -11.4% | -44.1% | +41.1% |
| Reactor HeapAlloc delta vs Standard | -39.7% | -39.9% | -40.0% |
| Reactor RSS delta vs Standard | -41.3% | -44.1% | -48.0% |
| Reactor goroutines | 1 | 1 | 1 |
| Errors | 0 | 0 | 0 |

Buffered upload throughput was 46.6% to 56.9% lower on Reactor at 512 and
4,096 idle connections (the 1,024 run was 6.3% higher), with p95 up 88.2% to
117.3% at those two scales. The 1,024-connection result is an isolated favorable
case, not a repeatable general win. Thus the event-driven architecture now has the
intended idle goroutine and memory advantages, but request throughput, tail
latency, and upload handling fail the acceptance gate. Standard remains the
default and Reactor remains experimental.

### Combined flame graph report

The CI artifact contains `transport-performance/index.html` for the metrics
curves and `transport-profiles/flamegraphs.html` for all flame graphs. The
metrics page links directly to the flame graph page. The latter embeds every
CPU, heap, block, mutex, and alloc-space SVG inline, so it is a single standalone
HTML file; the original SVG and pprof files are retained alongside it.


### Earlier dispatcher-owned I/O acceptance rerun (superseded)

This rerun superseded the first native-epoll table. The later dispatcher/shard
follow-up at the end of this document supersedes these numbers as well. Environment:
Linux/amd64, Go 1.27.4, AMD EPYC 9254, GOMAXPROCS=2. Each backend and
connection scale ran in three separate OS processes; 3 s idle hold, 500 churn
cycles, 5,000 requests at concurrency 64, 64 KiB buffered uploads, no TLS.

| Metric | 512 | 1,024 | 4,096 |
|---|---:|---:|---:|
| Standard throughput | 52.31k req/s | 50.32k req/s | 51.12k req/s |
| Reactor throughput | 40.13k req/s | 34.55k req/s | 33.29k req/s |
| Reactor throughput delta | -23.3% | -31.3% | -34.9% |
| Reactor p95 delta | +24.1% | +53.3% | +51.9% |
| Reactor p99 delta | +27.4% | +77.2% | +24.5% |
| 64 KiB upload throughput delta | +25.1% | -22.1% | -54.0% |
| 64 KiB upload p95 delta | -23.9% | +29.2% | +133.2% |
| Reactor HeapAlloc delta vs Standard | -38.7% | -38.9% | -39.0% |
| Reactor RSS delta vs Standard | -40.9% | -43.5% | -47.5% |
| Reactor goroutines | 1 | 1 | 1 |
| Errors | 0 | 0 | 0 |

The architecture now satisfies the native-I/O and incomplete-upload scheduling
requirements, but the measured throughput and tail-latency thresholds still
fail. Upload results vary by connection scale and are not consistently better.
The CI performance gate must remain red for this run; do not merge or switch the
default transport based on memory/goroutine savings alone.

### Dispatcher/shard and scheduler follow-up (2026-12-08)

The dispatcher profile was rechecked before adding shards. `Loop.dispatch` had
about 45% cumulative CPU-profile time, but this includes `epoll_wait` and the
write-ready path; the sampled `readyEpollRequest` work was below 1%. The more
material Go-side costs were request processing and the worker handoff. The
write-ready profile also showed socket `unix.Write` dominating its cumulative
time. This does not establish that the dispatcher is CPU-saturated.

A multi-epoll shard prototype was exercised with 1, 2, and 4 shards, keeping a
fixed total worker budget. On this 2-GOMAXPROCS test host, 2 shards did not
produce a repeatable throughput or tail-latency improvement; 4 shards were
worse. The shard prototype was removed rather than retaining an unproven
production complexity. Linux currently uses one dispatcher. Re-evaluate
sharding on a genuinely multi-core saturated host before adding it back.

The scheduler and response path were then adjusted:

- Worker dispatch now uses one bounded queue per worker instead of a shared
  jobs channel. The default queue depth is 8 per worker; saturation falls back
  to a FIFO overflow queue that is promoted into the least-loaded shard.
- A pending-count atomic fast path avoids taking `pendingMu` after every task
  when there is no overflow backlog.
- `Conn.Read` condition broadcasts occur only when a compatibility reader is
  actually waiting.
- Response writes register `EPOLLOUT` directly; actual socket writes remain in
  the dispatcher. A batched eventfd write-queue experiment was also measured
  and reverted because it materially worsened the 4,096-connection run.
- The stress harness now pairs independent Standard/Reactor processes by
  connection count and alternates run order, reducing temporal host-load bias.
  The 4,096-connection dial timeout was increased to 30 seconds to avoid
  treating slow test-host connection establishment as an immediate failure.

Final paired A/B acceptance run: Linux/amd64, Go 1.27.4, AMD EPYC 9254,
GOMAXPROCS=2, 16 Reactor workers, three independent process pairs per scale,
2 s idle hold, 300 churn cycles, 5,000 requests at concurrency 64, 64 KiB
buffered uploads, no TLS. Results are medians:

| Metric | 512 | 1,024 | 4,096 |
|---|---:|---:|---:|
| Throughput delta | -29.5% | -39.5% | -41.5% |
| p95 latency delta | +31.2% | +73.3% | +95.8% |
| p99 latency delta | +32.5% | +31.5% | +128.1% |
| 64 KiB upload throughput delta | -41.2% | -31.9% | -3.1% |
| 64 KiB upload p95 delta | +69.1% | +53.5% | +1.6% |
| HeapAlloc delta | -38.6% | -38.9% | -39.0% |
| RSS delta | -41.0% | -43.2% | -47.4% |
| Reactor goroutine delta | +9 | +1 | +1 |
| Errors | 0 | 0 | 0 |

The performance gate remains failed. The 4,096-connection upload result is near
parity, but ordinary request throughput and tail latency are not acceptable.
Worker-count sweeps did not show a stable monotonic benefit. The later
per-worker-queue experiment changed the Linux default from 16 to 8 workers for
GOMAXPROCS=2; this is a measured tuning choice for the tested configuration,
not a claimed optimum for all machines. Do not switch the default transport.

## Request-path phase tracing

The native Reactor emits named Go runtime-trace regions when tracing is
explicitly enabled. Normal requests do not take timestamps or update metrics;
without an active runtime trace, each phase boundary is a `trace.IsEnabled()`
check.

Capture Standard and Reactor in separate processes with identical workload
arguments (`-trace-profile` is an optional flag on `cmd/transportstress`):

```bash
GOMAXPROCS=2 go run ./cmd/transportstress -backend standard \
  -connections 4096 -hold 2s -churn 300 -requests 5000 \
  -concurrency 64 -upload-size 65536 -tls=false \
  -trace-profile /tmp/standard.trace

GOMAXPROCS=2 FRAMEWORK_EPOLL_WORKERS=16 go run ./cmd/transportstress \
  -backend reactor -connections 4096 -hold 2s -churn 300 -requests 5000 \
  -concurrency 64 -upload-size 65536 -tls=false \
  -trace-profile /tmp/reactor.trace
```

Open each trace with `go tool trace <file>`. Reactor regions distinguish
`epoll.socket-read`, `reactor.dispatcher.frame-readiness`,
`reactor.request.frame-validation`, `reactor.processBytes`,
`reactor.request.header-read-parse`, `reactor.request.body-parse`,
`reactor.request.body-attach-raw`, `reactor.requestctx.acquire-init`,
`reactor.requestctx.reset-release`, `reactor.serveParsedRequest`,
`reactor.serveNativeRequest`, `reactor.middleware-handler`,
`reactor.response.serialize`, `reactor.response.output-queue`, and
`epoll.socket-write`. A logical `reactor.request` trace task logs
`dispatcher-worker=enqueued` and `dispatcher-worker=started`; the event-time
delta is the dispatcher-to-worker queue wait. Standard has no Reactor-specific
regions, but its trace and CPU profile expose fasthttp's own worker and request
functions.

### Standard fasthttp source-path reference

For the pinned fasthttp v1.81.0 dependency, `Server.Serve` creates a worker pool
whose `WorkerFunc` is `Server.serveConn`. `serveConnCounted` calls
`Server.acquireCtx(c)` once before entering its keep-alive request loop. Each
iteration reads `RequestHeader` with `ctx.Request.Header.Read(br)`, parses the
body through `Request.ContinueReadBody` / `Request.ReadBody`, invokes
`Server.Handler(ctx)`, and serializes with `ctx.Response.Write(bw)`. It resets
`ctx.Request` and `ctx.Response` between requests, then calls `releaseCtx` once
when the connection loop exits.

The current Reactor path instead enters `processBytes` for a complete frame,
acquires and initializes a RequestCtx per request, parses headers/body, calls
`serveParsedRequest` -> `serveNativeRequest`, then resets/releases the context
before processing the next keep-alive request. This lifecycle difference is a
specific optimization candidate, not yet evidence that it dominates total
latency. Validate it with traces and paired A/B runs before changing ownership
or reset semantics.

### Stage-by-stage implementation mapping

| Stage | Standard (`fasthttp.Server`) | Native Reactor | Trace marker / comparison target |
|---|---|---|---|
| Socket read + frame assembly | `bufio.Reader` reads from `net.Conn`; `RequestHeader.Read` discovers header completion while reading | `epoll.readReady` drains the fd; `readyEpollRequest` and `requestFrameLength` incrementally find a complete HTTP frame before worker dispatch | `epoll.socket-read`, `reactor.dispatcher.frame-readiness` |
| Header + body | `RequestHeader.Read`; `Request.ContinueReadBody` / `Request.ReadBody` decode body from the buffered reader | `RequestHeader.Read` runs after frame completion; fixed Content-Length non-multipart bodies use `SetBodyRaw`; chunked and multipart bodies use `ContinueReadBody` | `reactor.request.header-read-parse`, `reactor.request.body-parse`, `reactor.request.body-attach-raw` |
| RequestCtx lifecycle | `acquireCtx` once per connection; Request/Response Reset between keep-alive requests; `releaseCtx` once on connection exit | `acquireRequestContext` + `Init2` per request; Reset and pool Put after every response | `reactor.requestctx.acquire-init`, `reactor.requestctx.reset-release` |
| Middleware + handler | `Server.Handler(ctx)` in `serveConnCounted` | Same `Server.Handler(ctx)` call in `serveNativeRequest`; framework middleware is inside that handler | `reactor.middleware-handler` |
| Response serialization + output | `Response.Write(bw)` into fasthttp's pooled buffered writer, then flush to `net.Conn` | `Response.Write` into pooled native writer, then adapter/output queue; dispatcher drains `EPOLLOUT` | `reactor.response.serialize`, `reactor.response.output-queue`, `epoll.socket-write` |
| Dispatcher/worker queue | `workerPool.Serve(c)` hands accepted connections to fasthttp workers; the worker owns the blocking connection loop | Dispatcher schedules a connection only after a complete frame; `Loop.schedule` targets one worker-local queue, falling back to a FIFO overflow queue when all shards are full; one scheduled task per connection | `epoll.queue` enqueue/start events measure Reactor shard/overflow wait; Standard worker-pool scheduling and goroutine runnable delays are visible in its runtime trace timeline |

This mapping is intentionally explicit about the body-path difference: the
Reactor's Content-Length fast path references the frame-owned bytes directly,
whereas Standard's `ReadBody` fills its body buffer. That can reduce copying,
but the frame assembly, buffer lifetime, and context lifecycle must be measured
as a whole rather than treating the zero-copy step as a guaranteed win.

### First diagnostic trace sample

A first instrumented sample was captured on the 2-GOMAXPROCS Linux host with
4,096 idle connections, 1 s hold, 50 churn cycles, 500 measured requests,
concurrency 32, and 64 KiB uploads. The trace included warmup and idle-connection
validation traffic as well as the timed workload, so its region count is not
identical to the `-requests` value. Aggregated Reactor timings were:

| Region | Samples | Average |
|---|---:|---:|
| `epoll.socket-read` | 11,126 | 5.54 µs |
| `reactor.dispatcher.frame-readiness` | 11,126 | 0.87 µs |
| `reactor.processBytes` | 8,774 | 7.87 µs |
| `reactor.request.header-read-parse` | 8,774 | 0.94 µs |
| `reactor.requestctx.acquire-init` | 8,774 | 0.53 µs |
| `reactor.requestctx.reset-release` | 8,774 | 0.26 µs |
| `reactor.middleware-handler` | 8,774 | 0.25 µs |
| `reactor.response.serialize` | 8,774 | 0.37 µs |
| `reactor.response.output-queue` | 8,774 | 3.08 µs |
| `epoll.socket-write` | 8,774 | 17.17 µs |

Dispatcher-to-worker wait across those 8,774 traced tasks averaged 35.50 µs,
with p95 102.27 µs and max 3.06 ms. These are trace-instrumented diagnostic
numbers, not untraced request latency and not additive (outer regions contain
nested regions). In this sample, context acquire/reset is measurable but much
smaller than worker queue wait and socket-write time. Therefore the next
optimization should profile worker saturation and output draining alongside
context lifetime; do not assume per-request `RequestCtx` recycling alone will
close the throughput gap.

Trace captures perturb scheduling and are diagnostic only. Do not use traced
throughput or latency as performance-gate results; rerun the independent
process A/B stress test without `-trace-profile` for acceptance.

## Worker queue and response output follow-up

The runtime-trace queue instrumentation now distinguishes:

- `jobs-enqueued` -> `worker-started`: time waiting in the selected worker-local queue
- `overflow-enqueued` -> `overflow-promoted`: time in the overflow slice
- `overflow-promoted` -> `worker-started`: time in the selected worker-local queue after promotion
- `worker-started` -> `worker-finished`: worker handler service time

The response path now has separate regions for output mutex wait/hold, append
copy, buffer compaction (retained for historical trace compatibility; the new
write path no longer compacts an in-flight buffer), EPOLL_CTL_MOD, EPOLLOUT
readiness, write mutex wait/hold, and each socket write syscall. Short writes and
EAGAIN events have dedicated regions. These regions are diagnostic only.

### Queue sample under saturation

A traced 4,096-idle-connection sample used GOMAXPROCS=2, 16 workers, 512
concurrent clients, 2,000 configured requests, and 64 KiB uploads. The trace
also contains warmup/churn traffic. It recorded 10,714 worker tasks:

| Queue stage | Count | Average | p95 |
|---|---:|---:|---:|
| jobs channel wait | 10,523 | 994 µs | 6,523 µs |
| overflow slice wait | 191 | 2,611 µs | 3,319 µs |
| promoted → worker start | 191 | 2,651 µs | 2,866 µs |
| total overflow → worker start | 191 | 5,262 µs | 5,917 µs |
| worker handler service | 10,714 | 12.25 µs | 24.77 µs |

The channel/overflow wait is orders of magnitude larger than handler service
under this deliberately saturated 512-client diagnostic workload. The overflow
queue is a minority of tasks, but a task routed there incurs two serial waits.
This points to worker scheduling/capacity and admission backlog, not slow HTTP
handler execution. These are traced timings and should not be interpreted as
untraced latency.

### Response queue ownership change

Previously `writeReady` held `Conn.mu` across `unix.Write`. The trace showed
roughly 18.5 µs average lock hold per response and lock waits up to hundreds of
microseconds. The output queue now uses two reusable buffers: the dispatcher
moves the active queue into an immutable in-flight buffer under the mutex,
releases the mutex for socket writes, then accounts for progress and recycles
the drained buffer. Workers can append the next response to a separate active
buffer while the dispatcher is blocked by peer backpressure. `writeBytes`
continues to account for both buffers, preserving the queue limit and deferred
close/deadline behavior.

A subsequent traced sample (4,096 idle connections, 512 concurrent clients)
reported output mutex hold at 0.46 µs average and write mutex hold at 0.46 µs
average, versus the earlier 18.5 µs write mutex hold. Socket write syscall time
remained about 17.0 µs average; EPOLL_CTL_MOD remained about 2.64 µs per response.
No short-write or EAGAIN regions were observed in that sample. A regression test
now queues a second response while an 8 MiB first response is blocked by peer
backpressure, then verifies byte integrity and response order.

### Independent untraced A/B after output queue change

Three paired independent-process runs at 4,096 idle connections, GOMAXPROCS=2,
16 Reactor workers, 2 s hold, 300 churn cycles, 5,000 requests, concurrency 64,
64 KiB uploads, and TLS disabled produced these medians:

| Metric | Standard | Reactor | Delta |
|---|---:|---:|---:|
| Throughput | 57,515 req/s | 35,217 req/s | -38.8% |
| p95 | 2,072 µs | 3,686 µs | +77.9% |
| p99 | 3,646 µs | 5,631 µs | +54.4% |
| 64 KiB upload throughput | 5,172 req/s | 2,905 req/s | -43.8% |
| 64 KiB upload p95 | 9,490 µs | 21,252 µs | +123.9% |
| 64 KiB upload p99 | 10,406 µs | 21,532 µs | +106.9% |

This is an improvement over the previous recorded 4,096-connection sample for
main request throughput and tail latency, but it remains far outside the parity
gate. Buffered-upload performance regressed materially and needs a separate
request-body investigation. The performance gate still fails; do not merge or
make Reactor the default.

### RequestCtx connection-level reuse feasibility

The Standard implementation's `Server.acquireCtx` sets the actual Server on the
context, applies `Server.FormValueFunc`, and binds the context to the connection.
`serveConnCounted` then keeps that context for the whole connection, increments
`connRequestNum` per request, updates request time, and calls the private
`ctx.reset()` between requests. `releaseCtx` returns it only when the connection
loop exits.

The public `RequestCtx.Init2` API is not an equivalent substitute: it assigns
`fakeServer`, resets connection ID/request count/time on every call, and does
not apply `Server.FormValueFunc`. The full per-request reset is also private and
resets deadline, timeout, hijack, and request/response state. Consequently,
retaining a context per Reactor connection and calling only public Reset/Init2
would change observable fasthttp semantics or risk stale state. No connection-
level reuse experiment was merged into the runtime path. A faithful experiment
requires an upstream fasthttp API exposing server-bound context acquire/reset
semantics (or a maintained fork); until then, keep the current per-request
context lifecycle and treat its measured ~0.9 µs acquire+release cost as a
smaller optimization target than worker queueing and buffered upload.

### Follow-up scheduler and 64 KiB input-buffer diagnostics (2026-12-08)

A second traced sample used 4,096 idle connections, GOMAXPROCS=2, 16 workers,
64 concurrent clients, 5,000 configured requests, and 64 KiB uploads. It recorded
13,556 worker tasks. The jobs-channel wait averaged 370.6 µs (p95 1,473.3 µs),
while worker handler service averaged 14.4 µs (p95 28.4 µs). The exact values
vary with churn and host load, but the scheduler wait remains much larger than
handler execution.

The Go scheduler-latency profile attributed 2,364 ms (39.8% of the 5,944 ms
profile total) to goroutines made runnable through `runtime.selectnbsend`, with
the stack rooted at `Loop.dispatchReady` -> `Loop.schedule`. This points to the
channel handoff/wakeup and subsequent runnable scheduling as an area to test;
it does not by itself prove that channel operation CPU cost is the bottleneck.

Additional request-input regions were added for socket read syscalls, read
buffer growth/compaction, `TakeBuffered` copying, request-buffer growth copying,
append copying, and pipelined-tail copying. In this trace, request-buffer growth
copy did not occur, append-copy occurred once, and the 64 body attachments via
`SetBodyRaw` averaged 0.18 µs. Read-buffer growth accounted for 356 events and
5.1 ms total; socket reads averaged 6.5 µs. These observations do not support
body attachment or request-buffer copying as the dominant CPU cost in this
sample. They do not rule out end-to-end costs from waiting for a complete frame
before scheduling a worker, nor do they replace an isolated upload benchmark.

A three-run independent-process worker-count sweep was started at 4,096 idle
connections, GOMAXPROCS=2, concurrency 64, and 64 KiB uploads. Only the 2-worker
and 4-worker groups completed; the 8-worker group hit an idle-connection dial
timeout while creating the Standard baseline, so no conclusion is drawn for
8/16/32 workers. Median results from the completed groups:

| Workers | Backend | Request req/s | Request p95 | Upload req/s | Upload p95 |
|---:|---|---:|---:|---:|---:|
| 2 | Standard | 46,932 | 2,270 µs | 4,050 | 13,649 µs |
| 2 | Reactor | 28,793 | 3,785 µs | 3,258 | 16,373 µs |
| 4 | Standard | 46,691 | 2,482 µs | 5,817 | 9,934 µs |
| 4 | Reactor | 32,133 | 3,893 µs | 3,345 | 17,451 µs |

Four workers improved Reactor request throughput versus two, but did not close
the Standard gap; buffered upload remained substantially slower. The sweep is
incomplete and must not be used to select a default worker count. The next
scheduler experiment should evaluate queue admission/batching and worker wakeup
behavior under a stable host, while the upload investigation should focus on
end-to-end frame arrival and input ownership rather than assuming the raw-body
attachment itself is expensive.

A follow-up trace also records `frame-header-complete` and `frame-complete` on
the same request task. In the 4,096-connection sample, header-complete to full-
frame time averaged 0.33 µs (p95 0.45 µs). This indicates that, for this local
buffered-upload workload, the body was already available by the time the
completed header was observed; waiting for the remainder of the 64 KiB frame is
not a material delay in this sample. The 64 `SetBodyRaw` attachments averaged
0.13 µs. The upload regression therefore remains unexplained by body parsing or
frame assembly CPU time and needs a request-specific end-to-end profile rather
than a speculative buffer rewrite.

The same follow-up trace recorded 293.5 µs average jobs-channel wait (p95
1,400.1 µs) and 14.2 µs average worker service. Its scheduler-latency profile
attributed 1,922 ms (31.7% of 6,068 ms) to `runtime.selectnbsend`, rooted at the
`dispatchReady`/`schedule` handoff. This strengthens the case for investigating
worker wakeup and runnable scheduling, but does not justify changing the queue
implementation without an untraced A/B experiment.

### Worker batch-dispatch experiment (2026-12-08)

The worker loop uses a bounded time quantum rather than prefetching a fixed
number of tasks before processing them. It processes the first task immediately,
then opportunistically receives another task only while both the configured
maximum batch count and the 25 µs default time quantum allow it. A slow handler
therefore ends the worker's batch promptly instead of forcing unrelated
connections to wait behind a prefilled batch. `FRAMEWORK_EPOLL_BATCH` sets the
maximum task count (default 2, range 1-32), and
`FRAMEWORK_EPOLL_BATCH_BUDGET_US` overrides the quantum in microseconds (default
25, range 1-1000). Each connection remains serialized by its existing
`scheduled` bit, and every task still runs through the same completion, close,
and pending-promotion path. A concurrent 32-client regression test exercises
the batch path.

Independent-process A/B runs used 4,096 idle connections, GOMAXPROCS=2, 16
workers, 64 concurrent clients, 3,000 configured requests, 500 churn
connections, and 64 KiB uploads. Three runs completed per setting. Reactor
medians were:

| Batch | Request req/s | Request p95 | Request p99 | Upload req/s | Upload p95 | Upload p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 38,524 | 3,286 µs | 4,882 µs | 4,591 | 13,767 µs | 13,835 µs |
| 2 | 41,518 | 3,093 µs | 4,261 µs | 4,743 | 12,721 µs | 12,789 µs |
| 3 | 35,577 | 3,801 µs | 5,381 µs | 3,384 | 17,512 µs | 17,752 µs |
| 4 | 39,778 | 3,219 µs | 4,509 µs | 2,289 | 27,491 µs | 27,573 µs |

Batch 2 was the best compromise in these runs. Batch 3 regressed both workloads;
batch 4 materially harmed buffered upload despite a small improvement in
ordinary-request p95. Increasing the worker count to 32 or reducing it to 8
with batch 2 did not outperform 16 workers consistently. An experimental
shared-queue/wakeup implementation was also tested and removed: it did not
reduce the traced scheduling delay and showed no repeatable throughput benefit.

With batch 2, the traced jobs wait averaged about 209 µs (p95 982 µs), versus
about 294 µs (p95 1,400 µs) in the preceding batch-1 diagnostic sample. Handler
service remained about 11 µs. This is a useful reduction, but not a resolution:
the no-trace A/B still shows Reactor ordinary-request throughput materially
below Standard, and p95/p99 remain higher. A subsequent three-run default-batch
A/B measured Reactor median 42.5k req/s and 2.84 ms p95 versus Standard 64.1k
req/s and 1.67 ms p95. Upload results varied substantially between paired
runs, so no upload improvement is claimed from this comparison.

The batch-2 setting is an internal Reactor tuning change, not a transport
promotion. The 4,096-connection performance gate remains failed. The next
scheduler work should focus on reducing runnable-worker latency without
increasing per-worker head-of-line blocking; larger fixed batches are rejected.


### Worker time-quantum fairness experiment (2026-12-08)

The fixed prefetch implementation was replaced with process-first, time-bounded
batching to reduce head-of-line blocking. With GOMAXPROCS=2, 16 workers, 4,096
idle connections, 64 concurrent clients, 3,000 configured requests, 300 churn
connections, and 64 KiB buffered uploads, each configuration used three paired
independent-process Standard/Reactor runs. Reactor medians:

| Max batch | Quantum | Request req/s | Request p95 | Request p99 | Upload req/s | Upload p95 | Upload p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 25 µs | 37,555 | 3,003 µs | 4,573 µs | 4,179 | 14,870 µs | 15,018 µs |
| 2 | 25 µs | 36,194 | 3,070 µs | 4,225 µs | 4,703 | 12,698 µs | 13,303 µs |
| 4 | 10 µs | 38,192 | 3,041 µs | 4,269 µs | 4,540 | 13,123 µs | 13,327 µs |
| 4 | 25 µs | 41,557 | 2,968 µs | 4,513 µs | 5,097 | 11,258 µs | 11,334 µs |
| 4 | 50 µs | 39,864 | 3,025 µs | 4,553 µs | 2,955 | 20,804 µs | 20,835 µs |

The 4-task/25-µs configuration was the best request-throughput result in this
sweep and avoided the severe upload-tail regression seen with larger fixed
batches. Increasing the quantum to 50 µs reduced upload throughput materially,
which supports retaining a short time slice. The 4-task/25-µs result is still
about 35% below its paired Standard throughput (41.6k vs 64.0k req/s); request
p95 is about 68% higher (2.97 vs 1.76 ms), and p99 is about 34% higher (4.51 vs
3.38 ms). This is a promising scheduling experiment, not a pass of the
performance gate. A confirmation sweep was attempted but the host began timing
out while establishing 4,096 idle connections, so the single three-run sweep
is not sufficient evidence to change the default. The default max batch remains
2; batch 4 and the time quantum remain experimental controls.

A separate Go runtime trace of the 4-task/25-µs implementation captured worker
state transitions. Across 8,955 worker wake cycles, the measured
`Waiting → Runnable → Running` interval averaged 43.8 µs (p50 6.7 µs, p95
63.3 µs, p99 1.32 ms). In the same trace, job enqueue-to-worker-start averaged
72.5 µs (p50 5.2 µs, p95 513.7 µs, p99 1.22 ms), while handler service
averaged 11.0 µs (p95 24.4 µs). The earlier fixed-prefetch diagnostic sample
measured 99.7 µs average runnable delay and 169.9 µs average queue wait; these
are separate traced runs, not a controlled comparison. Together they show that
Go runtime runnable scheduling is a substantial component of pre-handler delay,
not merely buffered-channel queue accumulation. State-transition metrics are
collected only in diagnostic traces and are not performance-gate measurements.


### Per-worker queues and load-aware dispatch (2026-12-08)

The shared `jobs` channel was replaced with one bounded channel per worker.
`Loop.schedule` selects a target using the queue length plus a busy-worker
penalty, starting from a rotating index to break ties. This directs work to a
specific worker and wakes only that queue's consumer; it avoids waking or
contending with every worker on a shared receive channel. If the target queue is
full, the scheduler tries the other shards before appending to the FIFO overflow
queue. Pending tasks are promoted into the least-loaded available shard. A
worker processes its first task immediately and uses the existing short
25-µs/maximum-batch time quantum for any additional local tasks. Per-worker
queue depth is controlled by `FRAMEWORK_EPOLL_QUEUE_DEPTH` (default 8, range
1-1024); batch count remains controlled by `FRAMEWORK_EPOLL_BATCH` (default 2),
and the time quantum by `FRAMEWORK_EPOLL_BATCH_BUDGET_US` (default 25 µs).

The queue architecture was compared directly against commit `91b33a1` (shared
jobs channel) using three independent process pairs at 4,096 idle connections,
GOMAXPROCS=2, 16 workers, 64 concurrent clients, 3,000 configured requests,
300 churn cycles, and 64 KiB buffered uploads. Medians:

| Scheduler | Request req/s | Request p95 | Request p99 |
|---|---:|---:|---:|
| Shared channel | 37,095 | 3,209 µs | 4,378 µs |
| Sharded, load-aware queues (depth 8) | 38,437 | 2,429 µs | 4,938 µs |

The sharded scheduler improved throughput by 3.6% and p95 by 24.3%, but p99
regressed by 12.8%. This is not a uniformly better result and does not establish
that queue sharding alone resolves tail latency.

Queue-depth and worker-count sweeps used three independent Standard/Reactor
process pairs per completed setting. At 16 workers and batch 2, depth 8 was the
best of the completed depth settings:

| Queue depth | Standard req/s | Reactor req/s | Reactor p95 | Reactor p99 |
|---:|---:|---:|---:|---:|
| 4 | 63,040 | 34,935 | 3,064 µs | 5,222 µs |
| 8 | 60,170 | 38,753 | 2,624 µs | 4,265 µs |
| 16 | 61,007 | 35,304 | 2,985 µs | 5,042 µs |

At depth 8 and batch 2, 8 workers produced 38.1k req/s, 2.45 ms p95, and
4.04 ms p99; 16 workers produced 38.8k req/s, 2.62 ms p95, and 4.27 ms p99;
32 workers regressed to 33.4k req/s, 2.61 ms p95, and 4.55 ms p99. These are
separate paired runs with host variation; they do not prove a universal worker
count optimum. A depth-8 batch-1 run brought p95/p99 closer to its Standard
pair, but request throughput was still 25% lower. Batch 4 regressed throughput
and tail latency. Larger local batches are not retained.

The default was changed to 8 workers per 2 GOMAXPROCS, queue depth 8, batch 2,
and a 25-µs time quantum. A final no-override, no-Trace three-pair run verified
the defaults at 4,096 idle connections:

| Metric | Standard | Reactor | Reactor vs Standard |
|---|---:|---:|---:|
| Throughput | 56,056 req/s | 37,568 req/s | -33.0% |
| p95 | 1,965 µs | 2,892 µs | +47.2% |
| p99 | 3,879 µs | 5,058 µs | +30.4% |

This confirms that the current sharded worker scheduler still fails all three
acceptance dimensions. The implementation and tests are retained for review as
an incremental scheduling experiment, not as a performance-gate pass. Continue
with Worker wakeup/runnable scheduling and fairness; do not start the 64-KiB
upload-path refactor until request throughput, p95, and p99 all reach Standard.

### Shared FIFO worker queue and CPU-scaled worker count (2026-12-09)

The previous scheduler allocated one bounded channel per worker and scanned
all shards on every dispatch to estimate queue depth and worker activity. The
performance CI runs with `GOMAXPROCS=2`, while the old default created eight
workers. This introduced avoidable queue selection, atomics, and excess
runnable workers on a two-P CPU budget.

The current experiment replaces the per-worker channels with one bounded FIFO
queue consumed by the worker pool. The dispatcher performs one nonblocking
send; workers naturally take the next task when available. Overflow remains
bounded and FIFO in a separate pending list. The default worker count now
tracks `GOMAXPROCS` rather than multiplying it by four. Explicit
`FRAMEWORK_EPOLL_WORKERS` remains available for controlled CI comparisons.

This is an experiment, not a claimed performance win. It must pass the normal
correctness/Race CI and the isolated three-run Standard/Reactor performance
gate before being retained. In particular, throughput and p95/p99 at 512,
1024, and 4096 connections must meet the existing Standard thresholds.

### Experimental worker-owned epoll I/O (2026-12-09)

The Linux reactor has an opt-in `FRAMEWORK_EPOLL_WORKER_IO=1` path for the
worker-owned I/O experiment. It registers sockets with `EPOLLONESHOT` and moves
nonblocking reads, request framing, handler execution, and response draining
onto the same worker task. The dispatcher only waits for readiness and queues
the connection. The worker rearms read/write interest after the complete task,
including the `EAGAIN` path. The normal runtime default remains unchanged until
correctness CI and the isolated Standard-vs-Reactor performance gate both pass.

### Reserve a P for the epoll dispatcher (2026-12-09)

The previous default assigned `GOMAXPROCS` workers while also running one
active epoll dispatcher. A controlled CI comparison at `GOMAXPROCS=2` showed
that one request worker performed better than two workers:

| Idle connections | Standard req/s | Reactor req/s | Reactor p95 | Reactor p99 |
|---:|---:|---:|---:|---:|
| 512 | 59,794 | 41,634 | 2,715 µs | 4,440 µs |
| 1,024 | 66,323 | 40,021 | 2,838 µs | 4,449 µs |
| 4,096 | 67,039 | 40,049 | 2,489 µs | 4,267 µs |

Against the immediately preceding two-worker run, one worker improved Reactor
throughput by roughly 25-33% and reduced p95/p99 at all three connection counts.
The runs are separate hosted-runner samples, so the size of the gain is
observational; the consistent direction justifies reserving one P by default.
The default is now `max(1, GOMAXPROCS-1)`, with
`FRAMEWORK_EPOLL_WORKERS` retained as an explicit override. This is an
incremental improvement, not a performance-gate pass: throughput remains
roughly 30-40% below Standard, and p95/p99 plus buffered-upload metrics still
miss their thresholds. Do not promote Reactor to Auto on this evidence.

## Socket I/O and response-write investigation (2026-12-23)

Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254, `GOMAXPROCS=2`. The
transportstress matrix used independent Standard/Reactor processes, 64 request
clients, 3,000 requests, 200 churn cycles, 64 KiB uploads, and two idle
connection populations. The response microbenchmarks use a persistent
fasthttp client and fixed response bodies.

### Syscall observations

With worker-owned I/O enabled, the small 204 workload performs approximately
one socket read and one socket write per request. A 64 KiB or 1 MiB response
using the existing fasthttp serializer performs two socket writes: the header
is flushed and the body is written separately. This is visible in
`FRAMEWORK_EPOLL_STATS=1` (`write_calls` is about 2x completed requests for
large responses). There were no short writes or EAGAINs in the loopback
microbenchmarks; backpressure is covered separately by the 8 MiB response test.

### Worker scheduling comparison

Independent `BenchmarkHTTPTransport` runs showed the per-worker epoll-poller
mode avoids the shared-dispatcher handoff and improves Reactor latency, but it
still does not beat Standard. At two Ps, the three-run median results were:

| Workload | Standard | Reactor worker-poller (2) | Reactor delta |
|---|---:|---:|---:|
| Empty 204 | 23.0 us/op | 32.6 us/op | +41.7% |
| 64 KiB response | 40.4 us/op | 52.7 us/op | +30.4% |
| 1 MiB response | 329.4 us/op | 461.5 us/op | +40.1% |

The worker-poller worker-count sweep was workload-dependent: one poller was
best for empty responses, while two pollers were better for 64 KiB responses;
four pollers did not consistently improve either. No worker count is promoted
as a universal default. Standard remains the production default.

### Response batching experiments (not retained)

Two prototypes were measured and rejected as default implementations:

1. A pooled 128 KiB `bufio.Writer` for medium responses reduced socket writes
   from two to one, but did not produce a stable latency improvement. It also
   increases per-active-response scratch-buffer residency.
2. A raw `unix.Writev` path combined the header and body into one syscall and
   reduced 64 KiB/1 MiB response writes from two syscalls to one. However, the
   64 KiB benchmark did not show a reliable end-to-end gain, while the 1 MiB
   response benchmark regressed materially (roughly 0.54–0.69 ms/op in repeated
   runs versus roughly 0.46 ms/op for the existing Reactor path in the same
   host session). The profile attributed substantial CPU time to the raw
   syscall path. The prototype was removed rather than retaining a lower
   syscall count that made the actual workload slower.

This is an important acceptance rule: syscall count is a diagnostic metric,
not the optimization objective. Keep an implementation only when repeated
end-to-end throughput/latency improves without breaking partial-write,
backpressure, deadline, half-close, or shutdown semantics.

### Stability correction: edge-triggered half-close

Worker-owned I/O previously stopped reading after a short read, assuming that
all queued bytes had been drained. With `EPOLLRDHUP`, a complete request and a
FIN can arrive in the same edge: the first read can return the request bytes
(short of the ring capacity), while a subsequent read is required to observe
EOF. Returning early consumed the only edge and could leave the response
unsent. The dispatcher and worker-poller now preserve an RDHUP-pending flag;
`readReadyWorkerOwned` continues draining only for that flagged event until it
observes EOF or EAGAIN. Normal short reads still return immediately, avoiding
an extra read syscall on the common path.

Regression validation:

- `TestReactorCompletesBufferedRequestBeforePeerHalfClose`, 10 repetitions
  with `FRAMEWORK_EPOLL_WORKER_IO=1` — passed.
- The same test, 10 repetitions with `FRAMEWORK_EPOLL_WORKER_POLLER=1` — passed.
- `TestReactorLargeResponseSurvivesBackpressure`, 5 repetitions in worker-
  poller mode — passed; validates response integrity after delayed client reads.
- Full `go test ./...` in the default configuration — passed.
- Full `go test ./httpx/transport` in worker-I/O and worker-poller modes — passed.

### Per-poller worker-queue experiment (rejected)

A second scheduler prototype moved connection turns from the epoll poller
loop to a bounded local worker queue, allowing the poller to keep draining
readiness while workers executed handlers. With two pollers and
`GOMAXPROCS=2`, one worker per poller regressed the empty-response benchmark
from about 32.6 to 47.7 us/op and the 64 KiB response from about 52.7 to
62.4 us/op. Increasing to two or four workers per poller did not recover the
loss (empty responses remained about 42.7 us/op; 64 KiB responses about
62–65 us/op). The extra queue handoff and scheduling cost outweighed the
benefit of keeping the poller loop unblocked. This prototype was removed;
connection turns remain inline on their owning poller until a design can
reduce handoff cost without serializing unrelated connections.

### Worker-queue ownership and request-body read-hint experiments (rejected)

Additional three-run transportstress matrices compared the current per-connection
worker-shard queue with a shared worker queue, using `GOMAXPROCS=2`, 64 clients,
500 churn cycles, 5,000 small requests, and 64 KiB buffered uploads.

- The shared queue with two workers improved the small-request throughput
  ratio to Standard to roughly 0.74–0.79 across the three connection counts,
  compared with roughly 0.51–0.56 in the CI four-shard configuration. However,
  p95 varied from near parity to +45%, and 64 KiB upload throughput remained
  27–46% lower. One and four workers were less consistent.
- The shared-queue prototype also failed the existing
  `TestReactorHonorsMaxConnsPerIP` and
  `TestReactorHonorsGlobalConcurrencyLimit` cases: rejection responses queued
  during accept were not reliably delivered. The unsharded queue option was
  removed; per-connection worker ownership remains in place.

A separate fixed-Content-Length read hint prototype paused after the first full
4 KiB socket read, parsed the header, and pre-sized the connection ring for a
64 KiB body. In an isolated upload run it reduced `read_calls` from 394 to 193
for 64 buffered uploads (including readiness/EAGAIN reads). Despite that syscall
reduction, the full matrix showed inconsistent or worse request latency, and
worker-I/O runs intermittently timed out in connection-limit rejection tests.
The hint and early-yield path were removed. A lower read syscall count is not
accepted unless request lifecycle, rejection handling, and end-to-end latency
all remain correct.


### Worker count tuning for worker-owned I/O

With `GOMAXPROCS=2`, a three-run Box matrix suggested two sharded workers were
more balanced than one or four: throughput was 0.680/0.689/0.646 of Standard,
p95 was 1.328/1.263/1.383x, and buffered-upload throughput was
0.674/0.753/0.665 of Standard. This did not reproduce on the hosted CI runner:
the two-worker run produced throughput ratios 0.504/0.500/0.537, p95 ratios
1.732/1.968/1.728, and upload-throughput ratios 0.636/0.549/0.379. The
four-worker CI run was also below acceptance, but was not consistently worse
across all scenarios. The workflow therefore retains its original four-worker
setting rather than promoting a host-specific tuning result. Worker count
remains an open workload/host-dependent variable.

### Cross-connection pooled request-buffer experiment (2026-12-23)

The 64 KiB buffered-upload profile identified `byteRing.grow` as an avoidable
allocation source. Before this experiment, the ring grew through the 4/8/16/32/64/128 KiB
classes for each upload. `TakeBuffered` transferred the final ring allocation to
request state, and the intermediate allocations were discarded; a persistent
upload connection therefore repeated the same growth and copy sequence on every
request.

The retained prototype adds power-of-two shared buffer pools for 4 KiB through
1 MiB ring storage. Ring growth returns superseded storage to the matching pool;
large completed request buffers are returned after the handler has finished,
while small buffers retain the existing per-connection spare-buffer behavior.
Buffers larger than 1 MiB are not retained by the shared pool. The pool is
process-local and uses `sync.Pool`, so it is opportunistic rather than a hard
memory-capacity guarantee.

On the same Linux/amd64 Box host (`GOMAXPROCS=2`, four Reactor workers, worker-owned
I/O), the profiled persistent-connection 64 KiB upload benchmark changed from
114.7 us/op, 257,153 B/op and 7 allocs/op to 63.6 us/op, 202 B/op and 6 allocs/op.
This is a substantial reduction in allocation pressure and a repeatable local
latency improvement; it is not evidence of parity with Standard.

A three-run independent-process stress matrix (512/1,024/4,096 idle connections,
64 clients, 5,000 requests, 500 churn cycles and 64 KiB buffered uploads) showed:

| Idle connections | Request throughput ratio | Request p95 ratio | Upload throughput ratio | Upload p95 ratio |
|---:|---:|---:|---:|---:|
| 512 | 0.591 | 1.639x | 0.906 | 1.086x |
| 1,024 | 0.666 | 1.516x | 1.125 | 1.013x |
| 4,096 | 0.719 | 1.064x | 1.554 | 0.599x |

HeapAlloc and RSS remained below Standard (ratios 0.61–0.62 and 0.53–0.57
respectively), with zero request errors. The 64 KiB upload path improved materially
at 1,024 and 4,096 connections, but missed the upload gate at 512 connections.
The main request throughput and p95 gates still fail at every connection count;
the complete aggregate gate therefore remains failed. Keep Standard as the
reference and do not merge on the strength of the upload result alone.

The 1 MiB buffered-upload benchmark remains a separate unresolved case: Reactor
was approximately 0.84–1.02 ms/op versus 0.22 ms/op for Standard, with about
2.35 MB/op and 18 allocs/op. The 2 MiB ring capacity needed for a 1 MiB body plus
headers is intentionally outside the current shared pool limit. Extending the
pool to retain 2 MiB buffers without a memory-residency analysis would risk
trading CPU/allocation pressure for excessive retained memory.

A separate shared-epoll/multiple-waiter prototype was also rejected. It could
not reliably preserve the existing event/handler progress contract and caused
idle keep-alive tests to hang; no shared-poller code remains in the runtime.

The hosted CI run for commit `b4900fa` (run
[51310458447](https://github.com/aisearchkit/framework/actions/runs/51310458447))
did not reproduce a general upload or throughput win. Its aggregate ratios were:

| Idle connections | Request throughput | Request p95 | Request p99 | 64 KiB upload throughput | Upload p95 |
|---:|---:|---:|---:|---:|---:|
| 512 | 0.583 | 1.500x | 1.254x | 0.942 | 0.845x |
| 1,024 | 0.440 | 2.285x | 2.306x | 0.574 | 1.715x |
| 4,096 | 0.505 | 1.876x | 1.918x | 0.696 | 1.358x |

Memory and goroutine gates passed, but every main-request throughput/latency gate
failed, as did most upload gates. The local improvement is therefore host- and
workload-sensitive and cannot be treated as an accepted performance gain.

A follow-up worker-owned fast path that skipped the connection mutex in
`TakeBuffered`/`RecycleBuffer` and avoided an unconditional deferred write-state
lock was measured locally and reverted: it did not improve the 204-byte request
benchmark or the 64 KiB upload benchmark consistently. The remaining CPU profile
shows very little mutex contention. The next investigation should compare the
raw socket write and custom `epoll_wait` costs against Go's runtime netpoll path,
not add more speculative lock elision.

### Raw write versus Go net.Conn write microbenchmark

A standalone loopback TCP microbenchmark compared `net.Conn.Write` with one
`syscall.Write` on the accepted socket, using a 1-byte payload to avoid filling
the nonblocking send queue. Across five 3-second samples, `net.Conn.Write` was
about 7.1–7.6 us/op and raw `syscall.Write` about 6.7–7.6 us/op. The ranges
substantially overlap. A 64-byte variant hit partial writes/EAGAIN in the raw
case and was not treated as a valid apples-to-apples comparison.

This does not support replacing Reactor's raw write with `net.Conn.Write` as a
standalone optimization. In the hosted profile, Reactor's `unix.Write` path
accounted for about 13.24 s cumulative over 1.66 million requests, while
`unix.EpollWait` accounted for about 4.92 s. Standard's `net.Conn.Write` path
accounted for about 17.36 s over 2.64 million requests, and `runtime.netpoll`
about 1.05 s. These profile stacks are not a perfect syscall-for-syscall
comparison, but they point to event wait/dispatch as a stronger next hypothesis
than swapping the write wrapper.

### Dynamic worker-shard assignment experiment (local, 2026-12-23)

A follow-up scheduler experiment assigned each ready connection task to the next
worker shard instead of keeping a connection on the shard selected at accept time. It preserved the per-connection `scheduled` exclusion and retained
bounded per-worker queues. In a three-run local matrix, the 512-connection case
improved request throughput/p95 and 64 KiB upload throughput, but the 1,024 and
4,096 connection cases regressed request throughput and p95; upload results
also changed direction across connection counts. This is not a stable
improvement and the dynamic-shard code was reverted. The existing per-connection
shard ownership remains the baseline.

A second hosted run of the same code (`f4fde93`, run
[51312491802](https://github.com/aisearchkit/framework/actions/runs/51312491802))
confirmed that the main-request gap is persistent, even though the upload result
varied between runs:

| Idle connections | Request throughput | Request p95 | Request p99 | 64 KiB upload throughput | Upload p95 |
|---:|---:|---:|---:|---:|---:|
| 512 | 0.575 | 1.527x | 1.416x | 1.083 | 0.961x |
| 1,024 | 0.482 | 1.933x | 1.932x | 0.955 | 1.025x |
| 4,096 | 0.536 | 1.726x | 1.432x | 0.880 | 1.144x |

The second run again passed memory, idle-goroutine and error checks, but failed
all main-request throughput/latency gates and the 4,096-connection upload gates.

### Dispatcher and worker-handoff instrumentation (2026-12-23)

`FRAMEWORK_EPOLL_STATS=1` now reports diagnostic-only timing totals for
`epoll_wait`, dispatcher event-batch processing, `schedule`, worker queue wait,
and worker execution. It also reports direct versus overflow enqueues and
per-worker-shard task counts, queue-wait totals, execution totals, and sampled
queue depth. Timing calls and queue-depth sampling are guarded by the stats
flag; this instrumentation is not enabled in normal runs.

A local Linux/amd64 run (`GOMAXPROCS=2`, four workers, 5,000 small requests,
64 concurrent clients) showed, for the request phase:

- `event_batch_ns`: about 1.8 ms total across about 5,000 events (roughly
  0.36 us/event).
- `schedule_ns`: about 0.83 ms total (roughly 0.17 us/task).
- `worker_queue_wait_ns`: about 4.26 s cumulative across 5,000 tasks (roughly
  0.85 ms/task).
- `worker_run_ns`: about 73.7 ms cumulative (roughly 14.7 us/task).
- Worker shard task counts were balanced (about 1,225–1,275 turns each); each
  shard's sampled queue depth averaged about six, with a maximum around 14.

These are cumulative measurements across concurrent workers. `epoll_wait_ns`
is blocking wall time, not dispatcher CPU time, and must not be interpreted as
CPU cost. The dispatcher event-batch and enqueue code itself accounts for a
small amount of measured time; worker queue wait is the much larger latency
component. The similar per-shard queue-wait totals and task counts do not
indicate a single hot shard.

A runtime trace scheduler-delay profile attributed about 455 ms (10.2% of the
sampled scheduler-delay total) to `runtime.selectnbsend`, with the Reactor
`Loop.schedule` path in its cumulative stack. This is a scheduler-delay
profile, not a CPU profile; it is a lead to investigate worker wake/runnable
latency, not proof that channel sends consume 10% of CPU.

A queue-capacity sweep (`FRAMEWORK_EPOLL_QUEUE_DEPTH=1,2,4,8`, two independent
runs per setting) did not identify a stable winner. Queue depth 1 reduced the
sampled queue-depth average but increased overflow into the pending queue;
queue depths 2/4/8 produced similar average worker wait, while throughput and
upload results varied between runs. The matrix had only two samples and is
exploratory, not an acceptance result. The default queue depth remains
unchanged.

Current conclusion: the dispatcher is not yet demonstrated to be the primary
CPU bottleneck. The next controlled experiment should isolate worker runnable
latency and task-queue service time, ideally with per-worker runtime trace
correlation and an equivalent Standard trace, before changing queue topology
or moving work into the dispatcher.

### Hosted profile correlation and least-loaded-shard trial

The hosted profile from run
[51323683877](https://github.com/aisearchkit/framework/actions/runs/51323683877)
provides a second view of the same problem. The profile workload completed
1,646,061 Reactor requests versus 2,675,754 Standard requests. CPU-profile
sample totals were 26.87 s and 30.23 s respectively, or approximately 16.3 us
per Reactor request versus 11.3 us per Standard request. These are sampled CPU
profile totals, not a wall-clock latency metric.

`Loop.schedule` had about 0.46 s cumulative samples (1.71%); `Loop.dispatch`
about 0.22 s (0.82%). The Reactor profile showed `EpollWait` at 5.38 s
cumulative (20.0%), while Standard's `runtime.netpoll` was about 1.06 s
cumulative (3.51%). This is not a direct apples-to-apples function comparison,
but it argues against treating dispatcher Go code as the main CPU consumer.
Both profiles were dominated by syscall stacks (`Syscall6` flat 77.4% Reactor,
79.0% Standard). Reactor's `unix.Write` cumulative cost was about 12.8 s for
1.65 million requests, versus Standard's `net.Conn.Write` about 17.3 s for
2.68 million requests. Per request, Reactor's write path is still more costly.

The server-side stats line recorded 508.96 s cumulative worker queue wait over
1.64 million turns (about 310 us/turn), versus 22.12 s cumulative worker run
(about 13.5 us/turn). Shard task counts were 443k / 397k / 496k / 307k; the
lowest-loaded shard handled about 38% fewer turns than the busiest. This is
consistent with uneven connection-to-shard traffic distribution, although it
does not by itself prove that rebalancing will improve end-to-end throughput.

An opt-in least-loaded-shard prototype (`FRAMEWORK_EPOLL_BALANCE_SHARDS=1`)
was tried using each shard's active flag, queue length and pending count. The
focused half-close/backpressure tests passed, but the 1,024-connection stress
matrix hit a client request timeout. The experiment was reverted; it is not in
the runtime. This reinforces the requirement to preserve per-connection
serialization and backpressure semantics before considering a new scheduler.

### Worker trace correlation and shard service-time visibility (2026-12-23)

The next diagnostic increment keeps the scheduling model unchanged and adds
correlation rather than a new dispatch policy:

- Each shared-queue Worker goroutine is represented as a named runtime-trace
task (`epoll.worker.N`). Its dequeue and turn-complete events include the
connection event key and assigned shard, making Worker goroutine activity
visible alongside Go scheduler state in an execution trace.
- Connection trace contexts receive queue-dequeue events with the measured
queue residence time and shard, followed by measured Worker turn duration.
This links the request/connection trace to the Worker trace without relying on
wall-clock correlation across goroutines.
- Per-shard stats now include average and maximum queue wait and Worker run
time, in addition to cumulative totals and queue-depth samples. This helps
separate a shard with many expensive turns from one with a long queue.

The runtime-trace task instrumentation is active only while `runtime/trace` is
enabled when the Worker goroutine starts; start the trace before starting the
server so the long-lived Worker tasks are present in the capture. Aggregate
timing and per-shard max counters remain behind
`FRAMEWORK_EPOLL_STATS=1`. Trace collection itself is diagnostic and must not
be used as the uninstrumented throughput result; compare trace-on and trace-off
runs to quantify its overhead.

The measurements are intentionally descriptive: queue residence still
includes both time waiting for a Worker to receive the task and time a runnable
Worker waits for Go runtime scheduling. The execution trace is required to
separate those intervals. These counters do not claim to measure runnable
latency directly, and no queue, Worker-count, or shard-assignment policy has
been changed.

### Same-runner Standard/Reactor diagnostic matrix

`scripts/profile-transport-matrix.sh` and the `diagnostics` workflow job run
four controlled cases sequentially on one `ubuntu-24.04` runner: Standard with
stats disabled/enabled and Reactor with `FRAMEWORK_EPOLL_STATS` disabled/enabled.
All cases share one Go build, Go version, GOMAXPROCS, configured Worker count,
client parallelism, request endpoint and duration. The Standard stats toggle is
a control case; it should not activate Reactor-only counters.

The job captures untraced server CPU profiles separately from four diagnostic
execution traces. Each trace is retained as a raw `.trace`; its scheduler-delay
profile is exported as `.sched.pprof`, with a text summary and pprof top output.
Trace-on throughput is attribution-only because runtime tracing perturbs the
scheduler. CPU profile runs are the untraced comparison for instrumentation
overhead. All raw artifacts are retained for inspection; the diagnostics job
does not modify or relax the aggregate performance acceptance gate.

The trace summarizer identifies named `epoll.worker.N` runtime tasks, matches
Worker goroutine state transitions, and reports Waiting → Runnable → Running
latency separately from queue-residence and Worker-turn samples. Queue
residence remains a distinct metric and must not be presented as scheduler
runnable latency.
## Router parameter-capture optimization (2026-12-23)

The route matcher previously allocated a `map[string]string` and eagerly
converted every matched parameter segment to a string, even when the handler
never called `Context.Param`. The matcher now stores up to four parameter
name/value pairs inline in a small value, borrows the request path bytes for
the duration of the handler, and converts a value to a string only when
`Context.Param` is called. More than four parameters use a bounded-by-route
overflow slice. The request path must not be retained after the handler; this
lifetime is part of the router contract.

Benchmark: `go test ./httpx -run '^$' -bench 'BenchmarkHandler(ParamRead)?$' -benchmem -benchtime=2s -count=5`.
Environment: Linux/amd64, Go 1.27.4, AMD EPYC 9254, GOMAXPROCS=2. Five-run
median for the existing `BenchmarkHandler` (dynamic route, parameter not read):

| Metric | Before | After | Change |
|---|---:|---:|---:|
| ns/op | 180.9 | 101.0 | -44.2% |
| B/op | 341 | 0 | -100% |
| allocs/op | 3 | 0 | -3 allocations |

A companion `BenchmarkHandlerParamRead` measures the case where the handler
actually reads the parameter: approximately 110.6 ns/op, 5 B/op, and 1 alloc/op
in this run. The string allocation is intentionally deferred until the API
returns an owned string. These are in-process microbenchmarks; they do not
predict end-to-end HTTP throughput.

Regression coverage verifies parameter backtracking, four inline parameters,
terminal wildcard capture, and zero allocations when a matched parameter is
not read. See `docs/engineering/verification-contracts.md` for the borrowed
request-path lifetime contract.

### Dispatcher-owned Reactor scheduling diagnostic baseline (2026-12-23)

A controlled local matrix compared Standard and the default Dispatcher-owned
Reactor path on one Linux/amd64 runner (AMD EPYC 9254, Go 1.27.4,
GOMAXPROCS=2, four explicitly configured Reactor workers, 32 clients, five
seconds per case). Worker-owned I/O and Worker Poller flags were explicitly
unset. The raw CPU profiles, benchmark JSON, execution traces and
scheduler-delay profiles are retained in the local
`artifacts/transport-diagnostics-A/` directory; the profile script is
reproducible with `scripts/profile-transport-matrix.sh`.

Untraced CPU-profile samples per completed request were approximately 12.85 µs
for Standard and 18.52 µs for Reactor with stats disabled (1.44x). With stats
enabled they were approximately 12.56 µs and 18.05 µs respectively. These are
sampling estimates, not wall-clock request latency or exact CPU cycles.

The Reactor stats-enabled run recorded:

- 375,545 successful write-queue enqueues for 375,545 requests (about one per
  request), with zero duplicate/coalesced enqueues.
- 50,777 non-empty write batches, or about 0.135 queue-wakeup writes per
  request; each batch contained about 7.4 connections on average.
- 24,034,934 copied response bytes, about 64 bytes per request.
- 33.05 seconds of cumulative write-queue residence, about 88 µs per enqueue.
- 15.61 seconds of cumulative Worker queue residence, about 41.6 µs per turn.

The 88 µs and 41.6 µs values are aggregate queue-residence sums divided by
request/turn counts. They are not end-to-end latency and cannot be expressed as
a fraction of request latency without a matching untraced latency measurement.
The `eventfd_write_calls` counter covers `wakeDispatcher` writes for the
write/ready queues, not every write to the shared wakefd (the accept loop has
its own write path). `eventfd_read_calls` counts successful dispatcher reads
from that shared wakefd.

The CPU profile showed more Go scheduler activity on Reactor: cumulative
`runtime.findRunnable` was 18.17% versus 6.86% for Standard, and flat
`runtime.futex` was 4.28% versus 0.75%. `Loop.schedule` itself was about 1.18%
flat. `drainPendingTasks` cumulative time must not be treated as queue-management
CPU alone because it includes `Conn.writeReady` and the socket write syscall.
The trace-on runs reduced Reactor throughput by roughly 81-83%; their scheduler
latencies are attribution-only and must not be used as normal-runtime latency
or acceptance data.

This baseline does not support prioritizing eventfd wake frequency or response
copy volume: both are already low per request. The next runtime experiments
should target Dispatcher-to-Worker scheduling and the request execution path,
with untraced paired throughput, p95/p99 and upload results as acceptance
criteria. A lower syscall count or queue-wait sum alone is not sufficient to
retain a change.

**Configuration caveat:** the local A matrix above explicitly used four
Workers. With `GOMAXPROCS=2`, the current `defaultReactorWorkers` returns two,
so that A sample isolates Dispatcher-owned I/O but is not the full production
default worker-count configuration. The merged PR's performance and profile
jobs also explicitly set four Workers and `FRAMEWORK_EPOLL_WORKER_IO=1`; their
red performance gate therefore measured the opt-in Worker-owned-I/O mode, not
the default Dispatcher-owned mode. The follow-up diagnostic workflow removes
those overrides and records the effective default worker count. Its profile
client parallelism is reduced to eight so the two-worker default can be
profiled without client-side timeouts. Do not use the previous Worker-owned-I/O
gate as evidence that the default Dispatcher-owned path has the same ratios.

### Initial default Dispatcher-owned Reactor CI baseline (2026-12-24, before Keep-Alive warmup correction)

The first corrected CI matrix (before the later Keep-Alive warmup correction) ran with GOMAXPROCS=2, the runtime-default two
Reactor Workers, Worker-owned I/O disabled, Worker Poller disabled, and three
independent Standard/Reactor pairs at each idle-connection population. Each
connection population ran on its own GitHub-hosted runner; Standard and Reactor
within a population ran sequentially on that same runner, with the execution
order alternated between repetitions. Do not compare absolute RPS across the
512/1,024/4,096 jobs because those jobs can be assigned different host CPUs.

The median of the three samples was:

| Idle connections | Standard RPS | Reactor RPS | Reactor / Standard | Standard P95 | Reactor P95 | Standard P99 | Reactor P99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 512 | 78,085 | 50,203 | 0.643 | 1,691 µs | 2,118 µs | 2,655 µs | 3,465 µs |
| 1,024 | 93,699 | 58,165 | 0.621 | 1,214 µs | 2,296 µs | 2,507 µs | 3,906 µs |
| 4,096 | 90,188 | 45,823 | 0.508 | 1,229 µs | 2,346 µs | 1,946 µs | 3,596 µs |

All recorded plain-request and upload workloads completed with zero errors.
Buffered-upload throughput ratios were 0.861, 1.061, and 0.435 respectively.
The strict Standard-relative performance gate therefore failed on throughput
and tail latency in the default Reactor path. This is an observed baseline
regression, not a passing performance result and not a reason to weaken the
acceptance thresholds.

The independent-process transportprofile run on the diagnostics runner also
measured 186,118 RPS for Standard and 98,976 RPS for default Reactor (0 errors,
15 seconds each; ratio 0.532). This avoids client CPU/profile contamination and
corroborates the stress-matrix result. The stress harness itself runs its
client and server in the same OS process, so its throughput and latency are
co-located end-to-end measurements; its RSS, heap and goroutine values include
both client and server. Use the separate-process profile benchmark for
server-only CPU attribution.

The stress harness now warms one persistent HTTP/1.1 connection per worker
before timed request and upload samples. This excludes initial TCP connection
setup and first-request effects from steady-state latency/upload measurements;
connection churn remains a separate phase. warmup_requests records the
excluded warmup count in each result. The workflow concurrency policy no
longer cancels an in-progress push benchmark when a manual run is dispatched,
so raw paired samples are retained.

**Acceptance status:** this PR corrects the default-mode measurement and
records the current regression. It does not claim Reactor has met the Standard
performance threshold. Runtime optimization and re-validation remain a
separate required step.

A same-runner local confirmation was repeated after adding explicit Keep-Alive
warmup to the stress harness (AMD EPYC 9254, GOMAXPROCS=2/default two Workers,
Worker-owned I/O and Worker Poller disabled, three paired repetitions per
connection population, 500 churn cycles, 5,000 requests, concurrency 64,
64 KiB uploads, TLS disabled). The hold period was shortened to one second for
this local confirmation. Median request throughput remained lower for Reactor:

| Idle connections | Standard RPS | Reactor RPS | Reactor / Standard | Standard P95 | Reactor P95 | Standard P99 | Reactor P99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 512 | 45,388 | 29,643 | 0.653 | 3,095 µs | 4,437 µs | 4,178 µs | 7,951 µs |
| 1,024 | 45,896 | 36,902 | 0.804 | 2,577 µs | 3,318 µs | 4,316 µs | 4,088 µs |
| 4,096 | 49,898 | 32,603 | 0.653 | 2,330 µs | 4,066 µs | 3,611 µs | 8,686 µs |

The warmed local buffered-upload throughput ratios were 1.197, 0.717, and
0.583; concurrent streaming-upload ratios were 0.965, 1.108, and 0.703.
All request and upload samples completed without errors. This is a reduced
local confirmation, not a replacement for the full CI matrix, but it shows
that excluding initial Keep-Alive connection setup does not remove the
steady-state Reactor request-throughput regression. The diagnostic matrix now
alternates Standard/Reactor order across stats pairs to reduce sequential
runner drift.

### 4096-connection / 32-64 concurrency stability finding

The corrected CI run's second Reactor repetition at 4,096 idle connections
stalled in the plain-request latency phase and hit the per-scenario timeout.
This was not limited to the co-located stress harness: a separate-process
transportprofile client at GOMAXPROCS=2 completed Standard at 120,361 RPS
with zero errors, while the default Reactor at parallelism 64 completed only
5,513 requests with 256 errors in 20 seconds. Additional Reactor-only runs
showed a sharp failure boundary on this runner: parallelism 8 and 16 completed
without errors, while 32 and 64 developed request timeouts.

A same-process 4,096-connection reproduction at concurrency 64 also failed
intermittently: one Reactor repetition completed 1,033 attempted requests,
reported 64 client timeouts, and stopped before the remaining requests. The
stress harness now records attempted versus successful requests, stops the
latency phase on the first request error, uses a five-second request timeout,
and emits phase-level progress. This prevents a real stall from being hidden
inside a long sequence of repeated client timeouts.

The no-trace stats run at parallelism 32 recorded 28,861 scheduled tasks but
only 28,797 tasks entering the worker queue; the 64-task difference matched
the 64 client timeouts. A local diagnostic-only change that rechecks the
bounded worker queue under pendingMu before appending to the pending list
eliminated the reproduction in ten consecutive 4,096-connection repetitions
and separate-process parallelism-32/64 runs. That runtime change is
intentionally not part of this measurement-baseline PR; it requires its own
correctness test and follow-up PR. Until then, the current Reactor must be
considered unstable at this concurrency/connection combination.

### Worker pending-queue handoff race (PR #12)

A producer can observe the bounded worker queue as full, then race with a
worker that dequeues an item and runs promotePending while the pending list
is still empty. If the producer subsequently appends to the pending list
without rechecking the now-available bounded queue slot, no worker is left to
trigger another promotion and the scheduled connection can remain stranded.

The enqueue path now performs a second nonblocking send while holding
pendingMu, before appending to the pending list. The promotion path also
checks pendingCount only after acquiring the same mutex, so the empty-list
observation and pending-list insertion are serialized. The same handoff rule
is applied to both the shared Dispatcher-owned worker queue and the optional
per-shard Worker-owned-I/O queues.

Deterministic unit tests cover both interleavings: a slot becoming available
between the optimistic send and the locked enqueue must result in a direct
queue send, while a still-full queue must preserve FIFO overflow accounting.
The 4,096-idle-connection stress test was repeated ten times each at
32 and 64 client concurrency on the same runner (GOMAXPROCS=2, default
two Workers, 500 connection-churn cycles, 5,000 requests, 64 KiB uploads).
All 40 Standard/Reactor runs completed with zero request or upload errors.
This validates the observed stall regression scenario; it does not claim that
Reactor has met the Standard-relative performance gate.

### Dispatcher-to-Worker queue diagnostics (2026-12-25)

A new isolated profile matrix was captured on the same Linux/amd64 runner
(Go 1.27.4, AMD EPYC 9254, GOMAXPROCS=2, default two Reactor Workers,
parallelism=8, five seconds per case). The raw profiles, traces, server logs,
benchmark JSON and environment are retained in
`artifacts/transport-diagnostics-B/`. The non-traced samples reported:

| Backend / stats | Requests/s | Requests | Errors |
|---|---:|---:|---:|
| Standard, stats off | 99,984 | 499,925 | 0 |
| Standard, stats on | 94,590 | 472,956 | 0 |
| Reactor, stats off | 66,178 | 330,896 | 0 |
| Reactor, stats on | 62,086 | 310,437 | 0 |

The stats-on/off differences are confounded by sequential runner drift; the
Standard control changed by a similar proportion. Do not treat this single
matrix as a precise measurement of instrumentation overhead. Trace-on runs
are attribution-only and are not used for throughput comparisons.

The Reactor stats-on run with two Workers recorded 310,438 worker turns:

- Worker channel residence averaged 27.75 µs per dequeue.
- Worker execution averaged 2.57 µs per turn.
- The sampled channel depth averaged 1.07 entries and peaked at 6.
- No pending-queue overflow occurred at parallelism 8.
- The process-wide Go scheduler-latency histogram contained 16,906 samples;
  its approximate p50 bucket was 10.2–12.3 µs, p90/p95 65.5–81.9 µs, and p99
  98.3–114.7 µs. This histogram is runtime-wide, not Worker-specific.

The queue-depth metric now includes both the bounded channel and its pending
FIFO, rather than reporting only channel occupancy. Per-Worker totals and
averages are emitted when `FRAMEWORK_EPOLL_STATS=1`; these counters are
observability-only and do not alter scheduling policy.

The non-traced CPU profile still shows a scheduler-cost difference: Reactor
samples attributed 5.84% flat CPU to `runtime.futex` and 17.96% cumulative CPU
to `runtime.findRunnable`, compared with 0.8% flat and 8.77% cumulative for
Standard. `Loop.schedule` was about 0.15% flat / 3.36% cumulative, while
`Loop.dispatch` and `Conn.writeReady` include the underlying read/write syscall
work. These cumulative profile shares are attribution, not additive per-request
costs, but together with the short queue depth and longer dequeue residence
they make scheduler wake-up/dispatch overhead a stronger hypothesis than a
slow HTTP handler. More Workers did not produce a repeatable enough gain to
change the default; the next experiment should isolate handoff/wakeup behavior
without weakening the dispatcher ownership or shutdown guarantees.

#### Worker-count sweep

A separate five-second localhost sweep varied `FRAMEWORK_EPOLL_WORKERS` while
keeping GOMAXPROCS=2. The first pass used parallelism 8; the second used
parallelism 32. The parallelism-32 no-stats measurements were repeated three
times per Worker count, alternating order:

| Backend / Workers | Parallelism 8 (single sample) | Parallelism 32 (median of 3) |
|---|---:|---:|
| Standard | 94,299 req/s | 106,507 req/s |
| Reactor, 2 Workers | 62,647 req/s | 77,087 req/s |
| Reactor, 4 Workers | 63,508 req/s | — |
| Reactor, 8 Workers | 66,311 req/s | 72,800 req/s |
| Reactor, 16 Workers | 66,115 req/s | 78,438 req/s |

All samples completed with zero errors. At parallelism 32, the Reactor medians
were 72.4%, 68.4%, and 73.7% of the Standard median for 2, 8, and 16 Workers,
respectively. The 16-Worker result was only about 1.8% above the two-Worker
median, while the eight-Worker median was lower. This spread is within the
range where host noise and short-run variance can affect conclusions; it does
not justify changing the default worker count. The detailed outputs are in
`artifacts/worker-sweep-20261225/`.

A stats-on parallelism-32 diagnostic pass with two Workers recorded a 42.11 µs
average channel residence, 2.12 µs average Worker execution, and combined
channel-plus-pending depth averaging 3.95 (maximum 30). It observed about 24.8k
insertions into the pending FIFO; the four-, eight-, and sixteen-Worker samples
had no pending insertions. That is a queue-pressure observation, not a
lost-task or correctness failure: all client runs completed without errors.
Stats-on throughput is not
used for the worker-count comparison because instrumentation changes the hot
path. The next optimization should investigate why the Dispatcher/Worker path
remains slower than Standard under high concurrency, rather than simply
increasing the Worker count or enlarging the queue. Keep Standard as the
production default and Reactor experimental until repeated, process-isolated
stress, tail-latency, upload and lifecycle gates demonstrate otherwise.

### Earlier short-upload acceptance run (2026-12-25)

The current implementation coalesces accept-loop EventFD notifications, keeps
request input in a contiguous ring-buffer view until ownership transfers to a
Worker, caches the parsed request-frame length across readiness notifications,
and uses a bounded shared Worker queue sized from the configured worker count
and queue depth. The default shared Worker pool is capped at four; worker-direct
body writes remain opt-in. The per-turn worker-pool scaling mechanism was
removed because its additional lock/channel checks did not provide a repeatable
benefit in the active-connection matrix.

The initial stress harness used 200,000 plain requests and ten 64 KiB uploads per
upload client. This was later extended because the upload timing window was too short. Each upload client owns a separate HTTP transport and warms its
own persistent connection before measurement, so the timed upload phase
measures repeated uploads on established keep-alive connections rather than
including TCP setup. Standard and Reactor use the same warm-up and request
counts. The local matrix used Linux/amd64, Go 1.27.4, server GOMAXPROCS=4,
client GOMAXPROCS=2, concurrency 64, 500 connection-churn cycles, three
independent pairs per connection count, and no TLS. The server used 38 Workers
at 512/1,024 connections and 39 at 4,096 connections.

| Idle connections | Request RPS ratio | Request p95 ratio | Request p99 ratio | Upload RPS ratio | Upload p95 ratio | Upload p99 ratio |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 0.985 | 1.029 | 1.059 | 1.093 | 0.796 | 0.790 |
| 1,024 | 0.914 | 1.115 | 1.172 | 1.008 | 0.768 | 0.702 |
| 4,096 | 0.987 | 0.998 | 1.032 | 1.046 | 0.942 | 1.073 |

Ratios are Reactor divided by Standard; above 1.0 is better for throughput and
worse for latency. All runs completed with zero request or upload errors.
Reactor reduced HeapAlloc delta by approximately 53% at all three connection
counts and reduced RSS delta by approximately 51%, 61%, and 68%, respectively.
Its idle goroutine count remained close to one or two versus 513, 1,025, and
4,097 for Standard.

**Acceptance remains failed.** The 1,024-connection request throughput and
tail-latency regressions are material; the 512-connection request p99 and
4,096-connection upload p99 also exceed the current 5% limit. The memory and
goroutine advantages do not waive these gates. Keep Standard as the default
and Reactor experimental; do not publish a performance-success claim until a
new process-isolated matrix passes every threshold.

### Sustained process-isolated acceptance run (2026-12-26)

The stress harness now measures 400,000 plain requests and 100 x 64 KiB uploads
per concurrent upload client (6,400 uploads per run). Each upload client owns a
separate HTTP transport and warms its own persistent connection before the
timed phase. It also keeps the requested idle connections open through churn,
request, and upload phases. This corrects the earlier harness, which closed the
idle sockets before measuring active throughput and therefore did not test the
combined connection-count/workload condition. Standard and Reactor are run in
separate server processes; three independent pairs are collected per count.

Environment: Linux/amd64, Go 1.27.4, server GOMAXPROCS=4, client GOMAXPROCS=2,
64 concurrent clients, 500 connection-churn cycles, no TLS. The default Reactor
pool used four Workers. Worker-owned-I/O, worker-poller, and worker-direct-write
experimental modes were disabled.
The ratios below are medians of the three independent runs; Reactor is divided
by Standard. For throughput, a value below 1.0 is slower. For latency, a value
above 1.0 is slower.

| Idle connections | Request RPS | Request p95 | Request p99 | Upload RPS | Upload p95 | Upload p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 0.819 | 1.240 | 1.308 | 0.837 | 1.244 | 1.053 |
| 1,024 | 0.895 | 1.071 | 1.055 | 0.678 | 1.442 | 1.292 |
| 4,096 | 0.981 | 1.030 | 1.081 | 0.869 | 1.090 | 1.005 |

The current acceptance limits remain 95% of Standard throughput and no more
than 5% higher p95/p99 latency. **The matrix does not pass**:

- 512 connections: request throughput is 18% lower; request p95/p99 and upload
  throughput/p95 are also outside the limits.
- 1,024 connections: request throughput is 10% lower and upload throughput is
  32% lower; both workloads exceed at least one latency limit.
- 4,096 connections: request throughput is close to Standard but p99 is 8%
  higher; upload throughput is 13% lower and upload p95 is 9% higher.

The memory and idle-goroutine advantages remain material. Median deltas from
the earlier idle-only measurement are not directly comparable to this active
connection test and are intentionally not used as acceptance evidence here.

All measured request and upload runs completed with zero errors. Lower memory
use and goroutine count do not waive the throughput or tail-latency gates.
Keep Standard as the production default and Reactor experimental. The latest
ratios also varied materially between adjacent test batches, so the next pass
must use a quieter or separately hosted load generator before a tuning decision
is treated as stable.

A CPU profile from an exploratory 4,096-connection sustained workload
(GOMAXPROCS=11, 48 Workers) points to the next optimization area:
`internal/runtime/syscall/linux.Syscall6` accounted for 65.82% flat CPU
samples; `Loop.dispatch` accounted for 62.50% cumulative, `Loop.readReady`
15.27% cumulative, and `runtime.futex` 9.40% flat. These are
profile attributions, not additive costs, but they indicate that serialized
Dispatcher syscall work is still the dominant concern. The next experiment
should evaluate sharded/multiple dispatchers while preserving per-connection
serialization, close/cancellation behavior, and bounded queues. Increasing the
Worker count alone has not produced a stable pass across all three scenarios.


### Opt-in worker-poller ownership experiment (2026-12-27)

The Linux native Reactor now has an opt-in worker-poller path
(FRAMEWORK_EPOLL_WORKER_POLLER=1). It gives each accepted socket to one
epoll instance, uses a fast descriptor-to-connection lookup for the common
fd range, and starts with two pollers. At 1,536 active sockets it can start the
remaining configured pollers; below 1,024 it routes new accepts back to the
first two. New sockets are assigned to the least-loaded active poller to keep
the connection population balanced after expansion. The normal Reactor path
continues to use the shared dispatcher unless this environment flag is set.

A paired, process-isolated test used the four-CPU container with server CPU
affinity 0-1 and client affinity 2-3, GOMAXPROCS=2 on both processes,
64 concurrent clients, 400,000 small requests, 500 connection-churn cycles,
and 500 buffered 64 KiB uploads per client. EPOLL_WORKERS=2 was used for the
worker-poller variant. Results below are medians; the 512- and 1,024-connection
cases used three runs, while 4,096 used five runs.

| Idle connections | Request throughput ratio | Request p95 ratio | Request p99 ratio | Upload throughput ratio | Upload p95 ratio | Upload p99 ratio |
|---:|---:|---:|---:|---:|---:|---:|
| 512 | 1.061 | 0.967 | 0.941 | 1.050 | 1.000 | 1.004 |
| 1,024 | 1.138 | 0.856 | 0.894 | 1.042 | 0.944 | 0.973 |
| 4,096 | 0.946 | 1.022 | 0.885 | 0.963 | 1.066 | 1.082 |

All runs completed without request errors. The 4,096-connection case did not
meet the throughput gate: small-request throughput was 5.4% below Standard and
64 KiB upload throughput was 3.7% below Standard. Upload p95/p99 were also
6.6%/8.2% higher. Although the lower connection-count cases improved and
memory use was substantially lower, the full matrix is not a pass. Keep this
path opt-in and keep Standard as the production default. Increasing the poller
count to three or four on the two-P server did not produce a stable all-metric
win; higher counts could improve one workload while worsening another tail.

The worker-poller experiment is retained for further profiling, not promoted
as a general performance claim. Future changes must pass the same paired
matrix at 512, 1,024, and 4,096 connections, including throughput and both
p95/p99 distributions for small requests and buffered uploads.

A follow-up ownership audit found that deferred writes from a worker-poller
connection could still enter the shared Loop write queue, even though the
shared Dispatcher is not started in this mode. The worker-poller write queue
also handed drained entries to `Loop.schedule`, whose worker queues are absent
in this mode. Deferred output could therefore remain unserviced. The write
notification now routes through the connection's owning poller, and that
poller drains the write directly on its event-loop goroutine. A socket-pair
regression test verifies that queued bytes reach the peer without using the
shared Dispatcher. This is a correctness fix, not a performance optimization.

A one-run 4,096-connection smoke comparison after the fix (100,000 small
requests, 100 churn cycles, 20 buffered 64 KiB uploads per client, 64 clients,
GOMAXPROCS=2) completed with zero request errors. Standard measured 70,378
small requests/s (p95 2,173 µs, p99 3,072 µs) and 19,793 uploads/s (p95
5,838 µs, p99 7,233 µs); worker-poller measured 71,663 small requests/s
(p95 2,415 µs, p99 3,498 µs) and 14,429 uploads/s (p95 8,234 µs, p99
9,850 µs). This abbreviated single pair is only a smoke check, not an
acceptance run; it reinforces that upload behavior and tail latency still
need work. Standard remains the production default.

### Shared-dispatcher tuning follow-up (2026-12-27)

The shared-dispatcher path was retested separately from worker-poller mode on
four isolated CPUs (server pinned to CPUs 0-1, client pinned to CPUs 2-3), with
GOMAXPROCS=2 for both processes, 4,096 idle connections, 400,000 small
requests, and 500 buffered 64 KiB uploads per client. Five paired runs were
collected for the 4-worker / queue-depth-16 candidate.

| Metric | Standard median | Reactor median | Relative result |
|---|---:|---:|---:|
| Small-request throughput | 75,146 req/s | 76,529 req/s | +1.8% |
| Small-request p95 | 2,133 us | 1,951 us | 8.5% lower |
| Small-request p99 | 3,742 us | 3,984 us | 6.5% higher |
| Buffered-upload throughput | 23,710 req/s | 26,560 req/s | +12.0% |
| Buffered-upload p95 | 6,118 us | 5,439 us | 11.1% lower |
| Buffered-upload p99 | 8,469 us | 7,579 us | 10.5% lower |

The candidate improves five of six median metrics, but small-request p99 is
still worse. A separate three-run sample looked better on all six metrics,
but that result was not repeatable in the five-run sample. Queue depth 32
improved buffered uploads further but reduced small-request throughput; six
workers with queue depth 32 had a similar trade-off. Increasing workers to
eight or using worker-owned I/O did not provide a reliable overall win.

Do not change the default worker count or queue depth on this evidence. The
four-worker / queue-depth-16 configuration is a candidate for another round
of profiling and longer paired testing, not an accepted performance default.
The current default remains the shared dispatcher with its existing settings;
worker-poller remains opt-in. No Reactor performance acceptance claim is made
until all throughput and p95/p99 gates pass consistently across the complete
512 / 1,024 / 4,096 connection matrix.

### Current shared-dispatcher defaults (2026-12-28)

The default shared-dispatcher configuration now uses four Workers when
`GOMAXPROCS >= 2` (one Worker on a single-P process) and a per-Worker queue
depth of 16. Explicit `FRAMEWORK_EPOLL_WORKERS` and
`FRAMEWORK_EPOLL_QUEUE_DEPTH` values still override these defaults.

This selects the best balanced configuration from the five-pair, isolated
4,096-idle-connection comparison already recorded above (server GOMAXPROCS=2,
client GOMAXPROCS=2, four Workers, queue depth 16, 64 concurrent clients,
400,000 small requests and 500 buffered 64 KiB uploads per client):

| Metric | Standard median | Reactor median | Reactor vs Standard |
|---|---:|---:|---:|
| Small-request throughput | 75,146 req/s | 76,529 req/s | +1.8% |
| Small-request p95 | 2,133 us | 1,951 us | 8.5% lower |
| Small-request p99 | 3,742 us | 3,984 us | 6.5% higher |
| Buffered-upload throughput | 23,710 req/s | 26,560 req/s | +12.0% |
| Buffered-upload p95 | 6,118 us | 5,439 us | 11.1% lower |
| Buffered-upload p99 | 8,469 us | 7,579 us | 10.5% lower |

This is the first measured shared-dispatcher configuration in this workstream
to bring request throughput and all upload metrics to or above the Standard
baseline. Small-request p99 remains 6.5% higher; it is retained as a bounded
tail trade-off rather than claiming exact parity. The 64/128 write-batch
experiments did not materially change this result and remain independent of
the worker-count/queue-depth defaults.

`ready_queue_wait` is not the normal HTTP request-dispatch wait. The Reactor's
`ReadyHandler` checks complete frames directly on the epoll dispatcher and
calls `schedule`; the HTTP worker transfers bytes into protocol-owned
`reactorConnState.pending` and consumes pipelined frames in the same worker
turn. `readyPending` is only used when bytes remain in the epoll connection
input ring after a worker turn, which is uncommon for this HTTP path. Therefore
its low sample count is expected and must not be used as the performance gate.
Use `read_ready_wait` (schedule-to-worker-start), worker channel residence,
end-to-end request p95/p99, and upload p95/p99 for the acceptance decision.

### Write-mutex and Dispatcher delay diagnostics (2026-12-28)

`FRAMEWORK_EPOLL_LOCK_STATS=1` enables a focused diagnostic mode without
turning on the broader `FRAMEWORK_EPOLL_STATS` counters. It records acquisition
wait and critical-section hold time separately for `ready_queue`,
`single_write`, `batch_write`, `dispatcher_drain`, and `dispatcher_carry`.
It also records `writeReady` duration, total Dispatcher drain duration and
write-batch size, plus the time from an `epoll_wait` batch return until each
socket event is handled. Socket-event delay is split according to whether the
wakefd event appeared earlier in the same returned batch. Set
`FRAMEWORK_EPOLL_STATS=1` as well when `read_ready_wait`, `write_queue_wait`,
and the existing epoll counters are needed.

The focused diagnostics were collected with 4,096 idle connections, 64 client
workers, 400,000 small requests, 500 buffered 64 KiB uploads, server/client
GOMAXPROCS=2, and five process-isolated Standard/Reactor pairs. Lock timings
below are from the five Reactor server runs:

| Lock path | Average acquisition wait | p95 / p99 wait | Average hold |
|---|---:|---:|---:|
| Worker single-response submit | 85 ns | 64 / 64 ns | 55 ns |
| Dispatcher pending-queue detach | 78 ns | 64 / 128 ns | 63 ns |

The Worker path recorded 440,622 lock acquisitions per run. Dispatcher drain
recorded about 103k–116k acquisitions. Occasional maximum waits reached the
millisecond range, but the p95/p99 distributions remained at 64–128 ns. Lock
wait/hold samples are recorded after unlocking so diagnostic atomics do not
inflate the measured critical section. This is not evidence of sustained
`writeMu` contention, and replacing the mutex is not justified by these
measurements.

The larger delays are downstream in the Dispatcher path:

- A Dispatcher drain processed an average of roughly 3.8–4.3 queued writes per
  invocation (maximum 64). Its average duration was 32–37 µs, with p95 about
  65 µs and p99 about 131 µs.
- A `writeReady` call averaged about 8–9 µs; its p95/p99 buckets were about
  8/16 µs.
- With the broader counters enabled, `write_queue_wait` p95 was about
  262 µs and p99 262–524 µs, while `read_ready_wait` was about 65/262–524 µs.
  These are queue-to-dispatch and schedule-to-worker measurements, not mutex
  acquisition times.
- Socket events handled after a wakefd event in the same epoll batch had a
  median delay bucket of 33–66 µs and p95/p99 around 262 µs. Events handled
  before the wakefd had a p95 around 32 µs, although rare late-in-batch events
  raised their p99 bucket to roughly 1–2 ms. This is batch-local delay from
  `epoll_wait` returning, not end-to-end request latency.

The evidence shifts the next investigation away from `writeMu`: the Dispatcher
currently drains response writes inline when it encounters the wakefd, before
processing later socket events in the same epoll batch. The bounded write
budget protects other turns, but the per-turn drain still adds measurable delay
to socket events that follow the wakefd. The next candidate should therefore
be an event-batch ordering/fairness change, validated against read throughput,
write queue latency, and the existing small-request and upload acceptance
gates. No queue replacement or production-default change is justified yet;
Standard remains the production default.

A follow-up experiment deferred the write drain until all socket events in the
current epoll batch had been processed. This moved the after-wake socket-event
delay p95 from about 262 µs to 65 µs, confirming that inline draining delays
later events in the same batch. However, `write_queue_wait` remained at about
262 µs p95 and rose to about 524 µs p99; the five uninstrumented paired runs
also left small-request throughput about 5% below Standard and small-request
p99 about 6.5% higher. Buffered-upload throughput was about 2.8% higher, but
its p99 was about 4.8% higher. The simple defer-to-end change was therefore
reverted: it shifts latency from reads to queued writes rather than improving
both sides of the fairness requirement. The original event ordering remains
in place while a bounded interleaving strategy is evaluated.


### Worker-poller owner-local write queue bound (2026-12-28)

The worker-poller write queue now has a hard primary capacity equal to its
configured queue allocation. `queueWrite` still deduplicates per connection
and coalesces eventfd notifications. If the bounded queue is full, it marks an
overflow-scan request and leaves the connection's queued bit set; the owning
poller collects those overflow entries from its own connection registry on
the next wake. No write task is dropped or sent to the shared Dispatcher. The
registry scan is an overflow-only recovery path, not the normal scheduling
path. `TestWorkerPollerWriteQueueOverflowIsRecovered` verifies that both a
queued task and an overflow task reach their socket peers with a queue limit
of one.

Validation: the focused poller tests passed 50 repetitions, the epoll package
passed under `-race`, and `make check` passed (all tests, race tests, vet,
build, and module verification).

A fresh three-pair 4,096-idle-connection run used server/client GOMAXPROCS=2,
server CPUs 0-1, client CPUs 2-3, two pollers, 64 concurrent clients, 400,000
small requests, 500 connection-churn cycles, and 500 buffered 64 KiB uploads
per client. Median results were:

| Metric | Standard | Worker-poller | Delta |
|---|---:|---:|---:|
| Small-request throughput | 85,544 req/s | 72,061 req/s | -15.8% |
| Small-request p95 | 1,917 us | 2,239 us | +16.8% |
| Small-request p99 | 3,688 us | 3,599 us | -2.4% |
| Buffered-upload throughput | 21,172 req/s | 23,729 req/s | +12.1% |
| Buffered-upload p95 | 7,030 us | 6,222 us | -11.5% |
| Buffered-upload p99 | 10,379 us | 8,352 us | -19.5% |

The upload throughput samples varied substantially (18.9k–28.2k req/s for
worker-poller), so this is not an acceptance result. Small-request throughput
and p95 remain clearly behind Standard. Standard remains the production
backend.

A separate process-isolated CPU-profile pair produced a worker-poller upload
sample at 17.9k req/s versus 26.2k req/s for Standard. In both CPU profiles,
Linux syscall execution accounted for about 83% of sampled CPU. The Standard
profile attributed about 48% cumulative CPU to `bufio.Writer.Flush` and
`internal/poll.(*FD).Write`; the worker-poller profile attributed about 46%
to `epoll.(*Conn).Write`, almost all of it inside `unix.Write`. The profiles
therefore do not support a claim that the owner-local queue mutex or eventfd
is the 64 KiB upload bottleneck. They point instead to socket write syscall
cost and the amount/shape of data passed through the output path. A dedicated
upload-only profile with syscall counts, short-write/EAGAIN counters, and
buffer-copy measurements is still required before changing that path.

### Worker-poller connection lifecycle ownership and isolated upload profile (2026-12-28)

Worker-poller connections now use an owner-local lifecycle command queue in
addition to the owner-local write queue. `Close`, read-deadline expiry, and
write-deadline expiry are coalesced into atomic per-connection command bits.
The primary command queue has a hard capacity; overflow requests a scan of the
owning poller's connection registry, so lifecycle commands are not dropped or
sent through the shared Dispatcher. Timer callbacks only publish commands;
they no longer perform epoll deletion or close the socket. The poller validates
that a deadline is still expired before applying it, preventing a stale timer
callback from closing a connection after its deadline has been extended.

For a live worker-poller connection, `Conn.Close` requests owner execution and
returns; the owner performs epoll removal, descriptor close, waiter wakeup and
close callback. If the poller has already stopped, the shutdown/error cleanup
path closes the descriptor directly because no owner loop remains. Shutdown
wakes each poller and waits for its owner-side connection cleanup before the
poller exits.

Regression coverage includes external Close on a live TCP connection, a real
read-deadline timer firing through the owner, read-timeout application,
stale write-timeout suppression, and command-queue overflow recovery. The
focused owner lifecycle tests passed 50 repetitions. `make check` passed,
including all package tests, race tests, vet, build, and module verification.

`cmd/transportstress` adds `-upload-only`: it establishes and retains the
configured idle-connection population, then runs only buffered uploads (no
connection churn and no small-request phase). This isolates upload behavior
while preserving the 4,096-idle-connection condition. A three-run paired test
used 64 concurrent upload clients, 300 requests per client, and 64 KiB bodies.
The median results were:

| Metric | Standard | Worker-poller | Delta |
|---|---:|---:|---:|
| Upload throughput | 20,323 req/s | 19,850 req/s | -2.3% |
| p50 | 2,519 us | 2,775 us | +10.2% |
| p95 | 7,387 us | 7,376 us | -0.1% |
| p99 | 10,586 us | 10,933 us | +3.3% |

The isolated result does not show a material Worker-Poller upload advantage.
Across the three Reactor runs, the server reported 199,480 socket reads and
3,783,254,742 received bytes (including the three upload runs and connection
warmups), 135 input-ring growths copying 585,728 bytes, and zero peek/take
linearization copies. Thus ring growth and linearization are not a plausible
primary cost for these buffered uploads. The profile still shows most sampled
CPU in syscall entry: 84.6% for Worker-Poller and 75.3% for Standard. This
profile alone cannot identify the exact syscall mix; syscall tracing tools
were unavailable in the environment.

After the owner-lifecycle changes, the full paired matrix was repeated three
times at 4,096 idle connections, 64 concurrent clients, 400,000 small
requests, 500 churn cycles, and 500 buffered 64 KiB uploads per client. Median
results:

| Metric | Standard | Worker-poller | Delta |
|---|---:|---:|---:|
| Small-request throughput | 71,674 req/s | 71,401 req/s | -0.4% |
| Small-request p95 | 2,105 us | 2,074 us | -1.5% |
| Small-request p99 | 3,278 us | 3,169 us | -3.3% |
| Upload throughput | 18,228 req/s | 17,224 req/s | -5.5% |
| Upload p95 | 8,095 us | 8,401 us | +3.8% |
| Upload p99 | 10,758 us | 10,925 us | +1.6% |

All requests completed without errors. The small-request results are close to
Standard, but upload throughput remains lower. Worker-Poller therefore stays
opt-in and Standard remains the default. The next performance investigation
should compare syscall counts and size distributions against Standard, rather
than changing ring buffers or queue sizes without evidence.

### Syscall-level 64 KiB upload comparison (2026-12-28)

The upload-only harness now has opt-in read-path diagnostics. Reactor reports
actual `unix.Read` syscall return sizes, `EAGAIN`/`EINTR`, and short reads.
Standard can wrap accepted connections when `FRAMEWORK_TRANSPORT_READ_STATS=1`
and reports `net.Conn.Read` call sizes; these are Runtime Netpoll API calls,
not guaranteed one-to-one kernel syscall counts. Normal benchmarks leave this
instrumentation disabled. Both sides also support a CPU-profile window controlled by the upload
client, so the profile starts immediately before the measured upload phase and
stops immediately after it, excluding idle-connection setup and shutdown.

A 4,096-idle-connection / 64-client / 500-upload-per-client profile window
(32,000 requests, 64 KiB bodies) produced the following observations:

- Standard: 89,100 `net.Conn.Read` calls, 2,101,482,007 bytes.
- Worker-Poller: 90,471 actual `unix.Read` calls, 2,101,482,007 bytes.
- Excluding 4,161 zero-byte close reads, this is about 2.65 Standard Read
  calls and 2.70 Reactor read syscalls per upload. The count difference is
  about 1.6%, not enough to explain a large CPU gap by itself.
- Sampled cumulative read-path CPU was about 0.59 s for Standard
  (`internal/poll.(*FD).Read`) and 0.52 s for Reactor (`readReadyWorkerOwned` /
  `unix.Read`). Reactor's read path was not more expensive in this sample.
- Sampled cumulative write-path CPU was about 0.30 s for Standard and 0.29 s
  for Reactor, also broadly comparable.
- Reactor spent about 0.30 s in `unix.EpollWait`; Standard spent about
  0.10 s in the Go runtime's `runtime.netpoll` / `internal/runtime/syscall/linux.EpollWait`.
  Reactor recorded 79,926 epoll wait calls for 95,661 events, an average batch
  of only 1.20 events per wait.

This changes the working diagnosis: the higher syscall CPU share is not
primarily caused by undersized 64 KiB socket reads. The measurable gap is the
poller wait path. `golang.org/x/sys/unix.EpollWait` uses `syscall.Syscall6`,
which enters and exits the Go runtime syscall state on each wait. The Go
runtime's own netpoll uses its internal Linux epoll wait path instead. The
profile suggests this per-wait scheduler transition, multiplied by a high
number of small epoll batches, is a more important cost than the read syscall
itself. This is a profile-based diagnosis, not yet a validated optimization.

The next experiment should target epoll-wait batching and wait-path overhead,
while preserving scheduler safety. Replacing the blocking wait with a raw
syscall is not an acceptable shortcut: it would prevent the Go scheduler from
knowing that the poller goroutine is blocked. No such change has been made.
Standard remains the default; no dependency was added.

### Worker-Poller owner-only write boundary (2026-12-28)

A connection-ownership audit found that `workerActive` describes a handler
turn, not the identity of the goroutine calling `Conn.Write`. A helper goroutine
could therefore observe `workerActive=true` and execute `unix.Write` outside
the owning poller. The generic `Conn.Write` path now always queues output for a
worker-poller connection. The HTTP response adapter has a separate explicit
`WriteOwned` fast path, used only by its synchronous owner callback. This
preserves the short-response direct-write optimization without allowing
ordinary connection writers to bypass the owner-local queue.

`TestWorkerPollerWriteNeverBypassesOwner` verifies that `Conn.Write` does not
make the peer socket readable while a handler turn is active, and that the
owner can drain the queued bytes. It also verifies the explicit owner callback
fast path. The existing owner-command, timeout, close, write-queue and overflow
regressions were repeated 20 times.

A five-run paired comparison was then performed with server CPU affinity
0-1, client affinity 2-3, `GOMAXPROCS=2` on both sides, 4,096 idle connections,
64 concurrent clients, 500 churn cycles, 400,000 small requests, and 500
buffered 64 KiB uploads per client. Worker-Poller used two pollers. Median
results:

| Metric | Standard | Worker-Poller | Delta |
|---|---:|---:|---:|
| Small-request throughput | 76,897 req/s | 76,975 req/s | +0.1% |
| Small-request p95 | 2,152 us | 2,137 us | -0.7% |
| Small-request p99 | 3,884 us | 3,479 us | -10.4% |
| 64 KiB upload throughput | 18,807 req/s | 19,131 req/s | +1.7% |
| Upload p95 | 7,959 us | 7,722 us | -3.0% |
| Upload p99 | 10,663 us | 10,512 us | -1.4% |

All requests completed without errors. This is a useful parity result, not a
promotion decision: the upload gain is small, and the comparison covers one
host configuration and one concurrency profile. It also differs from the
previous three-run matrix, which measured Worker-Poller upload throughput 5.5%
below Standard under the same nominal workload. Until that discrepancy is
explained and the result is reproduced, no stable upload advantage is claimed.
Standard remains the default.
The raw per-run JSON files are retained under
`/tmp/framework-owner-closure-acceptance/` in the Box environment.

### Poller-count and owner/handler separation experiments (2026-12-28)

The Standard-side `net.Conn.Read` instrumentation is now opt-in via
`FRAMEWORK_TRANSPORT_READ_STATS=1`. Normal benchmarks no longer wrap Standard
connections or add atomic counters to their read path. Any earlier Standard
comparison captured while that wrapper was unconditional must be treated as
instrumented and not used as a clean baseline.

An isolated 64 KiB upload sweep (4,096 held idle connections, 64 upload
clients, 500 uploads/client, GOMAXPROCS=2, server/client pinned to disjoint
CPU pairs) compared one, two, four and eight worker pollers. The results were
noisy; the five-run fair comparison of Standard against four pollers produced
medians of 21,013 and 20,050 req/s respectively (Worker-Poller -4.6%). A
separate five-run comparison against one poller produced medians of 18,607 and
19,626 req/s, but paired run-to-run variance was large and the median paired
gain was only about 2%. Neither result establishes a reliable win. Four and
eight pollers did not consistently improve tail latency. Standard remains the
default.

A prototype that moved request handling off the owner poller into one
per-poller worker queue was also tested. It preserved owner-local completion
notifications and queued worker writes back to the poller, but the five-run
median upload throughput fell to 19,394 req/s versus 21,872 req/s for the
unmodified Standard baseline in that experiment. The prototype was removed;
no asynchronous handler-dispatch code remains. This indicates that merely
freeing the poller while keeping one handler worker per poller does not solve
the throughput gap, and the added owner-completion wakeups are not free.

The current evidence does not justify changing the default poller count or
claiming a performance breakthrough. The next meaningful experiment needs to
measure scheduler transition and wakeup cost separately from HTTP framing,
using equivalent syscall/read instrumentation only when explicitly enabled,
and should compare a poller that batches independent ready connections with
Standard's shared Runtime Netpoll. Avoid `RawSyscall` or runtime-private
linkname shortcuts: they are not safe substitutes for the scheduler-aware
blocking path.

### Runtime-Netpoll-inspired handler scheduling (2026-12-28)

The Go runtime source was inspected before changing the handler path. Its
Linux netpoll path returns ready goroutines directly to the runtime scheduler;
it does not route every completed HTTP request through an application worker
queue and a second eventfd handoff. The runtime scheduler integration is the
important distinction, not simply the use of epoll.

Two independent handler-separation prototypes were evaluated and removed:

- A bounded shared handler queue with owner-local completion commands avoided
  running handlers on pollers, but a full queue initially exposed a missing
  cross-owner queue-capacity notification. After fixing that wakeup, 4,096
  idle connections / 64 upload clients / 64 KiB bodies still measured a
  three-run median of 15,449 req/s versus 20,886 req/s for Standard.
- A connection-scoped goroutine awakened by the poller (first via a condition
  variable, then via a buffered channel) also remained slower. The extra
  poller-to-goroutine handoff and ring-buffer read path did not reproduce the
  runtime's scheduler-integrated netpoll wakeup. These prototypes were fully
  removed; the worker-poller path continues to execute each connection turn
  on its owning poller. No per-connection handler goroutines or shared handler
  queues remain.

The HTTP framing path now detaches bytes from the input ring when readiness is
checked and retains incomplete pipelined bytes across subsequent fragments.
This avoids borrowing ring storage across a handler turn and avoids replacing
an already detached partial frame when the next socket fragment arrives.
Fragmented-request, keep-alive, pipelining, owner lifecycle and race tests pass.

A final one-poller full-matrix smoke comparison used 4,096 idle connections,
64 clients, 100,000 small requests, 200 churn cycles and 100 buffered 64 KiB
uploads per client (GOMAXPROCS=2, disjoint server/client CPU pairs). One run
reported:

| Metric | Standard | Worker-Poller (1 poller) | Delta |
|---|---:|---:|---:|
| Small-request throughput | 66,311 req/s | 67,313 req/s | +1.5% |
| Small-request p95 | 2,404 us | 2,274 us | -5.4% |
| 64 KiB upload throughput | 19,494 req/s | 18,582 req/s | -4.7% |
| Upload p95 | 7,384 us | 7,382 us | -0.0% |
| Idle + workload heap delta | 45.7 MiB | 21.4 MiB | -53.2% |
| Idle + workload RSS delta | 82.9 MiB | 23.8 MiB | -71.3% |

This is a single smoke run, not a repeatable performance claim. It shows a
memory advantage and small-request parity, but it does not meet the required
criterion of consistently beating Standard across both request and upload
workloads. Standard remains the default. No gnet dependency, runtime-private
linkname, or raw-syscall scheduler bypass was introduced.

### Keep incomplete HTTP frames in the owner read ring (2026-12-28)

The worker-poller HTTP path no longer detaches socket input on every EPOLLET
readiness edge. `readyEpollRequest` now peeks at the connection-owned ring while
headers or bodies are incomplete, grows that ring in place once the known
Content-Length is available, and calls `TakeBuffered` only after the complete
frame is present. The next nonblocking read therefore appends directly after
the bytes already received. Complete frames are still transferred to the
serialized request handler, and incomplete pipelined frames are restored to the
owner ring before yielding.

This removes the repeated `TakeBuffered` -> append-to-`state.pending` copy for
fragmented bodies. A before/after upload CPU-profile pair showed
`runtime.memmove` at 15.4% of sampled CPU before the change; after the change it
was absent from the top 35 nodes, while `readyEpollRequest` cumulative samples
fell from 38.9% to 2.0%. These are diagnostic profiles, not the performance
acceptance gate.

Five independent process-isolated paired runs were then collected with 4,096
idle connections, 64 concurrent clients, 400,000 small requests, 500 buffered
64 KiB uploads per client, server/client GOMAXPROCS=2, server CPUs 0-1 and
client CPUs 2-3. Diagnostics were disabled. Median paired deltas (Reactor
versus Standard, pairing by run number) were:

| Metric | Standard median | Worker-Poller median | Median paired delta |
|---|---:|---:|---:|
| Small-request throughput | 71,141 req/s | 87,962 req/s | +12.5% |
| Small-request p95 | 2,274 us | 1,855 us | -10.6% |
| Small-request p99 | 3,926 us | 3,324 us | -14.4% |
| 64 KiB upload throughput | 20,283 req/s | 29,198 req/s | +31.4% |
| Upload p95 | 7,107 us | 4,822 us | -27.3% |
| Upload p99 | 9,150 us | 6,619 us | -29.8% |
| Heap delta | 45.7 MiB | 21.4 MiB | -53.2% |
| RSS delta | 82.8 MiB | 23.8 MiB | -71.3% |

All five pairs completed with zero request or upload errors. The per-pair
throughput ratios were 1.003–1.330 for small requests and 1.102–1.546 for
uploads; the median paired gains are used above to avoid overstating the best
samples. This is the first repeatable local result in this workstream that
improves both workloads and their tail latency at the 4,096-connection target.

The result is promising but does not justify changing the production backend
default: the lower-connection validation below did not establish a consistent
win. Standard remains the fallback/default until a stable mode-selection
policy and CI gate are available. No gnet dependency or runtime-private
scheduler hook was added.

The same three-run matrix was also executed at 512 and 1,024 idle connections
with identical client, upload and CPU-affinity settings. The 512-connection
samples had high run-to-run variance and did not establish a consistent win;
the unpaired medians were 84.5k versus 81.7k small requests/s and 24.0k versus
22.3k uploads/s (Standard versus Reactor). At 1,024 connections, Reactor's
unpaired medians were 3.2% lower for small-request throughput and 5.1% lower
for uploads. Therefore the improvement is currently specific to the
4,096-connection workload and must not be generalized to lower connection
counts. Keep Standard as the default; a future mode-selection policy would
need its own stable thresholds and full paired validation.

### Socket-read batching and shared-epoll waiter experiments (2026-12-28)

A matched 64 KiB upload diagnostic moved the investigation away from raw socket
read count. For 6,400 uploads (about 420.7 MB), Worker-Poller performed 25,720
socket reads versus 27,265 reads in Standard. The same Worker-Poller run made
24,825 `epoll_wait` calls for 30,772 returned events (1.24 events/wait on
average). This indicates that reducing read calls alone is not the missing
step; readiness/wait granularity and scheduling remain the more interesting
cost centers.

Several targeted prototypes were measured and removed:

- A lock-free input-ring/read path for the exclusive owner did not produce a
  repeatable win over the existing locked path. It was removed rather than
  retaining an extra ownership-specific API with an uncertain benefit.
- A shared epoll fd with multiple concurrent `epoll_wait` waiters was explored
  to reduce independent-poller overhead. The first implementation exposed
  intermittent request timeouts under two waiters (5 failures in 20 repeated
  keep-alive tests). The prototype was removed; independent per-poller epoll
  ownership remains the supported path.
- Dynamic `SO_RCVLOWAT` for incomplete Content-Length bodies was tested at
  16/32/64 KiB. A 64 KiB threshold looked better in one 10-run, 100-upload
  matrix, but a longer 1,000-upload-per-client comparison reduced the paired
  median upload gain to about 0.9% (3/5 wins), with no consistent latency win.
  The 16/32 KiB settings were worse. The option and its setsockopt calls were
  removed; the default TCP receive low-water mark remains unchanged.
- Routing every response writer call through `WriteOwned` bypassed the
  existing response coalescing behavior and did not improve the measured path;
  the buffered writer path remains unchanged.

The 10-run full-matrix baseline (4,096 idle connections, 64 clients, 100,000
small requests, 200 churn cycles and 100 buffered 64 KiB uploads per client)
still shows substantial run-to-run variance. The paired median was +3.1% for
uploads (6/10 wins), while small-request throughput was -6.3% (3/10 wins).
This is not a stable overall win, so Standard remains the default. No shared
waiter prototype, lock-free owner API, dynamic receive low-water option, gnet
dependency, runtime-private linkname, or raw-syscall bypass remains in the
implementation.

### Runtime netpoll comparison and poller phase attribution (2026-12-28)

The Linux runtime source (runtime/netpoll_epoll.go and runtime/netpoll.go)
shows the important architectural distinction: the runtime owns one process-wide
epoll descriptor, maps ready descriptors to pollDesc read/write waiters, builds
a runnable gList with netpollready, and returns those goroutines to the
scheduler. A blocked net.Conn.Read parks its goroutine with gopark; the runtime
can run other ready goroutines while that connection waits. The custom
worker-poller instead executes the complete read/parse/handler/write turn
inline on the goroutine that called EpollWait.

Opt-in FRAMEWORK_EPOLL_STATS=1 now emits an epoll-poller-attribution line for
worker-poller mode. It separates aggregate poller wait time, event-loop
processing, fd-to-connection lookup, connection turns, read readiness, HTTP
readiness/framing, handler/response work, and owner release. These counters
are diagnostics only; the normal benchmark path does not call time.Now for
them.

Five diagnostic runs used 4,096 idle connections, 64 clients, 100,000 small
requests, 200 churn cycles, and 1,000 buffered 64 KiB uploads per client. The
median aggregate timings were:

| Phase | Aggregate time |
|---|---:|
| epoll_wait across poller goroutines | 15.38 s |
| Event-loop batch processing | 5.15 s |
| Connection turns within those batches | 4.83 s |
| Socket-read phase | 2.16 s |
| HTTP readiness/framing phase | 0.245 s |
| Handler and response phase | 2.31 s |
| fd-to-connection lookup | 17.8 ms |

The wait duration is summed across poller goroutines and is not CPU time; it
must not be added to event-loop time as if the phases were serial. Within
event-loop processing, connection turns account for most of the time. Lookup
is only about 0.35% of event-loop time. This rules out fd lookup and map access
as the next optimization target. The meaningful costs are the socket read,
HTTP/handler/response path, and the fact that each poller runs turns inline.

A separate upload-only CPU profile (64,000 x 64 KiB uploads, 4,096 idle
connections, GOMAXPROCS=2) gave these directional, single-run results:

- Worker-Poller: 3.58 s wall time, 2.75 s CPU samples. unix.Read accounted
  for 1.21 s cumulative, unix.Write 0.65 s, and unix.EpollWait 0.58 s.
- Standard: 2.22 s wall time, 1.98 s CPU samples. syscall.Read accounted
  for 0.87 s cumulative, bufio.Writer.Flush 0.41 s, and runtime.netpoll
  0.40 s.

This is evidence that raw socket I/O and its scheduling path deserve attention;
it is not a paired performance result. The earlier apparent comparison of
253,215 Reactor reads versus 180,033 Standard reads was invalid: Reactor
counted raw unix.Read syscalls, while the Standard wrapper counted public
net.Conn.Read calls. Those are different measurement layers and must not be
used to claim a 40.6% syscall increase.

Two further prototypes were removed after testing:

- Collecting all events into a batch before running connection turns did not
  reduce read-call counts or improve the 5-run upload result.
- Multiple goroutines waiting on one shared epoll fd had intermittent
  keep-alive timeouts with two or more waiters. The ownership handoff was not
  sufficiently reliable, so shared multi-waiter epoll is not retained.
- A public-API net.Conn runtime-netpoll driver passed repeated request tests,
  but it retained roughly one parked goroutine per idle connection (about
  4,100 goroutines for 4,096 idle sockets), violating the Reactor's idle
  connection model. One 64,000-upload run measured 22,854 req/s, but retained
  4,102 goroutines and added about 58.3 MiB RSS; this was not a paired
  performance run. The prototype was removed as well.

The practical conclusion is narrower and more useful: Go Runtime Netpoll's
advantage is scheduler-integrated parking and wakeup, not a fundamentally
cheaper epoll_wait syscall. Reproducing that scheduling behavior without
retaining one goroutine per idle connection is the hard part. No runtime
private APIs, linkname, raw-syscall scheduler bypass, shared-waiter prototype,
or gnet dependency is used by the retained implementation. Standard remains
the default transport.

### Runtime-netpoll ownership handoff feasibility (2026-12-28)

A standalone TCP experiment tested the proposed descriptor handoff without changing
production transport code:

1. Keep the accepted public `net.Conn` alive so the Go runtime retains its
   `netFD`/netpoll registration.
2. Duplicate its socket descriptor and register only the duplicate in a private
   epoll instance.
3. On an epoll readiness event, `EPOLL_CTL_DEL` the duplicate before reading
   through the original public `net.Conn`.
4. Let `io.ReadFull` wait for the rest of a deliberately fragmented two-byte
   frame through Runtime Netpoll.
5. Re-register the duplicate with `EPOLL_CTL_ADD` after the runtime read finishes.

The experiment completed 10,000 delayed-read handoffs without a lost wakeup or
concurrent consumption. A separate 50,000-iteration pipelined-input run also
passed: bytes arriving while the duplicate was removed remained readable after
`EPOLL_CTL_ADD`, including when the data was already queued before re-registration.
This validates the basic same-socket/different-descriptor handoff on Linux; it does
not yet validate HTTP parser state, close/deadline races, or multi-connection load.

The measured `EPOLL_CTL_DEL` + `EPOLL_CTL_ADD` cost was approximately 2.8–4.6 us
per handoff in these runs (roughly 1.4–2.3 us per operation). A synthetic
fragmented-frame comparison used 3,000 two-byte frames, with the second byte sent
80 us after the first:

| GOMAXPROCS | Pure epoll median wall | Runtime handoff median wall | Handoff ctl time |
|---:|---:|---:|---:|
| 4 | 3.322 s | 3.294 s | 15.56 ms |
| 2 | 3.305 s | 3.297 s | 10.77 ms |

The wall-time differences are below 1% and within the noise expected from this
single-connection, timer-paced synthetic workload. They do not demonstrate a
throughput advantage for Runtime Netpoll. The handoff does replace a second
`epoll_wait` with a parked Runtime read, but the runtime read still waits for the
same network data; it is not inherently faster. The descriptor control calls add
measurable work on every transition.

Conclusion: the handoff mechanism is technically feasible, and the `epoll_ctl`
cost is small compared with a long fragmented-body wait. However, there is no
measured reason to hand off ordinary requests or complete frames. Any production
prototype should be limited to connections whose request frame is known to be
incomplete after the poller has drained the socket to `EAGAIN`. It must retain the
original `net.Conn`, remove the duplicate from epoll before Runtime reads, and
return the connection to its owner before protocol processing resumes. It must
also prove bounded active-goroutine behavior, request-buffer ownership, pipelined
input preservation, deadlines, EOF, and close/shutdown ordering under race tests.
No production handoff path is enabled by this experiment; Standard remains the
default transport.

### Concurrent Runtime-netpoll handoff probe (2026-12-28)

Added `runtime_handoff_linux_test.go` as a test-only prototype. It intentionally
keeps the experiment out of the production transport API and exercises the
handoff lifecycle using the accepted public `net.Conn` plus a duplicated FD in a
private epoll instance.

Coverage:
- 32 concurrent connections independently receive a partial frame, leave the
  duplicate FD removed from epoll, park in `io.ReadFull` through Runtime Netpoll,
  consume the remaining bytes, and re-register the duplicate.
- 128 idle accepted connections retain no per-connection blocking waiter
  goroutines (the test allows a small process-wide goroutine-count fluctuation).
- Runtime `SetReadDeadline` interrupts a parked public `net.Conn.Read`; closing
  the connection then makes subsequent reads fail.
- The tests passed five consecutive runs under the race detector.

This is still an isolated FD/Runtime-Netpoll lifecycle probe, not an HTTP Reactor
integration. It does not yet prove the Reactor owner-command handoff, HTTP input
ring merge, pipelining, request-context cleanup, or upload throughput. The
production transport remains unchanged by this prototype; do not interpret
these tests as evidence that the mixed mode is ready to enable.

### Experimental Runtime-netpoll owner handoff (2026-12-28)

The mixed handoff is now implemented behind both `FRAMEWORK_EPOLL_WORKER_POLLER=1` and the opt-in `FRAMEWORK_EPOLL_RUNTIME_HANDOFF=1`. It is not enabled by default.

- The accepted public `net.Conn` is retained only in this mode; the poller continues to own a duplicated descriptor.
- After the owner has drained the socket to `EAGAIN` and the HTTP readiness callback reports an incomplete frame, the owner removes the duplicate descriptor from its epoll set and starts one Runtime `net.Conn.Read` against a private scratch buffer.
- The Runtime reader never touches `Conn.input`, HTTP state, epoll registration, or connection teardown. It publishes bytes/error with a generation check and sends `ownerCommandRuntimeRead` through the existing bounded/coalesced owner-local command queue.
- The owner merges the scratch bytes into the existing ring (so prefix bytes and pipelined bytes remain ordered), re-adds the duplicate descriptor, and resumes the normal owner read/ready/handler turn.
- Close, read timeout, and Shutdown move the handoff state to closed and close the retained public connection, interrupting the Runtime read. Late completions are rejected by the state/generation checks.
- Runtime reads use a 32 KiB scratch buffer. This is a lifecycle prototype, not a claim that the Runtime path is a faster upload path.

Validation:

- `TestRuntimeHandoffReturnsPipelinedBytesToOwnerRing`: fragmented input and pipelined bytes return in order.
- `TestRuntimeHandoffReadDeadlineClosesBlockedRead` and `TestRuntimeHandoffShutdownInterruptsBlockedRead`: deadline and Shutdown interrupt a blocked Runtime read.
- `TestRuntimeHandoffIdleConnectionsDoNotCreateWaiters`: 128 idle accepted sockets add no per-connection waiter goroutines (goroutine delta threshold: 8).
- The five handoff integration tests (including a 64 KiB body split across multiple Runtime reads) passed ten consecutive race-detector runs.
- A 64 KiB buffered-upload smoke (1,024 idle connections, 64 upload clients, 6,400 requests) completed with zero errors and one server goroutine delta.

Three-run 64 KiB buffered-upload comparison (1,024 idle connections, 64 clients, 100 uploads/client; isolated server/client processes; GOMAXPROCS 4/2):

| Backend | Median upload req/s | p95 range | Errors | Server goroutine delta |
|---|---:|---:|---:|---:|
| Standard | 20,286 | 5.2–6.7 ms | 0 | 1,025 |
| Pure worker-poller epoll | 21,561 | 6.2–7.3 ms | 0 | 1 |
| Runtime-netpoll handoff | 18,704 | 6.6–8.2 ms | 0 | 1 |

The handoff path did not improve the 64 KiB upload workload; its median was about 13% below the pure worker-poller median in this small sample. This is not a stable performance conclusion, but it is enough to reject enabling the mode by default or claiming a throughput win. Keep it experimental until a workload demonstrates a concrete benefit that outweighs the extra goroutine, command, and epoll registration transitions.

The streamed-response compatibility issue observed during the first integration pass is now fixed. When a fasthttp stream writer flushes a chunk from inside the owner callback, the adapter uses `WriteOwned` so the chunk reaches the socket before the handler continues. Queueing the chunk until the handler returns deadlocked handlers that wait between flushes. `TestReactorFlushesStreamedResponseChunks` passed 20 normal runs, five race runs across the Reactor transport tests, and ten race runs with Runtime handoff enabled; the complete `httpx/transport` package also passed under `FRAMEWORK_EPOLL_WORKER_POLLER=1` with the race detector.


A further short smoke on this checkout used 512 idle connections, 32 concurrent
clients, 10,000 small requests, and 30 x 64 KiB uploads per run (three runs,
GOMAXPROCS 4/2). The handoff upload median was 18,475 req/s versus 23,923 req/s
for pure worker-poller mode; small-request medians were 69,384 versus 81,601
req/s. There were zero request/upload errors. This run is not a stable benchmark
claim, but it confirms that the current handoff implementation is not a
performance optimization for this workload. The mode remains opt-in and should
not replace the pure owner-poller path.


### Worker-poller streamed response flush correction (2026-12-28)

Fixed the worker-poller compatibility gap for streaming responses. The
`reactorConnWriterAdapter` now uses the owner's `WriteOwned` path when
`flushOnWrite` is set, ensuring a flushed chunk is written before control
returns to a stream handler that may block before producing the next chunk.
Non-streamed responses retain their existing buffered/direct-write behavior.

Validation: the targeted streamed-chunk test passed 20 consecutive runs;
`go test -race ./httpx/transport` passed with worker-poller enabled; the same
target passed ten race runs with Runtime handoff enabled; and the repository's
full `make check` passed. This fixes a correctness/compatibility issue, not a
throughput optimization claim.

### Worker-poller streamed output under backpressure (2026-12-28)

Added `TestWorkerPollerStreamedWritesResumeAfterBackpressureAndClose` to
exercise the production owner-poller write path rather than only the legacy
worker-owned dispatcher path. The test constrains `SO_SNDBUF`, emits a 4 MiB
stream chunk through `WriteOwned`, queues an interleaved helper-goroutine
`Conn.Write`, emits a final owner chunk, and calls `CloseAfterWrite` while the
client deliberately delays reading.

The client then drains the response and verifies byte-for-byte ordering and
completeness through EOF. The test also asserts that the direct write observed a
short write, the owner-poller retry observed `EAGAIN`, and the connection
completed its deferred close. It passed ten consecutive normal runs and five
race-detector runs. The related worker-poller queue/close tests passed five race
runs, the Reactor streamed-response and large-response backpressure tests
passed five race runs, and `make check` passed (`go test ./...`, `go test -race
./...`, `go vet ./...`, `go build ./...`, and `go mod verify`).

This validates output correctness and lifecycle under forced backpressure; it
does not establish a throughput improvement.

### 64 KiB upload read-path attribution (2026-12-29)

Added opt-in timing and byte attribution for the Worker-Poller upload path. With
`FRAMEWORK_EPOLL_STATS=1`, the epoll loop now reports time spent inside socket
`Read`/`Write` syscalls, syscall sample counts, and how often the owner read
turn returns after a short read versus `EAGAIN`. The Reactor reports completed
frame bytes, cumulative bytes presented to frame-readiness checks, raw body
bytes attached to fasthttp without copying, parser-path body bytes, and
pipelining-copy bytes. The Standard diagnostic listener reports `net.Conn.Read`
and `Write` call/byte counts and their aggregate elapsed time. Standard Read
elapsed time includes Runtime-Netpoll parking/waiting; it is not directly
comparable to the nonblocking syscall-only duration reported by Reactor.

The repeatable upload-only diagnostic is `scripts/profile-transport-upload.sh`.
It runs Standard and Worker-Poller servers in separate processes, alternates
backend order, profiles only the timed upload phase, and retains server logs,
JSON samples, CPU profiles, and pprof summaries. Its default workload is 300
64 KiB uploads per client across 64 clients, with 512/1,024/4,096 idle
connections and three independent samples. These are diagnostic runs, not the
formal acceptance matrix; profiling and opt-in counters add measurement
overhead.

A 1,024-idle-connection instrumented sample transferred 1,260,722,711 request
bytes through both backends. Standard recorded 46,702 `net.Conn.Read` calls;
Reactor recorded 46,008 socket-read syscalls, only 13 `EAGAIN` results, and
44,638 owner turns ending on a short read. Reactor's 64 KiB Content-Length path
attached 1,258,291,200 body bytes directly to the fasthttp request; no body
bytes entered the parser/decoder path, no pipeline bytes were copied, and ring
buffer growth copied only 53,248 bytes across 13 growths. The response path
recorded 21,316 direct writes with no short writes or `EAGAIN`. This rules out
ring growth, request-body decoding, pipeline compaction, and response
backpressure as material costs for this specific fixed-length upload workload.

CPU profiles show `internal/runtime/syscall/linux.Syscall6` as the largest flat
sample in both implementations (about 74% Standard and 85% Reactor in the
captured profile). Standard's profile additionally attributes cumulative time
to fasthttp `Request.ReadBody` / `appendBodyFixedSize`; Reactor uses the raw-body
attachment path instead. The syscall assembly symbol does not identify which
individual syscall dominates, so these profiles alone do not justify a syscall
replacement. The Reactor profile's `processWorkerOwnedConnMode` and
`readReadyWorkerOwned` account for substantial cumulative time, consistent
with per-read owner turns and frame-readiness callbacks being the next area to
investigate.

A controlled four-poller-at-1,024-connections diagnostic was also tried. It
kept all four pollers active (balanced at roughly 272 connections each), but
its three-run upload median and tail latency did not improve over the default
two-poller configuration. The temporary override was removed; no poller-count
default was changed. The available measurements therefore point away from
blind poller-count tuning and toward reducing per-fragment readiness/owner-turn
work while preserving edge-triggered read correctness.

The diagnostic results do not change the formal performance verdict: the full
acceptance matrix passes 64 KiB upload throughput and p95 at all three
connection counts, but still fails upload p99 at 4,096 and small-request tail
latency at 4,096. No performance-success claim is made from profiling runs.

### Defer owner readiness callbacks until a known body frame is complete (2026-12-29)

The upload attribution showed that the Worker-Poller was invoking the protocol
readiness callback for many intermediate fragments even after the HTTP header
had established the complete Content-Length frame size. Added a connection-local
read target: `GrowInput(frame)` publishes the known frame length, and the
single-poller owner skips repeated readiness callbacks while the input ring is
still below that target. Socket reads remain owner-driven on every readiness
event; the parser is re-entered as soon as the frame is complete or an error /
close must be handled. `TakeBuffered` clears the target and restoring an
incomplete frame reinstates it. Shared-dispatcher and non-poller modes are
unchanged.

The new tests cover partial-frame deferral, readiness resumption at the exact
frame boundary, target clearing, and EOF bypass. The 1,024-connection profile
reduced cumulative frame-readiness callback invocations from about 44.7k to
35.2k in a comparable 300-upload diagnostic sample, with roughly 9.3k callbacks
deferred. Socket-read syscall counts and ring-growth copies remained in the
same range; this change removes repeated protocol readiness work rather than
changing the socket read strategy.

The subsequent full process-isolated matrix (three runs per backend and
connection count, 400,000 small requests plus 100 x 64 KiB uploads per client)
showed the following Reactor/Standard ratios:

| Idle connections | Upload throughput | Upload p95 | Upload p99 | Small-request p95 | Small-request p99 |
|---:|---:|---:|---:|---:|---:|
| 512 | 1.053x | 0.963x | 0.922x | 0.982x | 1.033x |
| 1,024 | 1.204x | 0.883x | 0.877x | 0.980x | 0.974x |
| 4,096 | 1.102x | 1.012x | 1.058x | 1.115x | 1.139x |

This is a meaningful improvement to the 64 KiB upload path: upload throughput
and p95 now pass all three connection-count gates, and upload p99 passes at 512
and 1,024. The full acceptance gate still fails at 4,096 connections: small
request p95/p99 remain 11.5%/13.9% higher, and upload p99 is 5.8% higher (the
limit is 5%). The diagnostic-only five-run 4,096 upload profile also showed
substantial runner variance, so the formal three-run matrix remains the
acceptance evidence. Keep the Reactor experimental; do not claim full
performance acceptance yet.

### 4,096-connection mixed-workload fairness investigation (2026-12-29)

Added opt-in per-poller diagnostics to the Worker-Poller path. With
`FRAMEWORK_EPOLL_STATS=1`, shutdown reports each poller's assigned connections,
epoll wait/event counts, socket/wake/stale events, read calls/bytes/EAGAIN,
owner-turn duration histogram and maximum, and event-batch processing metrics.
`batch_queue_*` is specifically the userspace delay from the beginning of the
returned epoll batch to the start of processing an event; it is not a kernel
readiness timestamp. The fixed-size histograms add no per-event allocation.

The initial 4,096-connection mixed profile showed that counting only registered
connections in `leastLoadedWorkerPoller` ignored connections waiting in each
poller's `accepted` channel. During a burst of new connections, a poller whose
owner had not yet registered its queued sockets could be selected repeatedly.
The selection now considers both `len(p.conns)` and `len(p.accepted)`. A focused
test verifies pending accepts contribute to effective load. In the mixed profile,
this changed read-byte distribution from one poller handling about 5.9 GiB while
others handled roughly 41–392 MiB, to all four pollers handling roughly 1.3–1.8
GiB each. This fixes a real load-placement imbalance, but did not by itself
close the Standard performance gap.

The repeatable mixed scenario is available through
`scripts/transport-mixed-fairness.sh`. The 2026-12-29 comparison used 4,096 idle
connections, 64 small-response readers, 16 concurrent 64 KiB uploaders, 16
pipelined readers (32 requests per batch), 256 incomplete-header clients, a
15-second measured interval, server GOMAXPROCS=4 and client GOMAXPROCS=2. All
measured requests completed without errors. The repeatable script was run three times per backend, alternating backend
order, with stats disabled during the measured interval. Medians were:

| Workload | Backend | Throughput | p95 | p99 |
|---|---|---:|---:|---:|
| Small requests | Standard | 34,827 req/s | 3,891 us | 5,354 us |
| Small requests | Worker-Poller | 24,769 req/s | 6,612 us | 9,903 us |
| 64 KiB uploads | Standard | 8,672 req/s | 3,844 us | 5,298 us |
| 64 KiB uploads | Worker-Poller | 6,162 req/s | 6,585 us | 9,871 us |
| Pipelined requests | Standard | 286,748 req/s | 3,789 us | 5,227 us |
| Pipelined requests | Worker-Poller | 185,596 req/s | 6,499 us | 9,679 us |

This is a separate mixed-load diagnostic, not the formal transport acceptance
matrix. It demonstrates that the isolated-upload win does not carry over to a
mixed workload: Worker-Poller is about 29–35% lower in throughput, with roughly
1.7–1.9x the p95/p99 latency. The per-poller histograms from an instrumented
run show owner-turn p95 mostly around 131–262 us and p99 around 262 us–1 ms,
while userspace batch-queue p95 can reach 1–2 ms and p99 2–4 ms. Maximum
individual turns were roughly 10–20 ms. The batch-queue measurement is the
positioning delay within one userspace epoll result batch, not kernel readiness
age.

Event-array caps of 8, 16 and 32 were also compared with the original 256-event
batch. Three-run samples showed only small and noisy end-to-end changes; 32 was
marginally better in that sample, but not enough to establish a stable gain.
The production batch size therefore remains 256. The next optimization should
address the serialized owner-turn cost and scheduling between ready connections,
not blindly tune the epoll event-array size or add pollers. Keep the Worker-Poller
experimental; mixed-workload performance acceptance remains unmet.

### Owner-turn fairness and bounded continuations (2026-12-29)

The next pass instrumented read, readiness, handler, write and owner-release
phases independently on each worker poller. The mixed workload showed that the
usual owner turn is short, but a single connection can monopolize it when the
HTTP handler consumes a long pipelined request sequence. Before cooperative
yielding, the mixed profile had per-poller owner-turn p95 around 262 us, userspace
batch-position p95 around 1 ms, and occasional 10–20 ms wall-time outliers.
Read and readiness p95 were already small; the handler phase was the largest
regular component. Write time was negligible in this workload.

The Worker-Poller path now applies two owner-local work budgets:

- At most 8 complete HTTP requests are processed from one connection in one
  owner turn. If buffered pipelined requests remain, the handler returns an
  explicit yield result. The owning poller queues a deduplicated continuation;
  it does not wait for a new EPOLLET edge. It processes at most 32 queued
  continuations between nonblocking epoll polls, so newly ready sockets get a
  chance to run between continuation slices.
- Socket reads are capped at 256 KiB per owner turn. If the budget is reached
  before EAGAIN, the owner schedules a continuation to drain the remaining
  edge-triggered data. This budget does not change the shared-dispatcher path.
  A 1 MiB upload integration test verifies that multiple read continuations
  preserve the complete request body and do not lose the EPOLLET readiness.

A continuation is deferred until pending output drains. This prevents a
connection with a backpressured response from accumulating more pipelined
responses while the socket cannot accept output. The continuation queue is
owner-only, deduplicated per connection, and bounded per drain slice. The
instrumented mixed run observed roughly 55–57 thousand protocol yields per
poller, with a maximum continuation queue depth of four. No read-budget yields
occurred in that 64 KiB workload, as expected; the separate 1 MiB test covers
that path.

The same pass removed repeated pipeline-tail copies. Previously every pipelined
request copied all remaining bytes before processing the current frame. The
owner now keeps the tail as a view into the retained pending buffer and recycles
the owning allocation only after all buffered frames are consumed. In the mixed
profile, `pipeline_copy_bytes` fell to zero. The shared-dispatcher behavior is
unchanged.

With four pollers, 4,096 connections, 64 small-request readers, 16 concurrent
64 KiB uploaders, 16 pipelined readers (32 requests per batch), 256 incomplete
header clients, a 15-second measured interval, server GOMAXPROCS=4 and client
GOMAXPROCS=2, five alternating-order runs produced these medians (stats disabled
during measurement):

| Workload | Backend | Throughput | p95 | p99 |
|---|---|---:|---:|---:|
| Small requests | Standard | 36,263 req/s | 3,795 us | 5,204 us |
| Small requests | Worker-Poller | 33,240 req/s | 5,287 us | 7,855 us |
| 64 KiB uploads | Standard | 9,010 req/s | 3,738 us | 5,155 us |
| 64 KiB uploads | Worker-Poller | 8,305 req/s | 5,264 us | 7,806 us |
| Pipelined requests | Standard | 296,529 req/s | 3,713 us | 5,115 us |
| Pipelined requests | Worker-Poller | 169,009 req/s | 6,177 us | 8,643 us |

Compared with the earlier no-yield mixed diagnostic, small-request and upload
throughput improved by roughly one third, and their p95/p99 latency fell by
about one fifth. Pipeline throughput is about 9% lower than the earlier
no-yield Reactor sample: this is the deliberate cost of yielding after eight
requests rather than letting one connection monopolize its owner. The zero-copy
pipeline-tail change removes the O(remaining-pipeline-bytes) copy on every
request, but it does not erase the per-request protocol/handler cost.

The final instrumented run (stats enabled, so not used for throughput
comparison) reported owner-turn p95 around 32.8 us and p99 around 65.5 us;
read-phase p95 around 8.2 us, readiness p95 around 1 us, handler p95 around
65.5 us, and batch-position p95 around 262 us. Occasional phase maxima still
reached roughly 6–13 ms. These are wall-clock maxima and may include scheduler
preemption; they are not evidence that the owner spent that entire time on-CPU.
The remaining tail therefore still needs CPU-time / scheduler tracing before
further scheduling policy changes are justified.

This mixed diagnostic still does not pass Standard overall: Worker-Poller is
about 8% lower on small-request and upload throughput and about 43% lower on
pipeline throughput, with higher p95/p99 latency. The formal acceptance matrix
has not been rerun after this change. Do not treat this experiment as an overall
performance acceptance pass.

### Formal acceptance matrix after owner-turn fairness changes (2026-12-29)

The full 512 / 1,024 / 4,096 connection matrix was rerun after the cooperative
continuation and 256 KiB read-budget changes. Each scenario has three
process-isolated samples, 400,000 small requests, 100 x 64 KiB uploads, 64
clients, 500 churn connections, server GOMAXPROCS=4 and client GOMAXPROCS=2.
The result remains **not accepted**:

| Idle connections | Metric | Reactor / Standard | Gate | Result |
|---:|---|---:|---:|---|
| 512 | Small-request throughput | 1.132x | ≥0.97x | Pass |
| 512 | Small-request p95 / p99 | 1.024x / 1.051x | ≤1.05x | p99 fails narrowly |
| 512 | Upload throughput | 1.159x | ≥0.95x | Pass |
| 512 | Upload p95 / p99 | 0.913x / 0.867x | ≤1.05x | Pass |
| 1,024 | Small-request throughput | 1.183x | ≥0.97x | Pass |
| 1,024 | Small-request p95 / p99 | 0.983x / 1.014x | ≤1.05x | Pass |
| 1,024 | Upload throughput | 1.006x | ≥0.95x | Pass |
| 1,024 | Upload p95 / p99 | 1.070x / 0.969x | ≤1.05x | p95 fails |
| 4,096 | Small-request throughput | 1.032x | ≥0.97x | Pass |
| 4,096 | Small-request p95 / p99 | 1.123x / 1.114x | ≤1.05x | Both fail |
| 4,096 | Upload throughput | 1.251x | ≥0.95x | Pass |
| 4,096 | Upload p95 / p99 | 0.857x / 0.857x | ≤1.05x | Pass |

All scenarios had zero request errors. HeapAlloc and RSS remained about 47–71%
lower than Standard, and idle goroutine count remained close to one per server
rather than one per connection.

The change materially improves the 4,096-connection upload tail and small
request throughput, but the 4,096 small-request p95/p99 remain 12.3% / 11.4%
above Standard. There are also two narrow failures at lower connection counts:
512 small-request p99 (+5.1%) and 1,024 upload p95 (+7.0%). Therefore the full
acceptance checker still fails four gates. The next investigation should focus
on the remaining 4,096 small-request tail and the rare 512/1,024 outliers, using
CPU-time and Go scheduler tracing to distinguish actual owner CPU work from
wall-clock preemption. Do not increase poller count or relax acceptance limits
based on these results.

### Small-request CPU attribution (2026-12-29, diagnostic only)

Added `scripts/profile-transport-latency.sh` and extended `transportstress -cpu-profile`
to capture the server CPU profile around the isolated small-request latency phase.
The script keeps 4,096 idle connections open, profiles Standard and Worker-Poller
in separate server processes, and excludes upload work from the profile window.
The trace script was also run with Worker-Poller enabled; traced results are
attribution only and must not be compared as performance gates.

One 200,000-request / 64-client diagnostic sample at GOMAXPROCS=4 reported:

| Metric | Standard | Worker-Poller |
|---|---:|---:|
| Throughput | 81,450 req/s | 80,682 req/s |
| p50 | 619 us | 418 us |
| p95 | 2,113 us | 2,867 us |
| p99 | 3,655 us | 4,856 us |

The profile's largest flat sample bucket was `internal/runtime/syscall/linux.Syscall6`
(78.6% Standard, 81.0% Worker-Poller). This symbol is a generic syscall wrapper;
it does not identify which kernel operation consumed the time, and must not be
interpreted as protocol CPU cost. Reactor call stacks attribute about 56.8%
cumulative samples to `WriteOwned -> Conn.write -> unix.Write`, and about 12.8%
to `EpollWait`; `readReadyWorkerOwned` accounts for about 13.5% cumulative.
These are profile samples/cumulative attribution, not mutually exclusive CPU
percentages.

Runtime trace regions show `epoll.output.direct-write` averaging about 10.1 us
(p95 18.2 us), while its enclosing connection mutex hold averages about 11.0 us;
mutex wait averages only 0.15 us. This makes the direct socket write path and
its syscall duration the strongest next target to isolate, rather than mutex
contention. `reactor.processBytes` averages 14.8 us wall time, but its nested
middleware-handler region averages only 0.25 us; trace-region wall time may
include preemption and is not CPU time. Request-context acquire/release regions
are each below 0.5 us on average. The trace's occasional multi-millisecond
maxima are likewise not proof of multi-millisecond CPU work.

The first scheduler-delay profile did not resolve owner-poller goroutine delay
cleanly (most delay samples were attributed to an unknown binary node), so it
is not sufficient to conclude that Go scheduler latency is the cause. Next,
add owner-turn goroutine identity to the trace and correlate runnable-to-running
waits with direct-write syscall duration and request completion. Also compare
write syscall count, bytes per write, short writes and EAGAIN under the same
small-request workload. No transport behavior or scheduling parameters were
changed as part of this diagnostic pass.


### Small-request end-to-end attribution (2026-12-29)

The next diagnostic pass separated the client request write, server handler
entry, first response byte, and completion of the response. The new
`scripts/diagnose-transport-latency.sh` runs the server and client in separate
processes, keeps 4,096 idle connections open during the 64-client latency phase,
and enables request timestamps plus `httptrace` only for this diagnostic. Its
measurements are not formal acceptance samples because the additional headers
and callbacks perturb the request path.

Five alternating-order 100,000-request samples produced these medians:

| Metric | Standard | Worker-Poller | Difference |
|---|---:|---:|---:|
| Throughput | 61,211 req/s | 66,988 req/s | +9.4% |
| Total p50 | 939 us | 733 us | -206 us |
| Total p95 | 2,315 us | 2,501 us | +186 us |
| Total p99 | 3,524 us | 3,712 us | +188 us |
| Client write p95 | 15 us | 16 us | +1 us |
| Client write → server handler p95 | 921 us | 305 us | -616 us |
| Server handler → first response byte p95 | 1,906 us | 2,059 us | +153 us |
| First response byte → completion p95 | 16 us | 18 us | +2 us |

This changes the diagnosis materially: the Reactor reaches the request handler
faster, and client write time is essentially equal. The remaining p95 difference
appears after handler entry and before the first response byte reaches the
client. It is not caused by a slow application handler or a slow client body
read. The server-side phase counters narrow this further: handler p95 is about
2 us, response serialization p95 about 0.5 us, response flush p95 about 32 us,
and the socket write syscall p95 about 8 us (p99 about 32 us). Direct writes
account for all 208,260 measured writes in the separate 200,000-request sample;
there were no short writes or EAGAIN returns. Thus the remaining roughly
150–200 us p95 delta is not explained by handler CPU, serialization, or the
socket write syscall itself. It is in the response-delivery interval between
flush completion and the client's first-byte observation, including TCP/kernel
and client wake-up effects.

Go trace attribution was also split between server and client processes. In the
latency window, server owner Runnable→Running waits were generally in the
single-digit to low-tens-of-microseconds p95 range, while the Standard server's
handler-worker goroutines showed higher aggregate scheduler waits. Client
worker p95 scheduler wait was only a few microseconds for both backends; p99
outliers were larger and somewhat higher for Reactor. This does not support
server owner scheduler starvation as the primary p95 cause. Trace-enabled
runs are attribution-only and are not compared against the no-trace benchmark.

A targeted 8-poller experiment did not improve the tail: throughput was similar,
while p95/p99 remained above Standard. The default poller count was not changed.
The diagnostics now distinguish these dimensions without turning on CPU-clock
sampling in ordinary profiles:

- `FRAMEWORK_EPOLL_STATS=1` enables syscall, event-batch, owner-turn, and
  response-phase histograms.
- `FRAMEWORK_EPOLL_CPU_STATS=1` additionally samples current-thread CPU time;
  set it together with `FRAMEWORK_EPOLL_STATS=1`. These samples are discarded
  when the goroutine migrates between OS threads and are attribution-only.
- `scripts/trace-transport-phases.sh` traces the external server and client
  separately, with request-phase markers and per-goroutine scheduler waits.
- `scripts/profile-transport-latency.sh` captures a server CPU profile around
  the isolated latency phase without enabling the instrumentation counters.

The full formal acceptance matrix remains **not accepted**. No write policy,
TCP option, poller count, or buffer size was changed in this pass: the remaining
p95 delta is now localized to response delivery after the server has flushed,
but the evidence does not yet justify a speculative socket-option or scheduling
change. The next safe experiment is to correlate server flush completion with
kernel TCP transmit/ACK timing and client first-byte wake-up, then change only
the mechanism shown to account for the residual delay.


### Kernel receive timestamp attribution (2026-12-29)

The next experiment used Linux `SO_TIMESTAMPNS` on the external benchmark
client socket. A diagnostic `net.Conn` wrapper reads with `recvmsg` and records
the kernel software receive timestamp from the ancillary data; at
`httptrace.GotFirstResponseByte`, it compares that timestamp with the current
userspace wall clock. This measures the interval from the packet's kernel
receive timestamp to the Go read path returning bytes. It includes socket
wake-up, runtime netpoll dispatch, and client goroutine scheduling; it is not a
pure scheduler measurement. It is only enabled by
`FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP=1` and is not part of normal benchmarks.

Three 30,000-request runs at 4,096 idle connections and concurrency 64 gave:

| Backend | Kernel RX → userspace p50 (run 1/2/3) | p95 (run 1/2/3) | p99 (run 1/2/3) |
|---|---:|---:|---:|
| Standard | 551 / 569 / 574 us | 1,817 / 1,822 / 1,869 us | 2,694 / 2,711 / 2,850 us |
| Reactor | 631 / 617 / 677 us | 2,307 / 2,211 / 2,394 us | 3,515 / 3,499 / 3,279 us |

The measured client-side receive-to-userspace interval is substantial: its p95
is around 1.8 ms on Standard and 2.2–2.4 ms on Reactor in these instrumented
runs. That interval is large enough to explain much of the earlier
flush-to-first-byte residual, and Reactor is about 0.4–0.5 ms worse at p95 in
this sample. The end-to-end p95 in these same runs was 2.20–2.29 ms on Standard
and 2.49–2.74 ms on Reactor. Throughput varied between runs, so these values
are attribution evidence, not an acceptance benchmark.

This is a more specific result than the earlier client-worker scheduler
summary: that summary measured the benchmark worker goroutines, not the
`net/http` persistent-connection read-loop goroutine that receives socket
readiness. The timestamp result points to the receive/read-loop wake-up path as
a candidate, but does not yet distinguish kernel wake-up latency from Go
netpoll/run-queue delay. Nor does it establish when the server's packet was
transmitted. The Box does not grant `CAP_NET_RAW` or access to tracefs, so
`tcpdump` and kernel tracepoints are unavailable. A standalone probe confirmed
that unprivileged `SO_TIMESTAMPNS` receive timestamps and software
`SO_TIMESTAMPING` TX timestamps can be enabled on loopback sockets. The
Reactor Worker-Poller TX error-queue path is now implemented and validated;
the Standard backend remains uninstrumented for server TX timestamps.

No production socket policy or scheduling behavior was changed. The diagnostic
client path is opt-in, and the formal acceptance gates remain unchanged and
not passed.

A follow-up client runtime trace attached a trace log to each timestamped
socket-read return, which identifies the actual `net/http` persistent-connection
read-loop goroutine (rather than the benchmark worker goroutines). In a 5,000-
request trace run, the read-loop goroutine's matched Runnable→Running p95 was
about 1.148 ms on Standard and 0.877 ms on Reactor; the corresponding
kernel-RX-to-Read-return p95 was 1.782 ms and 1.592 ms. The p99 scheduler waits
were 2.067 ms and 2.565 ms. The scheduler wait is therefore a substantial
component of the receive-to-userspace interval on both backends. However,
trace-enabled scheduling changed the relative backend ordering compared with
the no-trace timestamp runs, so these figures cannot explain the no-trace
Reactor regression by themselves. They also do not isolate the time spent
between kernel socket readiness and the runtime marking the read loop runnable.
The server TX and client RX timestamps are now correlated in the follow-up
experiment below. The remaining gap is to separate kernel receive readiness,
Runtime Netpoll wakeup, and scheduler dispatch; no scheduler or TCP policy
change is justified yet.


### Server TCP TX timestamp correlation (2026-12-29)

The Linux Worker-Poller path now has an opt-in server-side TX timestamp probe,
controlled by `FRAMEWORK_EPOLL_TX_TIMESTAMP=1`. It enables
`SOF_TIMESTAMPING_TX_SOFTWARE | SOF_TIMESTAMPING_SOFTWARE |
SOF_TIMESTAMPING_OPT_ID | SOF_TIMESTAMPING_OPT_ID_TCP |
SOF_TIMESTAMPING_OPT_TSONLY` on each accepted socket. The socket's duplicate
FD shares these options with the accepted socket; no timestamping is enabled
by default. The owner drains `MSG_ERRQUEUE` before checking `SO_ERROR`, ignores
only `SO_EE_ORIGIN_TIMESTAMPING` notifications, and preserves real asynchronous
network errors from other extended-error origins.

TCP `ee_data` is treated as a byte-stream offset, not a write-call sequence.
`SOF_TIMESTAMPING_OPT_ID_TCP` is required to make the returned ID the inclusive
`write_seq`-based byte offset; without it, the ID may be relative to `snd_una`
and drift with outstanding data. A bounded per-connection map correlates that
ID with the userspace Flush boundary. Kernel TX timestamps and Flush timestamps
use the system wall-clock domain; `tx_minus_flush_ns` can be negative because
software TX timestamping occurs inside the socket write, before the adapter's
no-op Flush method returns. This is expected and is not network transit time.

The client timestamp wrapper now emits a runtime trace event for the first
response read after each connection write, including absolute kernel RX and Go
Read-return wall-clock timestamps. With both ends on the same host/clock, the
three stages can be compared as: server `tx_unix_ns`, client
`kernel_rx_unix_ns`, and client `go_read_unix_ns`. For separate hosts, clocks must
be synchronized and their offset/uncertainty measured before subtracting these
absolute values. Loopback TX→RX is stack traversal time, not NIC or physical
network latency.

A focused loopback regression test verifies that the TCP timestamp ID equals
the final byte offset, that a second TX timestamp is consumed by the production
error-queue drain path, and that this notification does not become `SO_ERROR`.
`TestReactorServesFasthttp` also runs with Worker-Poller and TX timestamping
enabled to exercise accepted-socket setup and ordinary HTTP responses.

This remains diagnostic-only. It adds syscall/error-queue and logging overhead
and must not be enabled in formal performance acceptance runs. The formal
acceptance matrix remains not accepted; no TCP behavior or production default
was changed.


The complete loopback collection is available through
`scripts/trace-transport-tx.sh`. It records server and client Go traces, server
TX software timestamps, client RX timestamps, and both socket endpoints. The
4-tuple plus the common realtime clock allows the server TX record and client
first-byte record to be paired without relying on FD values or timestamp queue
arrival order. The script is intentionally separate from the formal matrix.


Four diagnostic runs used 4,096 idle connections, 64 concurrent clients,
and 10,000 measured requests per run (the TX/RX collection itself is opt-in
and is not a formal acceptance run). Per-connection TCP stream order and the
client/server 4-tuple were used to pair each response's TX software timestamp
with its client kernel RX timestamp. All 10,064 client first-byte samples per
run had a corresponding TX sample on the same connection; no TX timestamp
was missing its Flush boundary. The measured p50/p95/p99 ranges across runs
were:

| Interval | p50 | p95 | p99 |
|---|---:|---:|---:|
| TX timestamp minus Flush completion | -6.50 to -4.05 us | -3.91 to -3.72 us | -3.71 to -3.61 us |
| Server TX → client kernel RX | 1.13 to 1.40 us | 1.76 to 2.25 us | 3.27 to 4.12 us |
| Client kernel RX → Go `Read` return | 518 to 618 us | 2.81 to 2.98 ms | 3.97 to 5.27 ms |

The negative TX-minus-Flush interval is expected: the software TX timestamp is
generated in the socket write path, before `WriteOwned` returns and the adapter
records Flush completion. On loopback, TX→kernel-RX is only about 2 us at p95.
The multi-millisecond tail is therefore not caused by packet transmission or
loopback delivery. It appears after the packet is timestamped in the client's
kernel and before the Go `Read` call returns. This interval includes socket
wakeup, runtime netpoll handling, and goroutine scheduling; it is not a pure
run-queue measurement. The earlier runtime trace's Runnable→Running attribution
showed scheduler delay is one contributor, but these experiments do not yet
separate kernel wake-to-runnable from runtime netpoll and scheduler delays.

This narrowed the remaining investigation to the client read-loop path between
RX timestamp, socket readiness, Runtime Netpoll wake, Runnable, and Running.
The subsequent trace decomposition is recorded below. It does not justify
changing server TCP settings, poller count, or write batching. The formal
performance acceptance matrix remains not passed.


### Client Runtime Netpoll wake and scheduler decomposition (2026-12-29)

The client timestamp wrapper now emits `transportstress.read` trace events at
read entry and first-byte return. The trace log's goroutine ID identifies the
HTTP Transport's persistent-connection read loop. A new
`scripts/summarize-client-netpoll-trace.py` correlates those events with that
goroutine's `Running→Waiting (network)`, `Waiting→Runnable`, and
`Runnable→Running` transitions. It maps the kernel's realtime RX timestamp
into the runtime trace's monotonic clock using the same read-return event's
wall-clock timestamp, rather than assuming the two clocks share an epoch.

One complete 4,096-idle / 64-concurrency / 10,000-request trace run yielded
10,032 correlated first-byte read waits. The distribution was:

| Interval | p50 | p95 | p99 |
|---|---:|---:|---:|
| Read call → Runtime network wait | 1.86 us | 2.82 us | 8.51 us |
| Kernel RX → Waiting→Runnable | 348 us | 1.181 ms | 1.938 ms |
| Runnable → Running | 532 us | 2.348 ms | 3.386 ms |
| Running → Read return | 4.67 us | 7.74 us | 39.49 us |
| Kernel RX → Go Read return | 938 us | 3.362 ms | 4.488 ms |

This separates two substantial intervals: time from the kernel RX timestamp to
the runtime marking the waiting read goroutine Runnable, and time spent
Runnable before it actually runs. Once Running, the read returns quickly. The
first interval is not a pure runtime-netpoll cost: it also includes kernel
readiness notification and scheduling of the runtime poller thread. The second
interval is the goroutine's scheduler wait. The p95 values are not additive
quantiles; each row is independently calculated over the same correlated
samples.

The trace itself perturbs scheduling. The traced kernel-RX-to-Read p95 was
3.36 ms, compared with 2.81–2.98 ms in the preceding untraced timestamp runs.
Treat this decomposition as localization evidence, not as an unperturbed latency
measurement. A second trace attempt ran out of disk space before collecting
all requests and is excluded. No server TCP, poller-count, or write-queue
settings were changed. Formal performance acceptance remains not passed.


### Client Runtime Netpoll M/P and scheduler contention probe (2026-12-29)

The next experiment keeps the server architecture unchanged and introduces a
client-only `-scheduler-load N` diagnostic switch. It starts N CPU-bound
Goroutines only after the idle sockets are established and stops them after the
latency phase. This intentionally competes for the client's Ps; it is not a
production tuning option. `scripts/trace-transport-tx.sh` now accepts
`SERVER_BACKEND=standard|reactor` and `SCHEDULER_LOAD=N`, so the same client
instrumentation can be run against either server implementation.

The Go Runtime does not use a permanently dedicated Netpoll goroutine. In the
Go 1.27.5 runtime source used by this build, `findRunnable` first attempts a
nonblocking `netpoll(0)` while holding a P. If that does not find work, the
blocking poll path releases the P, waits in `netpoll`, then attempts to acquire
a P before injecting ready Goroutines. If no P is available, it injects the
ready list without a P. `pollingNet` also ensures that only one M performs the
network poll at a time. Thus the relevant unit is the M executing the runtime
poll, not a dedicated poller thread that owns a fixed P.

The trace summarizer now retains the M/P context attached to each
`Waiting→Runnable` and `Runnable→Running` transition. In particular, `P=-1` on
the wake transition means the runtime marked the read-loop Goroutine Runnable
from an M that did not hold a P; it is evidence that a P was not available at
that handoff. This is distinct from the subsequent Runnable→Running interval,
which measures how long the read-loop Goroutine waited before it was scheduled.

A controlled 512-idle / 32-concurrency / 1,200-request experiment used a
Reactor server at GOMAXPROCS=4 and varied only the client GOMAXPROCS and
CPU-bound load. Each row is one trace-enabled diagnostic run (not a repeated
acceptance sample):

| Client GOMAXPROCS | CPU-bound load Goroutines | RX→Waiting→Runnable p95 | Runnable→Running p95 | P=-1 at wake |
|---:|---:|---:|---:|---:|
| 2 | 0 | 403 us | 799 us | 0.4% |
| 2 | 1 | 1.669 ms | 2.060 ms | not captured in this first run |
| 2 | 2 | 9.101 ms | 11.027 ms | not captured in this first run |
| 4 | 0 | 242 us | 546 us | not captured in this first run |

A separate repeat of the 2-P / 2-load case showed substantial run-to-run
variation: p95 was 1.155 ms for RX→Runnable and 1.208 ms for Runnable→Running,
while p99 reached 5.161 ms and 34.179 ms respectively. Another trace-enabled
2-P / 2-load sample had 55 of 832 wake transitions (6.6%) occur with `P=-1`,
compared with 3 of 831 (0.4%) in its no-load counterpart. These results support
the causal direction that CPU-bound client Goroutines can delay both the
Netpoll-to-Runnable handoff and ordinary Goroutine dispatch, but the large
run-to-run spread means the exact tail values are not yet stable or suitable
for acceptance claims.

For a backend comparison, both server variants were tested with the same Go
`net/http` client, GOMAXPROCS=2, 4,096 held idle sockets, 64 concurrent requests,
and 1,200 measured requests. One trace run per backend reported:

| Server backend | RX→Waiting→Runnable p95 | Runnable→Running p95 | RX→Go Read return p95 |
|---|---:|---:|---:|
| Reactor | 938 us | 1.831 ms | 2.634 ms |
| Standard | 1.025 ms | 2.320 ms | 3.197 ms |

At the smaller 512-idle / 32-concurrency setting, the corresponding Reactor
and Standard p95 values were also close (403/799 us versus 413/793 us). This
suggests that the large receive-side scheduler delay is present with both
servers and is primarily on the shared client Runtime Netpoll/scheduler path;
server response timing and event burst shape can still influence the observed
values. The backend comparison is diagnostic only: trace overhead is
significant, and the runs were not repeated enough to infer a stable backend
advantage.

The separation is now more precise:

- Kernel RX→Waiting→Runnable includes kernel readiness notification, the M
  that performs runtime Netpoll processing, and the transition that makes the
  read loop Runnable. It is not a pure poller-thread CPU duration.
- The M/P context identifies whether the wake transition had a P. `P=-1`
  samples expose a handoff where the runtime had to enqueue the ready G without
  a P available.
- Runnable→Running is the ordinary scheduler wait after the G is Runnable.
- Running→Read return remains only a few microseconds at p95 in the low-load
  samples, so the dominant delay is before the read loop resumes.

The current container does not expose `perf`, tracefs, or kernel scheduler
tracepoints, so Linux run-queue delay for the poller M itself cannot yet be
measured independently. Runtime trace can identify the M/P context, but it
cannot tell how long that M sat runnable in the host kernel before executing.
A future host-level `sched_wakeup`/`sched_switch` trace is required to isolate
that last piece. No server Reactor architecture, TCP policy, poller count, or
queue depth was changed. Formal performance acceptance remains not passed.


### Linux kernel scheduler trace correlation (2026-12-29)

The next-stage collector is now prepared, but this Box cannot execute the
kernel trace: `perf` is not installed, `perf_event_paranoid=4`, the process has
no effective capabilities, and tracefs is mounted but inaccessible to the
unprivileged user. No `sched_wakeup`/`sched_switch` measurements are claimed
from this environment.

The Go 1.27.5 Linux runtime does provide a direct M-to-TID mapping, avoiding a
heuristic thread census. `runtime/os_linux.go:minit` assigns `m.procid` from
`gettid()`, and the runtime trace writer stores `w.mp.procid` as the trace
ThreadID (`runtime/tracebuf.go`). Thus the `M=` value on a Go runtime trace
state-transition line is the Linux OS TID for this build. This is version and
platform specific; re-check the runtime source when changing Go versions or
operating systems. The existing `P=` value remains the runtime P ID, not a Linux
CPU number.

On a Linux host with `perf` and permission to record scheduler tracepoints, run
the same diagnostic collector with:

```sh
KERNEL_SCHED_TRACE=1 \
TRACE_PROFILE=0 CLIENT_TRACE_PROFILE=1 SERVER_TRACE_PROFILE=0 \
SERVER_BACKEND=reactor \
REQUESTS=10000 CONCURRENCY=64 IDLE_CONNECTIONS=4096 \
CLIENT_GOMAXPROCS=2 SERVER_GOMAXPROCS=4 \
scripts/trace-transport-tx.sh
```

`KERNEL_SCHED_TRACE=1` records system-wide `sched:sched_wakeup` and
`sched:sched_switch` events using `perf record --clockid mono`. Recording starts
after the server is ready and before the client starts; the parser filters the
kernel trace to client M/TIDs observed in the Go trace. The Go trace uses the
runtime monotonic clock, and the perf capture explicitly selects
`CLOCK_MONOTONIC`; both are converted to nanoseconds for correlation. The
system-wide capture is intentionally opt-in because it requires elevated
performance-monitoring permissions and can add overhead or generate large
files. Keep the run short and check available disk space first.

`scripts/summarize-client-kernel-sched.py` separates these observations:

- `sched_wakeup → sched_switch-in` for the M that performs the
  `Waiting→Runnable` transition: kernel wake-to-OS-thread dispatch delay.
- `sched_switch-in → Waiting→Runnable`: time from that M resuming on CPU until
  the runtime makes the network-waiting G Runnable. This includes runtime
  netpoll processing and any intervening work; it is not a pure syscall cost.
- `sched_switch-out(prev_state=R) → sched_switch-in`: OS scheduling delay for
  an M that was preempted while still runnable.
- For the M that performs `Runnable→Running`, whether it was already on-CPU
  when the G became Runnable, or whether it had to be dispatched first. The
  latter can be compared with the Go-level Runnable→Running interval.
- `P=-1` at `Waiting→Runnable` remains the runtime-level indication that the
  wake transition did not hold a P. Comparing wake M and run M identifies
  whether another M ultimately ran the read-loop G.

The kernel summarizer was checked against synthetic `perf script` records and
its expected wake-to-switch and preemption intervals. A small live Go trace
smoke test confirmed the trace M IDs and Linux TIDs agree on this Go/Linux
build. A privileged host capture is still required to validate the real
`sched_wakeup`/`sched_switch` output format and measure the four intervals.
No server Reactor architecture, TCP policy, or production scheduling setting
was changed. Formal performance acceptance remains not passed.


### Transport performance research closeout (2026-12-30)

The current investigation is closed as an evidence-gathering and architecture
decision cycle. It is **not** a performance acceptance sign-off. The production
Reactor path was not changed during the final TCP timestamp, client Runtime
Netpoll, M/P, or Linux scheduler-correlation work. No third-party Reactor
dependency was introduced.

The latest complete formal matrix remains the one measured after the cooperative
owner-turn fairness change (`7f9e285`). It used 512, 1,024, and 4,096 idle
connections, three runs per backend, 400,000 small requests, concurrency 64,
and 100 buffered 64 KiB uploads. Request errors were zero and the Reactor
retained substantially lower idle memory and goroutine counts than Standard.
Throughput floors passed, but the full matrix did not:

- 512 idle: small-request p99 was 1.051x Standard, narrowly above the 1.05x
  ceiling.
- 1,024 idle: buffered-upload p95 was 1.070x Standard, above the 1.05x
  ceiling.
- 4,096 idle: small-request p95/p99 were 1.123x/1.114x Standard, above the
  1.05x ceiling.

Therefore the result is **not accepted**, even though 64 KiB upload throughput
and the memory profile are favorable. No single favorable workload or metric
can override the failed tail-latency gates. The cooperative owner-turn limits
remain a deliberate fairness trade-off, not a proven global optimum.

The latency attribution work rules out several tempting but unsupported server
changes. On loopback, server TX-to-client-kernel-RX p95 was only 1.76–2.25 us,
while client kernel-RX-to-Go-Read-return p95 was 2.81–2.98 ms in untraced runs.
Runtime tracing localized much of that interval to the handoff that makes the
client read-loop G Runnable and its subsequent Runnable-to-Running wait. These
components were also present with the Standard server, and trace overhead
materially perturbed the tail. The evidence does not justify changing server
TCP settings, poller count, write batching, or introducing a new scheduling
mechanism.

The Linux `sched_wakeup`/`sched_switch` collector is implemented and now has
synthetic regression tests for wake-to-dispatch, preemption, runtime netpoll
execution after M dispatch, P=-1 handoff, and wake-M versus run-M correlation.
However, this Box cannot record kernel scheduler tracepoints (`perf` is absent
and the host denies perf/tracefs access). Consequently there are no real kernel
scheduler measurements, and the collector's final host-level attribution is
not claimed as validated. A short privileged Linux capture is the only remaining
external evidence task; it is not a reason to continue speculative Reactor
code changes here.

Future work should resume only with either (a) a privileged host capture from
both Standard and Reactor using the documented collector, or (b) a new formal
acceptance run on a materially different, controlled host. Until then, preserve
the current architecture and report the performance gate as failed rather than
spending further effort on unmeasured queue, poller, or TCP tuning.


### Dedicated-host transport test kit

A separate workflow, `.github/workflows/transport-test-kit.yml`, builds a
standalone Linux `transportstress` executable and uploads a small test-kit
archive on pushes to `experiment/**`. It can also be manually dispatched from
the default branch to select amd64 (default) or arm64. It does not run benchmarks on a
GitHub-hosted runner and does not modify the performance-history branch.

The archive contains two shell environment configurations and
`scripts/run-transport-scenario.sh`:

- `configs/small-request.env`: 400,000 small requests at concurrency 64.
- `configs/upload-64k.env`: 100 rounds of 64 concurrent buffered 64 KiB uploads.

Both profiles test 512, 1,024, and 4,096 retained idle connections, with three
paired Standard/Reactor runs per count and alternating backend order. They use
a 12/4 server/client GOMAXPROCS split on a dedicated 16-core host, four Reactor
workers, owner-local worker-poller mode, no TLS, and runtime handoff disabled.
These settings are explicit in the config files and can be copied and changed
for a different host. The runner records host metadata, raw JSON and logs, plus
median Markdown/JSON comparisons. It does not label results as a pass/fail
acceptance decision.

On the target host, extract the workflow artifact, raise the open-file limit
(e.g. `ulimit -n 65535`), and run:

```sh
./scripts/run-transport-scenario.sh configs/small-request.env
./scripts/run-transport-scenario.sh configs/upload-64k.env
```

Run on an otherwise idle Linux host and compare Standard/Reactor within the same
run session. Results from this dedicated 16-core profile are not directly
comparable to the earlier GitHub-hosted acceptance matrix, which used a
different CPU allocation.
