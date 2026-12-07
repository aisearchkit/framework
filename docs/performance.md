# Performance methodology and baseline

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
trend. The repeated results confirm that the current Reactor-to-`ServeConn`
adapter is slower for sequential localhost requests.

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
- The current Reactor adapter has no repeatable general-purpose performance win:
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
current Reactor adapter: goroutine counts are essentially unchanged, while
observed heap and request latency are higher. Repeat in separate processes and
at larger connection counts before making a final transport decision.

The slow-client and concurrent-upload cases currently validate bounded
functional isolation, not throughput or tail-latency SLOs. Follow-up work must
measure RSS, open file descriptors, CPU, and p50/p95/p99 under longer soak tests,
including TLS and streaming uploads, before deciding whether Reactor should be
retained, redesigned, or restricted to a narrow opt-in workload.
