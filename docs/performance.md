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

# End-to-end TCP with parallel callers and several scheduler widths.
go test ./httpx/transport -run '^$' -bench '^BenchmarkHTTPTransportParallel$' -benchtime=3s -benchmem -count=5 -cpu=1,2,4

# Buffered uploads (64 KiB/1 MiB) and 1 MiB streaming request bodies.
go test ./httpx/transport -run '^$' -bench '^BenchmarkHTTPUpload$' -benchtime=2s -benchmem -count=5

# All microbenchmarks.
go test -run '^$' -bench=. -benchmem ./...
```

The socket benchmarks compare bare fasthttp and the framework's static 204 and
JSON handlers over the Standard and Reactor transports. The parallel benchmark
measures concurrent clients. These are localhost TCP microbenchmarks, not
production load tests. Upload benchmarks currently cover only single-client,
64 KiB/1 MiB localhost bodies; they do not cover production-scale uploads,
concurrent streaming, slow readers/writers, TLS, cross-host network latency,
or p50/p95/p99 distributions. Use a dedicated load tool and deployment-like
environment for those cases.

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
