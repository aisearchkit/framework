# Decision 0001: HTTP transport backends

- Status: Accepted; native Reactor remains experimental
- Original date: 2026-12-07
- Revised: 2026-12-09

## Context

`httpx` uses fasthttp request/response types, `RequestCtx`, middleware, and
handlers. We want an event-driven connection backend without changing the
application-facing routing and handler API, while retaining a portable path for
TLS and streaming request bodies.

The first Reactor implementation called `fasthttp.Server.ServeConn` from a
Netpoll callback. That was not a native event-driven HTTP implementation:
`ServeConn` synchronously owned the connection's Keep-Alive loop and waited for
reads, leaving one blocked callback goroutine per idle connection. Repeated
lifecycle measurements showed no goroutine reduction and worse memory/latency.
That adapter has been replaced.

## Current decision

Keep the transport boundary accepting `*fasthttp.Server` and `net.Listener`:

- `transport.Standard` delegates to `fasthttp.Server.Serve` and remains the
  portable compatibility implementation. The default `auto` policy currently
  selects Standard because Reactor has not met the performance acceptance gate.
- On Linux, `transport.Reactor` owns a native `epoll` loop, connection input
  buffers, and a bounded worker scheduler. It does not depend on
  `github.com/cloudwego/netpoll`.
- Independent epoll sub-reactors each own their accepted connections and incremental HTTP/1.x frame readiness. Each sub-reactor has its own epoll fd and accept loop; duplicated descriptors of the same TCP listening socket distribute accepted connections without multiple waiters sharing one epoll fd. Its socket
  input uses a circular buffer to avoid repeated unread-byte compaction; when
  the ring wraps, it linearizes only at the existing contiguous parser boundary.
  This removes one class of buffer movement but is not end-to-end zero-copy. It buffers
  headers and Content-Length/chunked bodies per connection and only submits a
  complete frame to the bounded worker pool; an incomplete upload does not
  schedule a worker on every read event.
- fasthttp's public `RequestHeader.Read`, `Request.ContinueReadBody`,
  `RequestCtx`, and `RequestHandler` remain the protocol/application
  compatibility layer. Linux epoll owns both socket directions: reads use
  nonblocking `unix.Read`; responses enter a bounded output queue and are
  drained with `unix.Write`/`EPOLLOUT`. No HTTP socket I/O uses the Go runtime
  network poller.
- macOS and other non-Linux platforms explicitly fall back to Standard. A
  native kqueue backend has not been implemented. io_uring is also not yet
  implemented; kernel capability detection alone is insufficient to select it.
- Idle keep-alive connections do not retain one blocked worker goroutine.
- The current Linux implementation intentionally uses one dispatcher. A
  multi-epoll shard prototype was measured with fixed total worker budgets and
  removed because it did not improve throughput or tail latency on the current
  two-P environment. Re-evaluate sharding on a saturated multi-core host before
  adding that complexity back.

## Compatibility boundaries

The native path is intentionally not advertised as a drop-in replacement for
all fasthttp server features. It falls back to Standard for TLS/unsupported
listeners, `StreamRequestBody`, and server hooks or modes that depend on
fasthttp's private connection loop (`HeaderReceived`, `ContinueHandler`,
`ExpectHandler`, `ConnState`, `FormValueFunc`, `ErrorHandler`, `GetOnly`,
`DisablePreParseMultipartForm`, `SleepWhenConcurrencyLimitsExceeded`, custom
`ReadBufferSize`, TCP keepalive settings, `LazyRequestTime`, and specialized
error logging settings).

`RequestCtx.Hijack` and `RequestCtx.TimeoutError*` are not supported by native
Reactor. `RequestCtx.Done`/`Err` are backed by fasthttp's custom-server context
and are not canceled by the native event loop's shutdown. The connection
metadata methods `ConnID`, `ConnTime`, and `ConnRequestNum` do not currently
preserve fasthttp's standard per-connection semantics. Applications that depend on these behaviors must use Standard.
Request bodies are buffered; large/streaming uploads should use
`StreamRequestBody` and therefore Standard. TLS also uses Standard.

These boundaries must remain explicit. Do not silently claim feature parity
where the native engine cannot provide it.

## Performance evidence and default

The native epoll path has substantially lower idle resource usage, but current
end-to-end A/B results still fail the performance gate. Three independent
process runs per backend, 512/1,024/4,096 idle connections, GOMAXPROCS=2,
64 concurrent clients, 5,000 requests, 500 churn cycles, and no TLS produced:

| Metric | 512 | 1,024 | 4,096 |
|---|---:|---:|---:|
| Reactor throughput delta | -27.9% | -2.3% | -37.7% |
| Reactor p95 delta | +0.5% | -31.4% | +42.5% |
| Reactor p99 delta | -11.4% | -44.1% | +41.1% |
| Reactor HeapAlloc delta vs Standard | -39.7% | -39.9% | -40.0% |
| Reactor RSS delta vs Standard | -41.3% | -44.1% | -48.0% |
| Reactor idle goroutines | 1 | 1 | 1 |
| Errors | 0 | 0 | 0 |

The 64 KiB buffered-upload path also remains slower: throughput regressed by
46.6% to 56.9% at 512 and 4,096 connections (the 1,024 run was 6.3% higher); upload p95/p99 also regressed sharply at those two scales.
The current profile shows additional CPU in the epoll dispatcher, read-ready
path, HTTP frame processing, and response path. A direct nonblocking write
experiment reduced some overhead but did not close the gap. These results are evidence that
the architecture is connected end-to-end, not evidence that it is performance
complete.

Therefore:

- Auto currently resolves to Standard, which remains the general-purpose
  recommendation.
- Reactor remains opt-in/experimental; do not promote it from Auto until
  throughput and p95/p99 meet the Standard baseline. The 64 KiB upload path is
  a separate follow-up gate and must be addressed before claiming full feature
  and performance parity.
- CI enforces throughput within 3% of Standard, p95/p99 within 5%, buffered
  upload throughput within 5%, upload p95/p99 within 5%, no errors, and no
  higher HeapAlloc/RSS. A failing gate keeps the PR from being mergeable.
- The current HTML metrics report links to `transport-profiles/flamegraphs.html`,
  a standalone HTML document embedding all CPU, heap, block, mutex, and
  alloc-space flame graph SVGs. Raw pprof files and individual SVGs are also
  retained in the CI artifact.
- Linux epoll correctness, slow-client fairness, independent-process A/B,
  race tests, and flamegraph review remain required acceptance checks.
