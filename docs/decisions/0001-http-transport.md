# Decision 0001: HTTP transport backends

- Status: Accepted; native Reactor remains experimental
- Original date: 2026-12-07
- Revised: 2026-12-07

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
  default, portable compatibility implementation.
- `transport.Reactor` uses CloudWeGo Netpoll `EventLoop` callbacks and a native
  incremental HTTP/1.x connection state machine. It consumes only bytes
  currently available from `netpoll.Reader`, preserves incomplete request
  bytes per connection, parses complete requests with fasthttp's public
  `RequestHeader.Read` plus `Request.ContinueReadBody` (reading bodies directly
  from Netpoll when possible), invokes the existing `fasthttp.RequestHandler`,
  and
  serializes responses through Netpoll's writer.
- Idle Keep-Alive connections return from `OnRequest`; they do not keep a
  blocked `ServeConn` goroutine alive.
- The same `httpx.App` handler, routes, and middleware work on the native path.
  Standard remains the default; applications opt in with
  `httpx.New(httpx.Config{Transport: transport.NewReactor()})`.

## Native Reactor behavior

Implemented and tested:

- HTTP/1.0 and HTTP/1.1 request/response handling;
- fragmented request headers and bodies;
- Content-Length and chunked request bodies (buffered mode);
- `Expect: 100-continue`;
- Keep-Alive, pipelined requests, `Connection: close`, and max requests per
  connection;
- incremental request parsing, bounded header/body buffering, and 400/413/431
  error responses;
- read and idle timeouts, write timeouts, global concurrency and per-IP
  connection limits;
- streamed response bodies;
- context and bufio buffer reuse with explicit connection detachment and
  Netpoll buffer ownership rules.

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

A Linux/amd64 two-P container test at 512, 1024, and 4096 idle Keep-Alive
connections showed approximately four process goroutines for Reactor versus
516, 1028, and 4100 for Standard. RSS was lower for Reactor in this test, while
process-wide HeapAlloc was higher; the measurements include the same client
workload in each process.

Parallel localhost benchmarks showed a repeatable Reactor advantage around
four parallel callers per P, but no universal throughput win: sequential and
high-parallelism results are close or can favor Standard. A 64-concurrent-client
stress workload and buffered upload benchmarks still favor Standard. TLS and
streaming-request tests exercise Standard fallback and are not Reactor A/B
results.

Therefore:

- Standard remains the default and general-purpose recommendation.
- Reactor remains opt-in/experimental for HTTP/1.x services where large idle
  connection populations are a primary resource concern and its compatibility
  limitations are acceptable.
- Do not describe Reactor as universally faster or zero-copy end-to-end.
- Continue to use isolated-process lifecycle measurements, repeated socket
  benchmarks, race tests, and slow-client/body-size tests before widening its
  support or changing defaults.
