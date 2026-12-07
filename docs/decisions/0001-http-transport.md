# Decision 0001: Unified fasthttp transport layer

- Status: Accepted (initial implementation)
- Date: 2026-12-07

## Context

`httpx` currently uses `fasthttp.Server` directly for both HTTP handling and
socket lifecycle. We want an event-driven connection backend without replacing
the existing handler, middleware, context, routing, or HTTP protocol behavior.
We also need a portable path for TLS and request-body streaming workloads where
read-ahead buffers can increase memory pressure.

## Decision

Keep fasthttp as the only HTTP protocol engine and introduce a transport boundary
that accepts a `*fasthttp.Server` and a `net.Listener`:

- `transport.Standard` delegates to `fasthttp.Server.Serve`.
- `transport.Reactor` uses an event-driven listener and passes each accepted
  connection to `fasthttp.Server.ServeConn`.
- `httpx.Config.Transport` selects the backend. The default is `Standard`.
  Applications opt into the event-driven adapter with
  `httpx.New(httpx.Config{Transport: transport.NewReactor()})`.
- Unsupported listeners (including TLS listeners) transparently use `Standard`.
- `fasthttp.Server.StreamRequestBody` also selects `Standard` to avoid the
  event runtime's per-connection read-ahead buffers in streaming workloads.
  For services dedicated to large uploads or streaming, configure this option
  and use the same `httpx` handlers through the standard backend. Backend
  selection is per server/listener; a live TCP connection is not migrated
  between backends after inspecting its request headers.
- Both backends share the same fasthttp server, handler, and httpx API.

The event-loop dependency is an implementation detail of the Reactor backend;
its name and API are not exposed as a framework-level concept.

## Important implementation boundary

The first Reactor adapter deliberately uses the public `ServeConn(net.Conn)`
API. This preserves fasthttp's HTTP parser, keep-alive behavior, body handling,
response writer, and connection ownership. It is a compatibility adapter, not
a claim that fasthttp has become natively non-blocking: `ServeConn` remains a
blocking per-connection operation scheduled by the event runtime. Benchmarks
must determine whether this adapter improves real workloads before Reactor is
made the default.

A future native integration would require a supported fasthttp connection
execution API or a carefully maintained protocol-engine extension. We will not
copy private fasthttp parser internals merely to claim zero-copy operation.

## Consequences

- Existing `Handler`, `Middleware`, `Context`, and routing APIs remain unchanged.
- The standard backend remains the default and cross-platform baseline.
- Reactor supports ordinary non-TLS connections through fasthttp's `ServeConn`.
- Streaming request bodies use the standard backend. Large uploads should use
  a server configured with `StreamRequestBody` when incremental body processing
  is required.
- TLS and unsupported platform/listener combinations fall back to Standard.
- The two backends must pass the same HTTP behavior tests. Performance claims
  require socket-level benchmarks covering small requests, keep-alive, large
  uploads, streaming, concurrency, memory, and tail latency.

## Validation required before changing the default

1. Run the same end-to-end benchmark suite against Standard and Reactor.
2. Measure QPS, p50/p95/p99 latency, CPU, RSS, goroutine count, allocations,
   and memory growth under slow clients and large request bodies.
3. Exercise graceful shutdown, connection limits, read/write deadlines,
   keep-alive, client disconnects, and error paths.
4. Confirm behavior on every supported OS; unsupported environments must use
   Standard without changing application behavior.
