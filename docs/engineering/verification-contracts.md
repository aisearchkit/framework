# Verification contracts and engineering workflow

This project borrows a useful idea from proof-oriented systems work: describe the contract at the boundary, then verify that each implementation preserves it. Go tests, race detection, and benchmarks are evidence, not formal proofs. This repository does not claim machine-checked end-to-end correctness.

## Contract template

For non-trivial code, especially parsers, schedulers, transports, storage, and lifecycle code, document:

- **Requires:** valid inputs and state required before the operation.
- **Ensures:** observable result when the operation succeeds.
- **Invariant:** state that must remain true before, during, and after the operation.
- **Failure:** errors, resource cleanup, and whether retry is safe.
- **Ownership:** who owns mutable memory, goroutines, descriptors, timers, and pooled values, and when ownership ends.

Use ordinary Go types and comments for local contracts. Keep cross-package and concurrency contracts in `docs/architecture/` or an ADR.

## Current critical contracts

### HTTP router

- Routes are registered before `App.Handler`; the router is immutable after handler initialization.
- Static edges take precedence over parameter edges. If a static subtree does not match, matching may backtrack to the parameter edge.
- A parameter value borrows bytes from the current fasthttp request path. It must not outlive the handler invocation.
- `Context.Param` materializes a Go string only when the application reads the value. Unread parameters must not allocate.
- Wildcards are terminal route segments and capture the remaining path after the leading separator.

### Event-driven transport implementations

When implementing an event-driven socket transport, require the following contracts:

- The connection owner serializes protocol state and socket writes. No two workers may concurrently mutate one connection's request/response state.
- Input and output queues are bounded; overflow is an explicit error/close path, never silent unbounded growth.
- Edge-triggered readiness must be drained or explicitly retained before the connection owner releases the turn.
- Partial writes preserve the unsent suffix and its ordering. `EAGAIN` waits for readiness; `EINTR` retries.
- Closing a connection releases active-connection accounting exactly once and prevents stale readiness events from targeting a reused descriptor.
- Shutdown stops producers before closing worker queues, then waits for acceptors, dispatchers, and workers.
- Unsupported upstream server features use a compatibility fallback; behavior must not be approximated silently.

### Lifecycle and storage

- Startup failure rolls back already-started components in reverse dependency order.
- Shutdown is idempotent and bounded by the caller's context where supported.
- Atomic file replacement must not expose partially written destination content.
- TTL expiration and concurrent reads/writes must have deterministic, tested semantics.

## Verification layers

| Layer | Evidence | Does not prove |
|---|---|---|
| Unit/property-style tests | Boundary cases and invariants for one package | Correctness under every schedule or input |
| Race detector | Observed data races in exercised paths | Absence of all races |
| `go vet` / build / module verify | Static diagnostics, compilation, dependency integrity | Runtime correctness or security |
| Benchmarks | Repeatable cost under a defined workload | Production throughput or tail latency by themselves |
| Profiles | Attribution of CPU, allocation, blocking, and lock costs | Causality without controlled experiments |
| Isolated load/stress tests | Behavior at defined connection and request scales | Unmeasured workloads, kernels, and deployment environments |

## Performance acceptance

- Compare Standard and Reactor in independent processes with identical workload parameters.
- Include throughput, p50/p95/p99, errors, CPU, RSS/heap, goroutines, and upload behavior.
- Use at least three samples for the checked-in transport matrix.
- A transport optimization is not a general-purpose win if throughput or tail latency regresses materially, even when memory improves.
- Standard remains the default until the documented performance gate passes on the supported CI runner. Keep Linux-only behavior and Standard fallback explicit.
