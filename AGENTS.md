# Engineering rules for AISearchKit Framework

These rules apply to every package unless a narrower package-level guide says otherwise.

## Correctness before optimization

- Treat externally visible behavior, resource ownership, and concurrency rules as contracts.
- Before changing a hot path, state its preconditions, postconditions, invariants, and failure behavior in code comments or the relevant design document.
- Keep the trusted implementation small. Prefer standard-library primitives and explicit ownership over hidden global state or clever runtime tricks.
- Do not use `unsafe`, data races, unbounded queues, or borrowed memory beyond its documented lifetime to obtain a benchmark win.
- A benchmark improvement is not accepted if it changes protocol behavior, error handling, cancellation, shutdown, or compatibility semantics.

## Go implementation rules

- Keep public APIs small and document exported identifiers.
- Make ownership and lifetime explicit for byte slices, pooled objects, goroutines, file descriptors, timers, and connections.
- Never retain request-owned buffers after the request/handler lifetime unless they are copied or ownership is explicitly transferred.
- Bound queues and buffers. Define what happens when a bound is reached.
- Every goroutine must have a clear owner, stop condition, and shutdown path.
- Handle partial reads/writes, `EINTR`, `EAGAIN`/`EWOULDBLOCK`, EOF, cancellation, and close races deliberately.
- Add regression tests for every behavior or concurrency fix. Add race coverage for shared mutable state.

## Performance workflow

1. Establish a repeatable baseline on the same host, Go version, CPU quota, payload, and concurrency.
2. Profile before changing code; identify CPU, allocation, lock, syscall, and scheduler costs.
3. Change one material variable at a time and preserve a reference implementation where practical.
4. Run repeated benchmarks with `-benchmem`; use `benchstat` or medians and report variance.
5. Validate correctness with tests, race detector, vet, build, and module verification.
6. Record exact commands, environment, raw outputs, and known limitations in `docs/performance.md`.
7. Do not promote an experimental backend or publish a performance claim while a required acceptance gate fails.

## Required local checks

```sh
make check
make bench-router
```

For transport or concurrency changes, also run the isolated transport matrix described in `docs/performance.md` and inspect CPU/heap/block/mutex profiles.
