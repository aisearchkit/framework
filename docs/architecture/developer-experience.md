# Developer experience and shared utility design

- Status: Initial implementation in progress
- Date: 2026-12-07

## Goals

The framework must be straightforward to configure, test, operate, and extend.
Cross-cutting behavior must be composed at application boundaries rather than
implemented as scattered `if debug`, `if verbose`, or package-global checks.
Public APIs should be small, explicit, and consistent across packages.

## 1. Configuration and runtime modes

### Library packages do not parse command-line flags

The framework is a library. It must not register global flags, inspect process
arguments, mutate the default logger, or silently start diagnostic listeners.
A command or application owns CLI parsing and converts flags into typed config.

The application-facing configuration uses the runtimecfg.Config root with focused sub-configurations:

- `Runtime`: environment (`development`, `production`, `test`), service name,
  shutdown timeout, and optional build metadata.
- `Logging`: level, encoding (`text`/`json`), source location, and output.
- `HTTP`: server limits/timeouts, transport, middleware, and trusted proxy policy.
- `Observability`: metrics, tracing, and health/readiness integration.
- `Diagnostics`: opt-in pprof/diagnostic endpoints and their bind address.

Do not force every package to import a giant root config. The application
composition layer maps root config into package-specific Config structs. Each
package remains independently usable and testable.

### Debug and log-level semantics

CLI shorthand belongs in the executable, not in library packages:

- `-debug` selects development defaults and implies debug logging only when no
  explicit log level was provided.
- `-log debug|info|warn|error` is the explicit level override.
- An explicit `-log` value wins over the `-debug` default.
- Debug mode does not change business logic, authorization, validation, or
  response payloads. It must never expose stack traces or secrets to clients.
- pprof and other sensitive diagnostics remain separately opt-in and must bind
  to loopback or an explicitly protected listener by default.

Logging is configured once. Use `slog.LevelVar` (or an equivalent configured
handler) to filter records. Packages always emit semantically correct levels;
they do not branch on a global debug boolean. Guard only expensive diagnostic
attribute construction with `logger.Enabled(ctx, slog.LevelDebug)` when needed.

A CLI may implement this mapping without scattering conditionals:

```go
level := slog.LevelInfo
if debug {
    level = slog.LevelDebug
}
if logLevelWasSet {
    level = parseLogLevel(logLevel)
}
logger := logging.New(os.Stderr, logging.Config{Level: level})
```

The final application config should pass the same logger to HTTP, lifecycle,
plugin, and other components. Avoid implicit use of `slog.Default()` in
constructors where a logger can be injected; retain a documented default for
convenience APIs.

## 2. Logging and request context

- Use `log/slog` as the structured logging contract; do not create another
  formatting DSL.
- Add component attributes once with `logger.With(...)`, not on every log call.
- Propagate request-scoped values through `context.Context` and a small,
  documented set of keys (request ID, trace/span context, tenant only when
  explicitly supported).
- Avoid logging request/response bodies, credentials, tokens, or arbitrary
  headers by default.
- Recovery logs stack traces only to the configured logger in development or
  when explicitly enabled; the HTTP response remains generic.
- Access logging should be opt-in middleware or an observability preset, not a
  hidden side effect of enabling debug mode.

### Current code audit

The current implementation has no scattered `if debug` branches, which is a
useful starting point. The following inconsistencies should be addressed in a
controlled refactor:

| Area | Current behavior | Planned direction |
|---|---|---|
| Logger defaults | `httpx.New`, `Recovery`, `AccessLog`, and `logging.FromContext` independently fall back to `slog.Default()` | Inject one configured logger at composition time; keep convenience defaults explicit |
| Request IDs | `httpx.RequestID` uses a cryptographically random 128-bit ID; entropy failures return an error instead of degrading to timestamps | Keep generation local to `httpx` until a second package has the same concrete requirement |
| Tracing context | Middleware starts from the request context and extracts through the configured propagator using all request headers, including baggage | Implemented; covered by trace-context and baggage tests |
| Time | Auth and memory storage have injectable clocks; file storage and HTTP middleware call `time.Now()` directly | Decide where deterministic time injection is valuable; avoid a global clock singleton |
| Validation helpers | Metric-name validation is private to `metrics`; route validation is private to `httpx` | Keep domain-specific validators local; share only identical rules with multiple owners |
| Constructor style | Some packages use Config structs, others use positional/variadic optional arguments | Prefer Config structs as options grow; preserve concise constructors for genuinely small APIs |

These are audit findings, not instructions to create a shared helper for every
row. In particular, do not move route validation or metric validation into a
generic validation package merely because both return errors.

## 3. Utility package policy

Do not create a public catch-all `util`, `common`, `helper`, or `misc` package.
Those packages become dependency dumping grounds and make ownership unclear.

Rules:

1. Keep a helper in its owning package when it has one domain owner.
2. Promote code to `internal/<domain>` only when at least two packages need the
   same behavior and the semantics are genuinely identical.
3. Promote a capability to a public package only when applications have a
   supported reason to call it directly and its API can be maintained.
4. Avoid generic wrappers around one-line standard-library calls.
5. Do not abstract for hypothetical reuse. Add the abstraction with the second
   real use case, backed by tests and benchmarks where it is on a hot path.
6. Keep hot-path helpers allocation-conscious and benchmark them in context.

Candidate shared internals, subject to actual reuse:

| Candidate | Responsibility | Current evidence / action |
|---|---|---|
| `internal/clock` | Injectable wall/monotonic time source | Auth token manager, login limiter, memory storage inject clocks; file storage still calls `time.Now` directly. Unify only if tests or behavior need a common clock contract. |
| `internal/id` | Cryptographically strong request/correlation IDs | HTTP request ID generation currently has a weak timestamp fallback. Prefer a single well-defined generator with explicit entropy failure behavior. |
| `internal/netx` | Trusted client IP and address parsing | Do not add until proxy trust policy is designed; never trust forwarded headers implicitly. |
| `internal/validate` | Shared validation primitives | Keep metric-name validation private unless another package needs exactly the same grammar. |
| `internal/testclock` / `internal/testutil` | Test-only fakes and fixtures | Add narrowly, not as a production dependency. |

The first utility audit addressed request ID entropy handling without creating a one-use shared package. Time remains package-local and injectable where deterministic tests already need it; file-store and HTTP elapsed-time paths should be revisited only when a concrete testability or behavior requirement justifies a common clock contract. Do not perform a broad mechanical move of helpers into a new package.

## 4. API and error conventions

- Constructors that can fail return `(*T, error)`; do not panic for invalid
  application input.
- Keep `Must...` helpers only for static/programmer-controlled setup.
- Export sentinel errors for conditions callers are expected to branch on;
  wrap lower-level errors with `%w` and add operation context.
- Accept `context.Context` as the first parameter for blocking or cancellable
  operations. Do not replace a caller's context with `context.Background()`
  inside request processing.
- Prefer Config structs when a constructor has multiple optional settings.
  Avoid growing variadic positional arguments.
- Defaults must be documented and applied in one place. Zero values should be
  safe where practical.
- Avoid package-global mutable configuration and implicit environment reads.

## 5. HTTP middleware and observability composition

The HTTP stack should be assembled once during application startup. A future
`httpx` preset may compose request ID, recovery, access logging, metrics, and
tracing in a documented order, while each middleware remains independently
usable. The default stack must not silently enable expensive telemetry.

A request should carry one context through middleware and handlers. Tracing
should extract the configured propagator from the full request headers (rather
than manually copying only selected propagation headers), and should preserve
cancellation/deadline semantics where the underlying server exposes them.

## 6. Performance and resource boundaries

- No unbounded goroutine-per-task or buffer growth without an explicit limit.
- All queues, pools, connection counts, body sizes, and concurrency limits need
  documented defaults and observable saturation behavior.
- Pooling is allowed only where ownership and reset semantics are clear.
- Do not add debug branches to request hot paths; use configured logger levels,
  middleware composition, and optional hooks.
- Every performance-sensitive abstraction needs a benchmark against the simpler
  baseline and must include allocation and contention measurements.

## 7. Implementation order

1. Establish reproducible socket-level Standard/Reactor benchmarks and retain
   the initial results in `docs/performance.md`.
2. Keep Standard as the default until Reactor demonstrates a repeatable win.
3. Define the `runtimecfg.Config` application composition contract and keep CLI
   parsing in executables; configure one logger and inject it into components.
4. Preserve the request context through `httpx.Context` and extract all configured
   OpenTelemetry propagation fields; fail request-ID generation explicitly if
   the system entropy source fails.
5. Keep time helpers package-local until multiple real call sites justify a
   shared internal clock abstraction.
6. Unify middleware/observability presets and add examples for development and
   production configurations.
7. Re-run all correctness, race, portability, and end-to-end benchmark suites.

## Non-goals

- No public generic `utils` package.
- No framework-owned global `-debug` or `-log` flags.
- No debug-mode conditionals scattered across business or infrastructure code.
- No claim that Reactor is faster based on in-process microbenchmarks.


## 8. Middleware, logger, and error conventions

`httpx.App` owns one logger resolved at construction. It injects that logger
into every request `Context`; built-in middleware reads the same logger unless
an explicit logger is supplied for standalone use. `logging.DefaultIfNil` is
the single compatibility fallback for applications that omit a logger.

`UseStandardMiddleware` installs built-ins in a documented order:

1. Request ID
2. Access log
3. Panic recovery
4. Security headers
5. Route handler

Recovery is inside access logging so a panic becomes a 500 response that is
included in the access log. Metrics, tracing, authentication, and application
middleware remain explicit because their relative wrapping order is a policy
decision. `AddMiddleware` returns an error after handler initialization;
fluent `Use` remains the concise panic-on-programmer-error form.

Prefer `NewWithConfig` when configuration is dynamic; it returns validation
errors. `New` remains a concise convenience constructor and panics only when
static programmer configuration is invalid. Prefer checked `Handle` and
`AddMiddleware` in dynamic/plugin-driven setup; route convenience methods and
`Use` are intended for static application composition. Wrap operational errors
with `%w` and include the operation and component in the message. Keep client
error responses generic; diagnostics belong in structured logs with request
context and request ID.
