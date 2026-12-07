# Architecture

## Dependency direction

The framework is split into small packages. `httpx` owns the HTTP runtime and does not import auth, metrics, logging, tracing, or plugins. Those packages integrate through the HTTP middleware contract. This prevents optional subsystems from becoming mandatory transitive dependencies of the server.

```text
application
  ├── runtimecfg (application composition and validated runtime defaults)
  ├── httpx (fasthttp server, immutable route table, middleware)
  ├── auth ───────────────┘
  ├── metrics ────────────┘
  ├── tracing ────────────┘
  ├── logging
  ├── pipeline
  ├── plugin (built-in registry + WASM runtime)
  ├── storage (KV contracts, memory and file implementations)
  └── lifecycle
```

## Runtime configuration

The runtimecfg package owns application-level defaults and cross-field
validation. It does not parse flags, read environment variables, mutate
slog.Default(), or start optional services. It builds the configured logger and
maps HTTP settings into a fasthttp server plus a selected transport. Executables
remain responsible for flag parsing and composing optional middleware,
metrics, tracing, and diagnostics. See
[runtime configuration](architecture/runtime-configuration.md).

## HTTP runtime

Routes and middleware are registered during setup. Calling `App.Handler`, `App.Serve`, or `App.ListenAndServe` freezes configuration. The router then reads an immutable, sorted segment table without a per-request router lock. Static routes are checked before parameter routes; parameter matching falls back correctly when a static prefix does not complete a route. `Context` instances are pooled and valid only for the lifetime of the handler call: do not retain a context or its request-owned byte slices after returning.

The HTTP layer uses fasthttp request/response types and handlers and therefore does not promise drop-in `net/http` handler compatibility. Network lifecycle is behind `httpx/transport`: `Standard` delegates to `fasthttp.Server.Serve`; `Reactor` uses CloudWeGo Netpoll `OnRequest` callbacks and an incremental HTTP/1.x connection state machine. It consumes only bytes currently available, parses headers with fasthttp's public request parser and reads bodies through `ContinueReadBody`, invokes the same `fasthttp.RequestHandler`, and writes responses through Netpoll's writer. Idle keep-alive connections therefore do not retain a blocked `ServeConn` goroutine. Standard remains the default. TLS listeners, streaming request bodies, and server features requiring fasthttp's private connection loop use Standard fallback; RequestCtx hijacking and timeout-context behavior are not supported by native Reactor. See [HTTP transport decision 0001](decisions/0001-http-transport.md) and [performance measurements](performance.md).

## Extensibility

Compile-time plugins register factories with `plugin.RegisterBuiltin` (normally from generated code or an explicitly imported package). `plugin.Manager.LoadBuiltins` starts those factories. Applications can also register Go plugin implementations at runtime. For code loaded after process startup, `plugin.WASMRuntime` executes WASM modules in a memory-limited wazero runtime with no implicit host imports.

## Storage

`storage.KV` is the boundary, not a database choice. `Memory` is process-local and `FileStore` stores individual records as atomic files and exposes an explicit `PurgeExpired` scan for cold expired records and abandoned temporary files. The project intentionally does not embed Badger or another LSM engine. Applications can implement the interface for SQLite, Redis, PostgreSQL, or a managed service.

## Lifecycle

`lifecycle.Manager` starts components in deterministic dependency order and stops them in reverse order. If startup fails, already-started components are rolled back. Failed shutdowns remain tracked so a caller can retry.

## Observability

`logging` uses the standard `log/slog` API. `metrics` provides low-overhead in-process instruments and a Prometheus text endpoint. `tracing` uses the OpenTelemetry API; applications install and configure their own SDK provider and exporter, then optionally pass a propagator to the middleware. No exporter or SDK implementation is forced into the framework.
