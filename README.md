# AISearchKit Framework

A modular, performance-oriented Go application framework. The project takes inspiration from the breadth of [INFINI Framework](https://github.com/infinilabs/framework), the network engineering practices of the Go ecosystem, and the low-allocation HTTP approach of [fasthttp](https://github.com/valyala/fasthttp). Its architecture and implementation are independently designed.

> The framework deliberately avoids runtime patching, `sonic`, and embedded database engines such as Badger. Core JSON handling uses Go's standard `encoding/json` package. Storage is expressed through small interfaces so applications can choose memory, files, SQLite, Redis, or another backend.

## Requirements

- Go 1.26 or newer

## Design goals

- Explicit lifecycle and small, independently usable packages.
- A fasthttp-based HTTP server with a compact router and middleware chain.
- Security primitives that are secure by default and replaceable by applications.
- Compile-time plugin registration plus runtime registration and isolated WASM extensions.
- Context-aware pipelines with bounded concurrency and deterministic cancellation.
- Structured logging (`log/slog`), Prometheus text metrics, and OpenTelemetry tracing.
- Benchmarks and allocation measurements alongside correctness tests.

## Status

Early development. Public APIs are not yet considered stable. The initial implementation establishes the core contracts and executable examples; advanced features will be added incrementally with tests and benchmarks.

## Quick start

```go
package main

import (
    "log"
    "github.com/aisearchkit/framework/httpx"
)

func main() {
    app := httpx.New()
    app.Use(httpx.Recovery(), httpx.RequestID())
    app.GET("/hello/:name", func(c *httpx.Context) error {
        return c.JSON(200, map[string]string{"hello": c.Param("name")})
    })
    log.Fatal(app.ListenAndServe(":8080"))
}
```

## Packages

| Package | Responsibility |
| --- | --- |
| `httpx` | fasthttp server, immutable routing, middleware, HTTP context |
| `auth` | bcrypt passwords, HS256 JWT bearer tokens, login service, authorization policies |
| `plugin` | compile-time catalog, runtime registry, isolated WASM runtime |
| `pipeline` | context-aware sequential, bounded parallel and DAG execution |
| `logging` | structured logger setup and request-scoped fields |
| `metrics` | low-overhead counters, gauges, histograms and Prometheus exposition |
| `tracing` | OpenTelemetry HTTP middleware and propagation |
| `storage` | KV interfaces, TTL memory store and atomic file store |
| `lifecycle` | dependency-aware component startup and reverse-order shutdown |

## Performance methodology

Performance claims are not made without reproducible benchmarks. Run `go test ./...`, `go test -race ./...`, and `go test -bench=. -benchmem ./...`. Compare throughput, p50/p99 latency, allocations/op, and retained heap under the same Go version, hardware, payload, and concurrency. The framework will favor predictable resource use over isolated peak numbers.

## Documentation

- [Architecture and dependency direction](docs/architecture.md)
- [Authentication and security](docs/security.md)
- [Build-time and runtime plugins](docs/plugins.md)
- [Performance methodology](docs/performance.md)

## Development

```sh
make test
make race
make vet
make bench
```

## License

MIT
