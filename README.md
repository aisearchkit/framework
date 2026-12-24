# AISearchKit Framework

A modular, high-performance Go framework for building network services and backend applications. It provides a fast HTTP server, authentication and authorization primitives, extensible plugins, composable pipelines, observability integrations, lifecycle management, and pluggable storage interfaces.

The project emphasizes explicit resource management, predictable concurrency, small focused packages, and independently testable components. It uses Go's standard `encoding/json` package and avoids runtime patching and runtime-specific implementation tricks. Storage is defined through interfaces rather than being tied to a particular embedded database.

## Requirements

- Go 1.27.0 or newer (the project toolchain is pinned to Go 1.27.4)

## Features

- **HTTP:** fasthttp-based server, routing, middleware, request context, recovery, and request IDs.
- **Authentication:** password hashing, signed bearer tokens, login service, and authorization policies.
- **Plugins:** compile-time registration, runtime registry, and isolated WebAssembly extensions.
- **Pipelines:** context-aware sequential, bounded parallel, and DAG execution.
- **Observability:** structured logging, Prometheus metrics exposition, and OpenTelemetry tracing.
- **Storage:** backend-neutral KV interfaces, TTL memory storage, and atomic file storage.
- **Lifecycle:** dependency-aware startup, rollback, and reverse-order shutdown.

## Project status

Early development. Public APIs are not yet considered stable. Interfaces and behavior may change before the first stable release. The project prioritizes correctness, security, resource bounds, and reproducible performance measurements.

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
| `httpx` | HTTP server, routing, middleware, and request context |
| `auth` | Password hashing, bearer tokens, login service, and authorization policies |
| `plugin` | Compile-time catalog, runtime registry, and WebAssembly runtime |
| `pipeline` | Context-aware sequential, bounded parallel, and DAG execution |
| `logging` | Structured logger setup and request-scoped fields |
| `metrics` | Low-overhead counters, gauges, histograms, and Prometheus exposition |
| `tracing` | OpenTelemetry HTTP middleware and propagation |
| `storage` | KV interfaces, TTL memory store, and atomic file store |
| `lifecycle` | Dependency-aware component startup and reverse-order shutdown |

## Installation

```sh
go get github.com/aisearchkit/framework
```

## Development

```sh
git clone https://github.com/aisearchkit/framework.git
cd framework
make test
make race
make vet
make bench
```

Run the complete checks before submitting a change:

```sh
go test ./...
go test -race ./...
go vet ./...
go build ./...
go mod verify

# Or run the complete local verification sequence.
make check
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution requirements, [engineering verification contracts](docs/engineering/verification-contracts.md), [architecture and runtime configuration](docs/architecture/README.md), and [performance methodology](docs/performance.md).

## Performance

Performance claims should be supported by reproducible benchmarks. Compare throughput, p50/p99 latency, allocations per operation, and retained heap under the same Go version, hardware, payload, and concurrency. Prefer predictable resource usage over isolated peak numbers. See [docs/performance.md](docs/performance.md).

## Security

Please do not report security vulnerabilities in public issues. Follow [SECURITY.md](SECURITY.md) for private reporting instructions.

## License

This project is licensed under the [MIT License](LICENSE).
