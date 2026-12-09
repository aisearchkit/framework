# Runtime configuration

The runtimecfg package is the application composition layer's configuration
contract. It is separate from package-specific options and never reads process
arguments or environment variables, or mutates slog.Default().

Example:

    cfg := runtimecfg.Config{
        Runtime: runtimecfg.RuntimeConfig{Name: "api", Debug: debugFlag},
        Logging: runtimecfg.LoggingConfig{
            Level: slog.LevelInfo, LevelSet: logLevelWasExplicit, JSON: production,
        },
        HTTP: runtimecfg.HTTPConfig{Transport: "auto"},
    }
    logger, err := cfg.NewLogger(os.Stderr)
    if err != nil { return err }
    server, transport, err := cfg.NewHTTPComponents()
    if err != nil { return err }
    app := httpx.New(httpx.Config{
        Logger: logger, Server: server, Transport: transport,
    })

Debug selects the development environment and defaults logging to debug.
Logging.LevelSet distinguishes an explicit info override from the zero value;
explicit levels always win. The framework does not register -debug or -log
flags. Executables own parsing and map their flags into this config; runtimecfg.ParseLogLevel handles the conventional level names without owning flag registration.

Normalization applies stable defaults: service name aisearchkit, production
environment, ten-second shutdown timeout, and automatic HTTP transport selection.
Auto currently selects Standard because the native Reactor has not yet met the
CI throughput and p95/p99 acceptance thresholds. Set `HTTP.Transport` to
`reactor` to opt in to the experimental native Linux backend. Non-Linux systems
continue to use Standard fallback. Automatic selection will only promote a
backend after it is implemented, supported on the current platform, and passes
the same isolated performance acceptance suite; kernel feature detection alone
is not treated as proof that a backend is faster.
Invalid environments, transports, negative timeouts, and negative body limits are rejected. The HTTP composition helper maps runtime settings into a fasthttp server and selects the requested transport. Supported values are `auto`, `standard`, and `reactor`; `auto` never selects an experimental backend solely because the operating system exposes its syscalls. On Linux Reactor, `FRAMEWORK_EPOLL_IO_URING=auto|on|off` controls the optional batched response-write engine: `auto` (default) detects runtime availability and falls back to epoll writes, `on` requires io_uring and fails startup when unavailable, and `off` forces the epoll write path.

pprof is disabled by default. When enabled without an address, it binds to
127.0.0.1:6060. Explicit non-loopback addresses are rejected; remote access
must be provided by an application-owned, authenticated/protected listener.

The configuration groups are intentionally data-only. They do not cause
metrics, tracing, pprof, HTTP middleware, or listeners to start. The executable
maps enabled features into their package-specific constructors at startup.


The HTTP app resolves the configured logger once and injects it into request
contexts. Built-in middleware can be installed as a coherent preset:

    app.UseStandardMiddleware(httpx.MiddlewareOptions{
        RequestID: true, AccessLog: true, Recovery: true, SecureHeaders: true,
    })

The preset order is Request ID, access log, recovery, and security headers.
Add metrics, tracing, authentication, and application middleware explicitly so
the application controls their order. See the developer-experience guide for
constructor and error-handling conventions.
