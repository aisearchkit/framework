// Package runtimecfg defines application-level configuration. It deliberately
// does not parse command-line flags or mutate process-wide defaults.
package runtimecfg

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/aisearchkit/framework/logging"
	"github.com/valyala/fasthttp"
)

type Environment string

const (
	Development Environment = "development"
	Production  Environment = "production"
	Test        Environment = "test"
)

// HTTPTransport selects the network lifecycle backend used by httpx.
type HTTPTransport string

const (
	HTTPAuto     HTTPTransport = "auto"
	HTTPStandard HTTPTransport = "standard"
	HTTPReactor  HTTPTransport = "reactor"
)

type Config struct {
	Runtime       RuntimeConfig
	Logging       LoggingConfig
	HTTP          HTTPConfig
	Observability ObservabilityConfig
	Diagnostics   DiagnosticsConfig
}

type RuntimeConfig struct {
	Name            string
	Environment     Environment
	Debug           bool
	ShutdownTimeout time.Duration
}

type LoggingConfig struct {
	Level     slog.Level
	LevelSet  bool // distinguishes an explicit info level from the zero-value default
	JSON      bool
	AddSource bool
}

type HTTPConfig struct {
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	MaxRequestBodySize int
	Transport          HTTPTransport
}

type ObservabilityConfig struct {
	Metrics bool
	Tracing bool
}

type DiagnosticsConfig struct {
	PprofEnabled bool
	PprofAddress string
}

// ParseLogLevel converts the conventional CLI values into slog levels.
// Flag parsing remains the executable's responsibility.
func ParseLogLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("runtimecfg: invalid log level %q (want debug, info, warn, or error)", value)
	}
}

// Normalize applies deterministic defaults and validates cross-field rules.
// Explicit logging configuration always takes precedence over Debug.
func (c Config) Normalize() (Config, error) {
	if c.Runtime.Name == "" {
		c.Runtime.Name = "aisearchkit"
	}
	if c.Runtime.Environment == "" {
		c.Runtime.Environment = Production
	}
	if c.Runtime.Debug {
		c.Runtime.Environment = Development
		if !c.Logging.LevelSet {
			c.Logging.Level = slog.LevelDebug
		}
	}
	if c.Runtime.Environment != Development && c.Runtime.Environment != Production && c.Runtime.Environment != Test {
		return Config{}, fmt.Errorf("runtimecfg: unsupported environment %q", c.Runtime.Environment)
	}
	if c.Runtime.ShutdownTimeout == 0 {
		c.Runtime.ShutdownTimeout = 10 * time.Second
	}
	if c.Runtime.ShutdownTimeout < 0 {
		return Config{}, errors.New("runtimecfg: shutdown timeout cannot be negative")
	}
	if c.HTTP.Transport == "" {
		c.HTTP.Transport = HTTPAuto
	}
	if c.HTTP.Transport != HTTPAuto && c.HTTP.Transport != HTTPStandard && c.HTTP.Transport != HTTPReactor {
		return Config{}, fmt.Errorf("runtimecfg: unsupported HTTP transport %q", c.HTTP.Transport)
	}
	if c.HTTP.ReadTimeout < 0 || c.HTTP.WriteTimeout < 0 || c.HTTP.IdleTimeout < 0 || c.HTTP.MaxRequestBodySize < 0 {
		return Config{}, errors.New("runtimecfg: HTTP timeouts and maximum body size cannot be negative")
	}
	if c.Diagnostics.PprofEnabled && c.Diagnostics.PprofAddress == "" {
		c.Diagnostics.PprofAddress = "127.0.0.1:6060"
	}
	if c.Diagnostics.PprofEnabled && !isLoopbackAddress(c.Diagnostics.PprofAddress) {
		return Config{}, errors.New("runtimecfg: pprof must bind to loopback; expose it through an explicitly protected listener")
	}
	return c, nil
}

func (c Config) NewLogger(w io.Writer) (*slog.Logger, error) {
	normalized, err := c.Normalize()
	if err != nil {
		return nil, err
	}
	return logging.New(w, logging.Config{Level: normalized.Logging.Level, JSON: normalized.Logging.JSON, AddSource: normalized.Logging.AddSource}), nil
}

// NewHTTPComponents creates the fasthttp server and selected network transport.
// It is the composition boundary between runtime-wide settings and httpx.
func (c Config) NewHTTPComponents() (*fasthttp.Server, transport.Transport, error) {
	normalized, err := c.Normalize()
	if err != nil {
		return nil, nil, err
	}
	server := &fasthttp.Server{
		Name:               normalized.Runtime.Name,
		ReadTimeout:        normalized.HTTP.ReadTimeout,
		WriteTimeout:       normalized.HTTP.WriteTimeout,
		IdleTimeout:        normalized.HTTP.IdleTimeout,
		MaxRequestBodySize: normalized.HTTP.MaxRequestBodySize,
	}
	var backend transport.Transport
	switch normalized.HTTP.Transport {
	case HTTPAuto:
		backend = transport.NewAuto()
	case HTTPStandard:
		backend = transport.Standard{}
	case HTTPReactor:
		backend = transport.NewReactor()
	default:
		return nil, nil, fmt.Errorf("runtimecfg: unsupported HTTP transport %q", normalized.HTTP.Transport)
	}
	return server, backend, nil
}

func isLoopbackAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
