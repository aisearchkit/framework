package runtimecfg

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestNormalizeDefaults(t *testing.T) {
	got, err := (Config{}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Runtime.Name != "aisearchkit" || got.Runtime.Environment != Production || got.Runtime.ShutdownTimeout != 10*time.Second || got.HTTP.Transport != HTTPAuto {
		t.Fatalf("unexpected defaults: %+v", got)
	}
}

func TestAutoTransportUsesCurrentlyQualifiedBackend(t *testing.T) {
	server, backend, err := (Config{}).NewHTTPComponents()
	if err != nil {
		t.Fatal(err)
	}
	if server == nil {
		t.Fatal("expected HTTP server")
	}
	// Reactor is still below the CI performance acceptance thresholds, so
	// automatic selection must retain the faster, qualified Standard path.
	if backend.Name() != "standard" {
		t.Fatalf("auto selected %q, want currently qualified standard backend", backend.Name())
	}
}

func TestDebugAndExplicitLevelPrecedence(t *testing.T) {
	got, err := (Config{Runtime: RuntimeConfig{Debug: true}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Runtime.Environment != Development || got.Logging.Level != slog.LevelDebug {
		t.Fatalf("debug defaults: %+v", got)
	}
	got, err = (Config{Runtime: RuntimeConfig{Debug: true}, Logging: LoggingConfig{Level: slog.LevelInfo, LevelSet: true}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Logging.Level != slog.LevelInfo {
		t.Fatalf("explicit level lost: %+v", got.Logging)
	}
}

func TestPprofDefaultsToLoopbackAndRejectsPublicBind(t *testing.T) {
	got, err := (Config{Diagnostics: DiagnosticsConfig{PprofEnabled: true}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if got.Diagnostics.PprofAddress != "127.0.0.1:6060" {
		t.Fatalf("address=%q", got.Diagnostics.PprofAddress)
	}
	if _, err := (Config{Diagnostics: DiagnosticsConfig{PprofEnabled: true, PprofAddress: ":6060"}}).Normalize(); err == nil {
		t.Fatal("expected public pprof bind to be rejected")
	}
}

func TestNormalizeRejectsUnknownTransport(t *testing.T) {
	if _, err := (Config{HTTP: HTTPConfig{Transport: "fast"}}).Normalize(); err == nil {
		t.Fatal("expected invalid transport error")
	}
}

func TestNewLoggerUsesNormalizedDebugLevel(t *testing.T) {
	var output bytes.Buffer
	logger, err := (Config{Runtime: RuntimeConfig{Debug: true}}).NewLogger(&output)
	if err != nil {
		t.Fatal(err)
	}
	logger.Debug("debug visible")
	if !strings.Contains(output.String(), "debug visible") {
		t.Fatalf("debug record was filtered: %q", output.String())
	}
}

func TestNewHTTPComponentsMapsRuntimeConfiguration(t *testing.T) {
	cfg := Config{
		Runtime: RuntimeConfig{Name: "test-api"},
		HTTP: HTTPConfig{
			Transport: HTTPReactor, ReadTimeout: time.Second,
			WriteTimeout: 2 * time.Second, IdleTimeout: 3 * time.Second,
			MaxRequestBodySize: 4096,
		},
	}
	server, backend, err := cfg.NewHTTPComponents()
	if err != nil {
		t.Fatal(err)
	}
	if server.Name != "test-api" || server.ReadTimeout != time.Second ||
		server.WriteTimeout != 2*time.Second || server.IdleTimeout != 3*time.Second ||
		server.MaxRequestBodySize != 4096 {
		t.Fatalf("server settings were not applied: %+v", server)
	}
	if backend.Name() != "reactor" {
		t.Fatalf("transport=%q, want reactor", backend.Name())
	}
}

func TestNormalizeRejectsNegativeHTTPSettings(t *testing.T) {
	if _, err := (Config{HTTP: HTTPConfig{ReadTimeout: -time.Second}}).Normalize(); err == nil {
		t.Fatal("expected negative timeout to be rejected")
	}
}

func TestParseLogLevel(t *testing.T) {
	for input, want := range map[string]slog.Level{
		"debug": slog.LevelDebug, "INFO": slog.LevelInfo,
		"warn": slog.LevelWarn, "warning": slog.LevelWarn, "error": slog.LevelError,
	} {
		got, err := ParseLogLevel(input)
		if err != nil || got != want {
			t.Fatalf("ParseLogLevel(%q)=(%v,%v), want %v", input, got, err, want)
		}
	}
	if _, err := ParseLogLevel("verbose"); err == nil {
		t.Fatal("expected invalid level error")
	}
}
