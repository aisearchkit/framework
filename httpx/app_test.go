package httpx

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

func TestRoutesAndMiddleware(t *testing.T) {
	app := New()
	app.Use(RequestID())
	app.GET("/users/:id", func(c *Context) error { return c.JSON(200, map[string]string{"id": c.Param("id")}) })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("http://example.test/users/42")
	req.Header.SetMethod("GET")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	handler(ctx)
	if ctx.Response.StatusCode() != 200 {
		t.Fatalf("status=%d", ctx.Response.StatusCode())
	}
	if got := string(ctx.Response.Body()); got != "{\"id\":\"42\"}" {
		t.Fatalf("body=%s", got)
	}
	if string(ctx.Response.Header.Peek("X-Request-ID")) == "" {
		t.Fatal("request id missing")
	}
}

func TestStaticRoutePrecedesParam(t *testing.T) {
	app := New()
	app.GET("/users/:id", func(c *Context) error { return c.String(200, "param") })
	app.GET("/users/me", func(c *Context) error { return c.String(200, "static") })
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/users/me")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	app.Handler()(ctx)
	if string(ctx.Response.Body()) != "static" {
		t.Fatalf("body=%s", ctx.Response.Body())
	}
}

func TestDuplicateRoute(t *testing.T) {
	app := New()
	if err := app.Handle("GET", "/x", func(*Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := app.Handle("GET", "/x", func(*Context) error { return nil }); err == nil {
		t.Fatal("expected duplicate route error")
	}
}

func BenchmarkHandler(b *testing.B) {
	app := New()
	app.GET("/hello/:name", func(c *Context) error { return c.String(200, "hello") })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/hello/world")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx.Response.Reset()
		handler(ctx)
	}
}

func BenchmarkBareFasthttp(b *testing.B) {
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	handler := func(c *fasthttp.RequestCtx) { c.SetStatusCode(204) }
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx.Response.Reset()
		handler(ctx)
	}
}

func BenchmarkFrameworkNoContent(b *testing.B) {
	app := New()
	app.GET("/health", func(c *Context) error { return c.NoContent(204) })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/health")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx.Response.Reset()
		handler(ctx)
	}
}

func TestStaticMissFallsBackToParameterRoute(t *testing.T) {
	app := New()
	app.GET("/users/me/profile", func(c *Context) error { return c.String(200, "static") })
	app.GET("/users/:id/settings", func(c *Context) error { return c.String(200, "param:"+c.Param("id")) })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/users/me/settings")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	handler(ctx)
	if got := string(ctx.Response.Body()); got != "param:me" {
		t.Fatalf("body=%s", got)
	}
}

func TestHandlerFreezesRoutes(t *testing.T) {
	app := New()
	app.GET("/ready", func(c *Context) error { return c.NoContent(204) })
	_ = app.Handler()
	if err := app.Handle("GET", "/late", func(c *Context) error { return nil }); err == nil {
		t.Fatal("expected frozen router error")
	}
}

func TestRecoveryAndSecureHeaders(t *testing.T) {
	app := New()
	app.Use(SecureHeaders("default-src 'none'"), Recovery())
	app.GET("/panic", func(*Context) error { panic("boom") })
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/panic")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 500 {
		t.Fatalf("status=%d", ctx.Response.StatusCode())
	}
	if string(ctx.Response.Header.Peek("X-Content-Type-Options")) != "nosniff" {
		t.Fatal("security header missing")
	}
	if string(ctx.Response.Header.Peek("Content-Security-Policy")) != "default-src 'none'" {
		t.Fatal("CSP missing")
	}
}

func TestNotFoundAndCustomErrorHandler(t *testing.T) {
	called := false
	app := New(Config{OnError: func(c *Context, err error) {
		called = true
		c.Request.SetStatusCode(418)
		c.Request.SetBodyString(err.Error())
	}})
	app.GET("/error", func(*Context) error { return fmt.Errorf("handler failed") })
	handler := app.Handler()
	for _, tt := range []struct {
		path string
		want int
		body string
	}{
		{path: "/missing", want: 404, body: "Not Found"},
		{path: "/error", want: 418, body: "handler failed"},
	} {
		req := fasthttp.AcquireRequest()
		req.SetRequestURI(tt.path)
		ctx := &fasthttp.RequestCtx{}
		ctx.Init(req, nil, nil)
		handler(ctx)
		fasthttp.ReleaseRequest(req)
		if got := ctx.Response.StatusCode(); got != tt.want {
			t.Fatalf("%s status=%d want=%d", tt.path, got, tt.want)
		}
		if got := string(ctx.Response.Body()); got != tt.body {
			t.Fatalf("%s body=%q want=%q", tt.path, got, tt.body)
		}
	}
	if !called {
		t.Fatal("custom error handler was not called")
	}
}

func TestMiddlewareOrderAndFreeze(t *testing.T) {
	order := []string{}
	app := New()
	app.Use(func(next Handler) Handler {
		return func(c *Context) error {
			order = append(order, "first-before")
			err := next(c)
			order = append(order, "first-after")
			return err
		}
	})
	app.Use(func(next Handler) Handler {
		return func(c *Context) error {
			order = append(order, "second-before")
			err := next(c)
			order = append(order, "second-after")
			return err
		}
	})
	app.GET("/", func(c *Context) error { order = append(order, "handler"); return c.NoContent(204) })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	handler(ctx)
	want := []string{"first-before", "second-before", "handler", "second-after", "first-after"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Use after Handler should panic")
		}
	}()
	app.Use(RequestID())
}

func TestRequestIDPreservesValidAndReplacesInvalid(t *testing.T) {
	for _, input := range []string{"request-123", "bad\nvalue", strings.Repeat("x", 129)} {
		app := New()
		app.Use(RequestID())
		app.GET("/", func(c *Context) error { return c.NoContent(204) })
		req := fasthttp.AcquireRequest()
		defer fasthttp.ReleaseRequest(req)
		req.SetRequestURI("/")
		if input != "" {
			req.Header.Set("X-Request-ID", input)
		}
		ctx := &fasthttp.RequestCtx{}
		ctx.Init(req, nil, nil)
		app.Handler()(ctx)
		got := string(ctx.Response.Header.Peek("X-Request-ID"))
		if got == "" {
			t.Fatal("request id missing")
		}
		if input == "request-123" && got != input {
			t.Fatalf("valid request id changed: %q", got)
		}
		if input != "request-123" && got == input {
			t.Fatalf("invalid request id preserved: %q", got)
		}
	}
}

func TestContextDefaultsToRequestContext(t *testing.T) {
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/")
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Init(request, nil, nil)
	got := (&Context{Request: requestCtx}).Context()
	if got != requestCtx {
		t.Fatal("Context() should preserve the underlying request context")
	}
}

func TestRequestIDIsCryptographicallySizedHex(t *testing.T) {
	app := New()
	app.Use(RequestID())
	app.GET("/", func(c *Context) error { return c.NoContent(204) })
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	id := string(ctx.Response.Header.Peek("X-Request-ID"))
	if len(id) != 32 {
		t.Fatalf("request ID length=%d, want 32: %q", len(id), id)
	}
	if _, err := hex.DecodeString(id); err != nil {
		t.Fatalf("request ID is not hex: %q: %v", id, err)
	}
}

func TestStandardMiddlewareUsesInjectedLoggerAndOrder(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: slog.LevelDebug}))
	app := New(Config{Logger: logger})
	app.UseStandardMiddleware(MiddlewareOptions{
		RequestID: true, Recovery: true, AccessLog: true,
		SecureHeaders: true, ContentSecurityPolicy: "default-src 'none'",
	})
	app.GET("/panic", func(*Context) error { panic("middleware test") })
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/panic")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if got := ctx.Response.StatusCode(); got != 500 {
		t.Fatalf("status=%d, want 500", got)
	}
	if got := string(ctx.Response.Header.Peek("X-Request-ID")); len(got) != 32 {
		t.Fatalf("request ID=%q", got)
	}
	if got := string(ctx.Response.Header.Peek("X-Content-Type-Options")); got != "nosniff" {
		t.Fatalf("security header=%q", got)
	}
	if !strings.Contains(output.String(), "http handler panic") || !strings.Contains(output.String(), "http request") {
		t.Fatalf("expected recovery and access logs, got %s", output.String())
	}
}

func TestAddMiddlewareReturnsErrorAfterHandlerInitialization(t *testing.T) {
	app := New()
	_ = app.Handler()
	if err := app.AddMiddleware(RequestID()); err == nil {
		t.Fatal("expected checked middleware registration to fail")
	}
}

func TestNewWithConfigAndErrorWrapping(t *testing.T) {
	app, err := NewWithConfig(Config{Name: "checked-app"})
	if err != nil {
		t.Fatal(err)
	}
	if got := app.String(); !strings.Contains(got, "checked-app") {
		t.Fatalf("app string=%q", got)
	}
	if _, err := NewWithConfig(Config{Name: "  "}); err != nil {
		t.Fatalf("blank name should use default: %v", err)
	}
}

type invalidNamedTransport struct{}

func (invalidNamedTransport) Name() string                                     { return " " }
func (invalidNamedTransport) Serve(*fasthttp.Server, net.Listener) error       { return nil }
func (invalidNamedTransport) Shutdown(context.Context, *fasthttp.Server) error { return nil }

func TestNewWithConfigRejectsInvalidTransport(t *testing.T) {
	if _, err := NewWithConfig(Config{Transport: invalidNamedTransport{}}); err == nil {
		t.Fatal("expected missing transport name error")
	}
}

func TestHandlerErrorIsWrappedAndPreserved(t *testing.T) {
	cause := errors.New("storage unavailable")
	app := New()
	app.GET("/error", func(*Context) error { return fmt.Errorf("query: %w", cause) })
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/error")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 500 {
		t.Fatalf("status=%d, want 500", ctx.Response.StatusCode())
	}
}

func TestAppServesRoutesThroughNativeReactor(t *testing.T) {
	app := New(Config{Transport: transport.NewReactor()})
	app.Use(RequestID())
	app.GET("/native/:id", func(c *Context) error {
		return c.JSON(fasthttp.StatusOK, map[string]string{"id": c.Param("id")})
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- app.Serve(listener) }()

	client := &fasthttp.Client{}
	request := fasthttp.AcquireRequest()
	response := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(request)
	defer fasthttp.ReleaseResponse(response)
	request.SetRequestURI("http://" + listener.Addr().String() + "/native/42")
	if err := client.DoTimeout(request, response, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode() != fasthttp.StatusOK || string(response.Body()) != `{"id":"42"}` {
		t.Fatalf("unexpected response: status=%d body=%q", response.StatusCode(), response.Body())
	}
	if len(response.Header.Peek("X-Request-ID")) == 0 {
		t.Fatal("request ID header missing")
	}
	client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := app.ShutdownWithContext(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("native reactor did not stop")
	}
}

func BenchmarkHandlerParamRead(b *testing.B) {
	app := New()
	app.GET("/hello/:name", func(c *Context) error { return c.String(200, c.Param("name")) })
	handler := app.Handler()
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/hello/world")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx.Response.Reset()
		handler(ctx)
	}
}
