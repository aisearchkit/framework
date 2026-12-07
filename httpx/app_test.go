package httpx

import (
	"testing"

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
