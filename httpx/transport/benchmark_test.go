package transport_test

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/aisearchkit/framework/httpx"
	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

// BenchmarkHTTPTransport exercises the complete client -> TCP -> transport ->
// fasthttp -> handler -> TCP -> client path. It intentionally complements the
// in-process handler microbenchmarks in package httpx.
func BenchmarkHTTPTransport(b *testing.B) {
	backends := []struct {
		name string
		new  func() transport.Transport
	}{
		{name: "standard", new: func() transport.Transport { return transport.Standard{} }},
	}
	if runtime.GOOS != "windows" {
		backends = append(backends, struct {
			name string
			new  func() transport.Transport
		}{name: "reactor", new: func() transport.Transport { return transport.NewReactor() }})
	}

	handlers := []struct {
		name string
		new  func() fasthttp.RequestHandler
	}{
		{
			name: "bare_204",
			new: func() fasthttp.RequestHandler {
				return func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }
			},
		},
		{
			name: "response_64KiB",
			new: func() fasthttp.RequestHandler {
				body := make([]byte, 64<<10)
				return func(ctx *fasthttp.RequestCtx) { ctx.Response.SetBodyRaw(body) }
			},
		},
		{
			name: "response_1MiB",
			new: func() fasthttp.RequestHandler {
				body := make([]byte, 1<<20)
				return func(ctx *fasthttp.RequestCtx) { ctx.Response.SetBodyRaw(body) }
			},
		},
		{
			name: "framework_static_204",
			new: func() fasthttp.RequestHandler {
				app := httpx.New()
				app.GET("/health", func(ctx *httpx.Context) error { return ctx.NoContent(fasthttp.StatusNoContent) })
				return app.Handler()
			},
		},
		{
			name: "framework_json",
			new: func() fasthttp.RequestHandler {
				app := httpx.New()
				app.GET("/health", func(ctx *httpx.Context) error {
					return ctx.JSON(fasthttp.StatusOK, struct {
						Status string `json:"status"`
					}{Status: "ok"})
				})
				return app.Handler()
			},
		},
	}

	for _, backend := range backends {
		for _, handler := range handlers {
			b.Run(backend.name+"/"+handler.name, func(b *testing.B) {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					b.Fatal(err)
				}
				server := &fasthttp.Server{Handler: handler.new(), Name: "framework-benchmark"}
				selected := backend.new()
				serveErr := make(chan error, 1)
				go func() { serveErr <- selected.Serve(server, listener) }()

				client := &fasthttp.Client{
					MaxConnsPerHost:     1024,
					MaxIdleConnDuration: 30 * time.Second,
				}
				uri := "http://" + listener.Addr().String() + "/health"
				b.Cleanup(func() {
					client.CloseIdleConnections()
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if err := selected.Shutdown(ctx, server); err != nil {
						b.Errorf("shutdown %s: %v", backend.name, err)
					}
					select {
					case err := <-serveErr:
						if err != nil {
							b.Errorf("serve %s: %v", backend.name, err)
						}
					case <-ctx.Done():
						b.Errorf("serve %s did not stop: %v", backend.name, ctx.Err())
					}
				})

				request := fasthttp.AcquireRequest()
				response := fasthttp.AcquireResponse()
				defer fasthttp.ReleaseRequest(request)
				defer fasthttp.ReleaseResponse(response)
				request.SetRequestURI(uri)
				if err := client.DoTimeout(request, response, 5*time.Second); err != nil {
					b.Fatalf("warmup request: %v", err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(len(response.Body())))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					response.Reset()
					if err := client.DoTimeout(request, response, 5*time.Second); err != nil {
						b.Fatalf("request %d: %v", i, err)
					}
				}
				b.StopTimer()
			})
		}
	}
}

// BenchmarkHTTPTransportParallel measures a shared fasthttp client under
// parallel callers; use -cpu and -benchtime to explore contention and scaling.
func BenchmarkHTTPTransportParallel(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("reactor backend is not supported on Windows")
	}
	for _, backend := range []struct {
		name string
		new  func() transport.Transport
	}{
		{name: "standard", new: func() transport.Transport { return transport.Standard{} }},
		{name: "reactor", new: func() transport.Transport { return transport.NewReactor() }},
	} {
		for _, parallelism := range []int{1, 4, 16, 32} {
			parallelism := parallelism
			b.Run(fmt.Sprintf("%s/parallelism_%d", backend.name, parallelism), func(b *testing.B) {
				app := httpx.New()
				app.GET("/health", func(ctx *httpx.Context) error { return ctx.NoContent(204) })
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					b.Fatal(err)
				}
				server := &fasthttp.Server{Handler: app.Handler()}
				selected := backend.new()
				serveErr := make(chan error, 1)
				go func() { serveErr <- selected.Serve(server, listener) }()
				client := &fasthttp.Client{MaxConnsPerHost: 4096, MaxIdleConnDuration: 30 * time.Second}
				uri := "http://" + listener.Addr().String() + "/health"
				b.Cleanup(func() {
					client.CloseIdleConnections()
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if err := selected.Shutdown(ctx, server); err != nil {
						b.Errorf("shutdown: %v", err)
					}
					select {
					case err := <-serveErr:
						if err != nil {
							b.Errorf("serve: %v", err)
						}
					case <-ctx.Done():
						b.Errorf("serve did not stop: %v", ctx.Err())
					}
				})
				b.SetParallelism(parallelism)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					req := fasthttp.AcquireRequest()
					resp := fasthttp.AcquireResponse()
					defer fasthttp.ReleaseRequest(req)
					defer fasthttp.ReleaseResponse(resp)
					req.SetRequestURI(uri)
					for pb.Next() {
						resp.Reset()
						if err := client.DoTimeout(req, resp, 5*time.Second); err != nil {
							b.Errorf("request failed: %v", err)
							return
						}
					}
				})
				b.StopTimer()
			})
		}
	}
}
