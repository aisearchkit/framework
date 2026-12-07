package transport_test

import (
	"context"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

func BenchmarkHTTPUpload(b *testing.B) {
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

	for _, size := range []int{64 << 10, 1 << 20} {
		payload := make([]byte, size)
		for _, backend := range backends {
			b.Run(backend.name+"/buffered_"+benchmarkSize(size), func(b *testing.B) {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					b.Fatal(err)
				}
				server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
					ctx.SetStatusCode(fasthttp.StatusNoContent)
				}}
				selected := backend.new()
				serveErr := make(chan error, 1)
				go func() { serveErr <- selected.Serve(server, listener) }()
				client := &fasthttp.Client{MaxConnsPerHost: 128, MaxIdleConnDuration: 30 * time.Second}
				request := fasthttp.AcquireRequest()
				response := fasthttp.AcquireResponse()
				request.SetRequestURI("http://" + listener.Addr().String() + "/upload")
				request.Header.SetMethod(fasthttp.MethodPost)
				request.SetBody(payload)
				b.Cleanup(func() {
					fasthttp.ReleaseRequest(request)
					fasthttp.ReleaseResponse(response)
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
				if err := client.DoTimeout(request, response, 10*time.Second); err != nil {
					b.Fatalf("warmup upload: %v", err)
				}
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					response.Reset()
					if err := client.DoTimeout(request, response, 10*time.Second); err != nil {
						b.Fatalf("upload %d: %v", i, err)
					}
				}
				b.StopTimer()
			})
		}
	}

	streamPayload := make([]byte, 1<<20)
	// A streaming request body must use the standard connection path, even when
	// the caller selected Reactor. This benchmark records that fallback path.
	for _, backend := range backends {
		name := backend.name
		if name == "reactor" {
			name = "reactor_fallback_standard"
		}
		b.Run(name+"/streaming_1MiB", func(b *testing.B) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			server := &fasthttp.Server{
				StreamRequestBody: true,
				Handler: func(ctx *fasthttp.RequestCtx) {
					if _, err := io.Copy(io.Discard, ctx.RequestBodyStream()); err != nil {
						ctx.SetStatusCode(fasthttp.StatusBadRequest)
						return
					}
					ctx.SetStatusCode(fasthttp.StatusNoContent)
				},
			}
			selected := backend.new()
			serveErr := make(chan error, 1)
			go func() { serveErr <- selected.Serve(server, listener) }()
			client := &fasthttp.Client{MaxConnsPerHost: 128, MaxIdleConnDuration: 30 * time.Second}
			request := fasthttp.AcquireRequest()
			response := fasthttp.AcquireResponse()
			request.SetRequestURI("http://" + listener.Addr().String() + "/upload")
			request.Header.SetMethod(fasthttp.MethodPost)
			request.SetBody(streamPayload)
			b.Cleanup(func() {
				fasthttp.ReleaseRequest(request)
				fasthttp.ReleaseResponse(response)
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
			if err := client.DoTimeout(request, response, 10*time.Second); err != nil {
				b.Fatalf("warmup streaming upload: %v", err)
			}
			b.SetBytes(int64(len(streamPayload)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				response.Reset()
				if err := client.DoTimeout(request, response, 10*time.Second); err != nil {
					b.Fatalf("streaming upload %d: %v", i, err)
				}
			}
			b.StopTimer()
		})
	}
}

func benchmarkSize(size int) string {
	if size >= 1<<20 {
		return "1MiB"
	}
	return "64KiB"
}
