package transport_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/valyala/fasthttp"
)

const lifecycleTimeout = 10 * time.Second

type lifecycleBackend struct {
	name string
	new  func() transport.Transport
}

func lifecycleBackends() []lifecycleBackend {
	backends := []lifecycleBackend{{name: "standard", new: func() transport.Transport { return transport.Standard{} }}}
	if runtime.GOOS != "windows" {
		backends = append(backends, lifecycleBackend{name: "reactor", new: func() transport.Transport { return transport.NewReactor() }})
	}
	return backends
}

func startLifecycleServer(t *testing.T, backend lifecycleBackend, handler fasthttp.RequestHandler) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: handler, Name: "lifecycle-stress"}
	selected := backend.new()
	serveErr := make(chan error, 1)
	go func() { serveErr <- selected.Serve(server, listener) }()
	shutdown := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()
		if err := selected.Shutdown(ctx, server); err != nil {
			t.Errorf("%s shutdown: %v", backend.name, err)
		}
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("%s serve: %v", backend.name, err)
			}
		case <-ctx.Done():
			t.Errorf("%s serve did not stop: %v", backend.name, ctx.Err())
		}
	}
	return listener.Addr().String(), shutdown
}

func writeAndReadNoContent(t *testing.T, conn net.Conn, reader *bufio.Reader) {
	t.Helper()
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	status, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	if !strings.Contains(status, " 204 ") {
		t.Fatalf("unexpected status: %q", status)
	}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read response header: %v", err)
		}
		if line == "\r\n" {
			return
		}
	}
}

func runtimeSnapshot() (goroutines int, heap uint64) {
	var mem runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&mem)
	return runtime.NumGoroutine(), mem.HeapAlloc
}

func TestConnectionLifecycleStress(t *testing.T) {
	for _, backend := range lifecycleBackends() {
		backend := backend
		t.Run(backend.name, func(t *testing.T) {
			t.Run("many_idle_keepalive", func(t *testing.T) {
				const connections = 160
				addr, shutdown := startLifecycleServer(t, backend, func(ctx *fasthttp.RequestCtx) {
					ctx.SetStatusCode(fasthttp.StatusNoContent)
				})
				conns := make([]net.Conn, 0, connections)
				readers := make([]*bufio.Reader, 0, connections)
				defer func() {
					for _, conn := range conns {
						_ = conn.Close()
					}
					shutdown()
				}()
				beforeG, beforeHeap := runtimeSnapshot()
				for i := 0; i < connections; i++ {
					conn, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
					if err != nil {
						t.Fatalf("dial %d: %v", i, err)
					}
					conn.SetDeadline(time.Now().Add(lifecycleTimeout))
					reader := bufio.NewReader(conn)
					writeAndReadNoContent(t, conn, reader)
					conns = append(conns, conn)
					readers = append(readers, reader)
				}
				idleG, idleHeap := runtimeSnapshot()
				t.Logf("idle connections=%d goroutines=%d (+%d), heap=%d (+%d bytes)", connections, idleG, idleG-beforeG, idleHeap, int64(idleHeap)-int64(beforeHeap))
				// Keep every socket idle concurrently, then prove every connection remains reusable.
				for i, conn := range conns {
					if err := conn.SetDeadline(time.Now().Add(lifecycleTimeout)); err != nil {
						t.Fatal(err)
					}
					writeAndReadNoContent(t, conn, readers[i])
				}
			})

			t.Run("connection_churn", func(t *testing.T) {
				addr, shutdown := startLifecycleServer(t, backend, func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(204) })
				defer shutdown()
				const iterations = 600
				for i := 0; i < iterations; i++ {
					conn, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
					if err != nil {
						t.Fatalf("dial %d: %v", i, err)
					}
					conn.SetDeadline(time.Now().Add(lifecycleTimeout))
					writeAndReadNoContent(t, conn, bufio.NewReader(conn))
					if err := conn.Close(); err != nil {
						t.Fatalf("close %d: %v", i, err)
					}
				}
				t.Logf("completed %d create/request/close cycles", iterations)
			})

			t.Run("slow_upload_does_not_block_fast_request", func(t *testing.T) {
				addr, shutdown := startLifecycleServer(t, backend, func(ctx *fasthttp.RequestCtx) {
					if string(ctx.Path()) == "/slow" {
						ctx.SetStatusCode(204)
						return
					}
					ctx.SetStatusCode(204)
				})
				defer shutdown()
				slow, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
				if err != nil {
					t.Fatal(err)
				}
				defer slow.Close()
				slow.SetDeadline(time.Now().Add(lifecycleTimeout))
				if _, err := fmt.Fprintf(slow, "POST /slow HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", 32*1024); err != nil {
					t.Fatal(err)
				}
				go func() {
					chunk := strings.Repeat("x", 1024)
					for i := 0; i < 32; i++ {
						_, _ = io.WriteString(slow, chunk)
						time.Sleep(8 * time.Millisecond)
					}
				}()
				fast, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
				if err != nil {
					t.Fatal(err)
				}
				defer fast.Close()
				fast.SetDeadline(time.Now().Add(2 * time.Second))
				start := time.Now()
				writeAndReadNoContent(t, fast, bufio.NewReader(fast))
				if elapsed := time.Since(start); elapsed > time.Second {
					t.Fatalf("fast request delayed by slow uploader: %s", elapsed)
				}
			})

			t.Run("concurrent_uploads_and_slow_reader", func(t *testing.T) {
				payload := strings.Repeat("u", 256*1024)
				addr, shutdown := startLifecycleServer(t, backend, func(ctx *fasthttp.RequestCtx) {
					if string(ctx.Path()) == "/download" {
						ctx.SetBody(make([]byte, 8<<20))
						return
					}
					ctx.SetStatusCode(204)
				})
				defer shutdown()
				const clients = 24
				var failed atomic.Int32
				var wg sync.WaitGroup
				for i := 0; i < clients; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						conn, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
						if err != nil {
							failed.Add(1)
							return
						}
						defer conn.Close()
						conn.SetDeadline(time.Now().Add(lifecycleTimeout))
						if _, err := fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", len(payload)); err != nil {
							failed.Add(1)
							return
						}
						if _, err := io.WriteString(conn, payload); err != nil {
							failed.Add(1)
							return
						}
						if _, err := bufio.NewReader(conn).ReadString('\n'); err != nil {
							failed.Add(1)
							return
						}
					}()
				}
				wg.Wait()
				if got := failed.Load(); got != 0 {
					t.Fatalf("%d/%d concurrent uploads failed", got, clients)
				}

				// A deliberately slow response consumer must not prevent another client from completing.
				slowReader, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
				if err != nil {
					t.Fatal(err)
				}
				defer slowReader.Close()
				if _, err := io.WriteString(slowReader, "GET /download HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
					t.Fatal(err)
				}
				reader := bufio.NewReader(slowReader)
				if _, err := reader.ReadString('\n'); err != nil {
					t.Fatal(err)
				}
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						t.Fatal(err)
					}
					if line == "\r\n" {
						break
					}
				}
				go func() {
					buf := make([]byte, 16*1024)
					for {
						if _, err := reader.Read(buf); err != nil {
							return
						}
						time.Sleep(2 * time.Millisecond)
					}
				}()
				fast, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
				if err != nil {
					t.Fatal(err)
				}
				defer fast.Close()
				fast.SetDeadline(time.Now().Add(2 * time.Second))
				writeAndReadNoContent(t, fast, bufio.NewReader(fast))
			})
		})
	}
}

// BenchmarkIdleKeepAliveResourceCost records steady-state goroutine and heap
// cost with many simultaneously idle HTTP/1.1 keep-alive connections.
func BenchmarkIdleKeepAliveResourceCost(b *testing.B) {
	for _, backend := range lifecycleBackends() {
		b.Run(backend.name, func(b *testing.B) {
			addr, shutdown := startLifecycleBenchmarkServer(b, backend, func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(204) })
			defer shutdown()
			const connections = 128
			conns := make([]net.Conn, 0, connections)
			readers := make([]*bufio.Reader, 0, connections)
			defer func() {
				for _, conn := range conns {
					_ = conn.Close()
				}
			}()
			for i := 0; i < connections; i++ {
				conn, err := net.DialTimeout("tcp", addr, lifecycleTimeout)
				if err != nil {
					b.Fatal(err)
				}
				conn.SetDeadline(time.Now().Add(lifecycleTimeout))
				reader := bufio.NewReader(conn)
				if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
					b.Fatal(err)
				}
				if _, err := reader.ReadString('\n'); err != nil {
					b.Fatal(err)
				}
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						b.Fatal(err)
					}
					if line == "\r\n" {
						break
					}
				}
				conns, readers = append(conns, conn), append(readers, reader)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				idx := i % connections
				if _, err := io.WriteString(conns[idx], "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
					b.Fatal(err)
				}
				if _, err := readers[idx].ReadString('\n'); err != nil {
					b.Fatal(err)
				}
				for {
					line, err := readers[idx].ReadString('\n')
					if err != nil {
						b.Fatal(err)
					}
					if line == "\r\n" {
						break
					}
				}
			}
			b.StopTimer()
			var samples = []metrics.Sample{{Name: "/sched/goroutines:goroutines"}}
			metrics.Read(samples)
			var mem runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&mem)
			b.ReportMetric(float64(samples[0].Value.Uint64()), "goroutines")
			b.ReportMetric(float64(mem.HeapAlloc), "heap-B")
			b.ReportMetric(connections, "idle-conns")
		})
	}
}

func startLifecycleBenchmarkServer(b *testing.B, backend lifecycleBackend, handler fasthttp.RequestHandler) (string, func()) {
	b.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	server := &fasthttp.Server{Handler: handler}
	selected := backend.new()
	serveErr := make(chan error, 1)
	go func() { serveErr <- selected.Serve(server, listener) }()
	return listener.Addr().String(), func() {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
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
			b.Errorf("serve timeout: %v", ctx.Err())
		}
	}
}
