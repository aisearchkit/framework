//go:build linux

package transport

import (
	"context"
	"net"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

func TestReactorStartsIndependentSubReactors(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	backend := NewReactor()
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusNoContent)
	}}
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = backend.Shutdown(ctx, server)
	})

	workers := runtime.GOMAXPROCS(0)
	if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
		if value, parseErr := strconv.Atoi(configured); parseErr == nil && value > 0 && value <= 4096 {
			workers = value
		}
	}
	wantPollers := runtime.GOMAXPROCS(0)
	if wantPollers > 4 {
		wantPollers = 4
	}
	if wantPollers > workers {
		wantPollers = workers
	}

	deadline := time.Now().Add(5 * time.Second)
	var set *reactorLoopSet
	for time.Now().Before(deadline) {
		backend.mu.Lock()
		set, _ = backend.nativeLoop.(*reactorLoopSet)
		backend.mu.Unlock()
		if set != nil {
			set.mu.Lock()
			count := len(set.loops)
			set.mu.Unlock()
			if count == wantPollers {
				break
			}
		}
		select {
		case err := <-serveErr:
			t.Fatalf("reactor exited before all sub-reactors started: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	if set == nil {
		t.Fatal("reactor did not publish its sub-reactor set")
	}
	set.mu.Lock()
	gotPollers := len(set.loops)
	set.mu.Unlock()
	if gotPollers != wantPollers {
		t.Fatalf("sub-reactor count = %d, want %d", gotPollers, wantPollers)
	}

	client := &fasthttp.Client{}
	request := fasthttp.AcquireRequest()
	response := fasthttp.AcquireResponse()
	request.SetRequestURI("http://" + listener.Addr().String() + "/")
	if err := client.DoTimeout(request, response, 3*time.Second); err != nil {
		t.Fatalf("request through sub-reactors: %v", err)
	}
	if response.StatusCode() != fasthttp.StatusNoContent {
		t.Fatalf("response status = %d, want %d", response.StatusCode(), fasthttp.StatusNoContent)
	}
	fasthttp.ReleaseRequest(request)
	fasthttp.ReleaseResponse(response)
	client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatalf("shutdown sub-reactors: %v", err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve returned: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("serve did not stop: %v", ctx.Err())
	}
}
