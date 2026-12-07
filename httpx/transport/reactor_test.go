package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

func TestReactorServesFasthttp(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("event-driven backend is not supported on Windows")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString("reactor-ok")
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	client := &fasthttp.Client{}
	request := fasthttp.AcquireRequest()
	response := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(request)
	defer fasthttp.ReleaseResponse(response)
	request.SetRequestURI("http://" + listener.Addr().String() + "/")
	for i := 0; i < 2; i++ {
		if err := client.DoTimeout(request, response, 3*time.Second); err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
		if got := string(response.Body()); got != "reactor-ok" {
			t.Fatalf("request %d body=%q", i+1, got)
		}
	}
	client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal(fmt.Errorf("serve did not stop"))
	}
}

func TestReactorFallsBackForStreamingBodies(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{StreamRequestBody: true}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve returned error after listener close: %v", err)
		}
		backend.mu.Lock()
		defer backend.mu.Unlock()
		if backend.loop != nil {
			t.Fatal("streaming request mode must bypass the reactor")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("standard fallback did not stop after listener close")
	}
}

func TestReactorFallsBackForTLSListener(t *testing.T) {
	baseListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := tls.NewListener(baseListener, &tls.Config{})
	server := &fasthttp.Server{}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("serve returned error after listener close: %v", err)
		}
		backend.mu.Lock()
		defer backend.mu.Unlock()
		if backend.loop != nil {
			t.Fatal("TLS listener must bypass the reactor")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("TLS standard fallback did not stop after listener close")
	}
}
