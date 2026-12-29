package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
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

func TestReactorTXTimestampDiagnostics(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	t.Setenv("FRAMEWORK_EPOLL_TX_TIMESTAMP", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString("tx-timestamp-ok")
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
	if err := client.DoTimeout(request, response, 3*time.Second); err != nil {
		t.Fatalf("request failed with TX timestamping enabled: %v", err)
	}
	if got := string(response.Body()); got != "tx-timestamp-ok" {
		t.Fatalf("response body=%q", got)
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
		t.Fatal("serve did not stop")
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
		if backend.nativeLoop != nil {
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
		if backend.nativeLoop != nil {
			t.Fatal("TLS listener must bypass the reactor")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("TLS standard fallback did not stop after listener close")
	}
}

func TestReactorYieldsLongPipelineAcrossOwnerTurns(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	t.Setenv("FRAMEWORK_EPOLL_WORKERS", "4")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString(string(ctx.Path()) + ":" + string(ctx.PostBody()))
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var requests strings.Builder
	for i := 0; i < 40; i++ {
		requests.WriteString("POST /pipeline-")
		requests.WriteString(strconv.Itoa(i))
		requests.WriteString(" HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n")
		if i == 39 {
			requests.WriteString("Connection: close\r\n")
		}
		requests.WriteString("\r\nxyz")
	}
	if _, err := io.WriteString(conn, requests.String()); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(response), "HTTP/1.1 200"); got != 40 {
		t.Fatalf("expected 40 pipelined responses across owner turns, got %d", got)
	}
	for i := 0; i < 40; i++ {
		if !strings.Contains(string(response), "/pipeline-"+strconv.Itoa(i)+":xyz") {
			t.Fatalf("missing pipelined response %d", i)
		}
	}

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
		t.Fatal("server did not stop")
	}
}

func TestReactorYieldsLargeUploadAcrossOwnerTurns(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	t.Setenv("FRAMEWORK_EPOLL_WORKERS", "4")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{MaxRequestBodySize: 2 << 20, Handler: func(ctx *fasthttp.RequestCtx) {
		body := ctx.PostBody()
		if len(body) != 1<<20 {
			ctx.SetStatusCode(fasthttp.StatusBadRequest)
			return
		}
		ctx.SetBodyString(strconv.Itoa(len(body)))
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	body := bytes.Repeat([]byte("u"), 1<<20)
	if _, err := fmt.Fprintf(conn, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", len(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(body); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || string(responseBody) != strconv.Itoa(len(body)) {
		t.Fatalf("unexpected upload response: status=%d body=%q", response.StatusCode, responseBody)
	}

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
		t.Fatal("server did not stop")
	}
}

func TestReactorHandlesFragmentedAndPipelinedRequests(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString(string(ctx.Path()))
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	parts := []string{"GET /one HTTP/1.1\r\nHost: localhost\r\n", "\r\nGET /two HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"}
	for i, part := range parts {
		if _, err := conn.Write([]byte(part)); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	response, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(response), "HTTP/1.1 200"); got != 2 {
		t.Fatalf("expected two pipelined responses, got %d: %q", got, response)
	}
	if !strings.Contains(string(response), "/one") || !strings.Contains(string(response), "/two") {
		t.Fatalf("missing response bodies: %q", response)
	}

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
		t.Fatal("serve did not stop")
	}
}

func TestReactorIdleKeepAliveDoesNotRetainOneGoroutinePerConnection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("event-driven backend is not supported on Windows")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	const count = 256
	conns := make([]net.Conn, 0, count)
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	for i := 0; i < count; i++ {
		conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		conns = append(conns, conn)
		if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if err := readNoContentResponse(conn); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if got := runtime.NumGoroutine(); got > count/2+40 {
		t.Fatalf("idle connections retained too many goroutines: got %d for %d connections", got, count)
	}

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
		t.Fatal("serve did not stop")
	}
}

func readNoContentResponse(conn net.Conn) error {
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			return nil
		}
	}
}

func TestReactorReadsFixedAndChunkedRequestBodies(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBody(ctx.PostBody())
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	for _, request := range []string{
		"POST /fixed HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
		"POST /chunked HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
	} {
		conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		headerEnd := strings.Index(request, "\r\n\r\n") + 4
		split := headerEnd + 2
		if _, err := io.WriteString(conn, request[:split]); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
		if _, err := io.WriteString(conn, request[split:]); err != nil {
			t.Fatal(err)
		}
		response, err := io.ReadAll(conn)
		_ = conn.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(response), "hello") {
			t.Fatalf("request body was not echoed: %q", response)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorReadsCompleteLargeFixedLengthBodyDirectly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBody(ctx.PostBody())
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	body := bytes.Repeat([]byte("upload-data-"), 8192)
	request := make([]byte, 0, len(body)+128)
	request = append(request, []byte("POST /large HTTP/1.1\r\nHost: localhost\r\nContent-Length: ")...)
	request = strconv.AppendInt(request, int64(len(body)), 10)
	request = append(request, []byte("\r\nConnection: close\r\n\r\n")...)
	request = append(request, body...)
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(request); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatalf("large request body mismatch: got %d bytes, want %d", len(got), len(body))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorHandlesFragmentedRequestBody(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBody(ctx.PostBody())
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "POST /fragmented HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhe"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if _, err := io.WriteString(conn, "llo"); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(response), "hello") {
		t.Fatalf("fragmented request body was not echoed: %q", response)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorSendsContinueForExpectHeader(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(line, "100 Continue") {
		t.Fatalf("expected 100 Continue, got %q, %v", line, err)
	}
	for {
		line, err = reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	if _, err := io.WriteString(conn, "data"); err != nil {
		t.Fatal(err)
	}
	status, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(status, "204") {
		t.Fatalf("expected final 204, got %q, %v", status, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorHonorsIdleTimeout(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{IdleTimeout: 100 * time.Millisecond, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := readNoContentResponse(conn); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("expected idle connection to be closed")
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorHonorsMaxRequestsPerConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{MaxRequestsPerConn: 1, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := readNoContentResponse(conn); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("expected connection to close at MaxRequestsPerConn")
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorHonorsMaxConnsPerIP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{MaxConnsPerIP: 1, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	first, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := io.WriteString(first, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := readNoContentResponse(first); err != nil {
		t.Fatal(err)
	}
	second, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	status, err := bufio.NewReader(second).ReadString('\n')
	if err != nil || !strings.Contains(status, "429") {
		t.Fatalf("expected second connection from same IP to receive 429, got %q, %v", status, err)
	}
	_ = second.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorWritesLargeResponsesWithoutReusingWriterBuffersEarly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("native-epoll-response-"), 1<<15)
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBody(body) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	reader := bufio.NewReader(conn)
	for i := 0; i < 3; i++ {
		if _, err := io.WriteString(conn, "GET /large HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		request := &http.Request{Method: http.MethodGet}
		response, err := http.ReadResponse(reader, request)
		if err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
		got, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("response %d body mismatch: got %d bytes, want %d", i, len(got), len(body))
		}
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorFlushesStreamedResponseChunks(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	firstChunkFlushed := make(chan struct{})
	releaseSecondChunk := make(chan struct{})
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.Response.SetBodyStreamWriter(func(w *bufio.Writer) {
			_, _ = w.WriteString("first")
			_ = w.Flush()
			close(firstChunkFlushed)
			<-releaseSecondChunk
			_, _ = w.WriteString("second")
		})
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, len("first"))
	if _, err := io.ReadFull(response.Body, first); err != nil {
		t.Fatal(err)
	}
	if string(first) != "first" {
		t.Fatalf("first streamed chunk = %q", first)
	}
	select {
	case <-firstChunkFlushed:
	case <-time.After(time.Second):
		t.Fatal("handler did not flush first chunk")
	}
	close(releaseSecondChunk)
	remaining, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(remaining) != "second" {
		t.Fatalf("remaining streamed body = %q", remaining)
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorPreservesHTTP10AndStreamedResponses(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBodyStream(bytes.NewReader([]byte("streamed")), 8)
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "GET / HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.Proto != "HTTP/1.0" || string(body) != "streamed" {
		t.Fatalf("unexpected HTTP/1.0 response: proto=%s body=%q", response.Proto, body)
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorReadTimeoutStartsAtAccept(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{ReadTimeout: 100 * time.Millisecond, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("expected read timeout to close a connection that sent no request")
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorHonorsGlobalConcurrencyLimit(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Concurrency: 1, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	first, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := io.WriteString(first, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := readNoContentResponse(first); err != nil {
		t.Fatal(err)
	}
	second, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = second.SetReadDeadline(time.Now().Add(time.Second))
	status, err := bufio.NewReader(second).ReadString('\n')
	if err != nil || !strings.Contains(status, "503") {
		t.Fatalf("expected second connection to receive 503, got %q, %v", status, err)
	}
	_ = second.Close()
	_ = first.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorSuppressesHeadResponseBody(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBodyString("head-body") }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, "HEAD / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodHead})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(body) != 0 || response.ContentLength != int64(len("head-body")) {
		t.Fatalf("HEAD response body/content-length mismatch: body=%q length=%d", body, response.ContentLength)
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestReactorRejectsOversizedBodyAndHeaders(t *testing.T) {
	for _, tc := range []struct {
		name       string
		server     *fasthttp.Server
		request    string
		wantStatus string
	}{
		{
			name:       "body",
			server:     &fasthttp.Server{MaxRequestBodySize: 4, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }},
			request:    "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhello",
			wantStatus: "413",
		},
		{
			name:       "header",
			server:     &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }},
			request:    "GET / HTTP/1.1\r\nHost: localhost\r\nX-Large: " + strings.Repeat("x", nativeMaxHeaderBytes) + "\r\n\r\n",
			wantStatus: "431",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			backend := NewReactor()
			serveErr := make(chan error, 1)
			go func() { serveErr <- backend.Serve(tc.server, listener) }()
			conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if _, err := io.WriteString(conn, tc.request); err != nil {
				t.Fatal(err)
			}
			status, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil || !strings.Contains(status, tc.wantStatus) {
				t.Fatalf("expected status %s, got %q, %v", tc.wantStatus, status, err)
			}
			_ = conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := backend.Shutdown(ctx, tc.server); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-serveErr:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("serve did not stop")
			}
		})
	}
}

func TestReactorIncompleteUploadDoesNotBlockOtherRequests(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Concurrency: 4, Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBodyString("ok")
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	slow, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if _, err := io.WriteString(slow, "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100000\r\n\r\npartial"); err != nil {
		t.Fatal(err)
	}

	fast, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	_ = fast.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(fast, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(fast)
	if err != nil {
		t.Fatalf("fast request blocked behind incomplete upload: %v", err)
	}
	if !bytes.Contains(response, []byte("200 OK")) || !bytes.Contains(response, []byte("ok")) {
		t.Fatalf("unexpected response: %q", response)
	}
	_ = backend.Shutdown(context.Background(), server)
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}

func TestReactorReleasesConnectionLimitAfterClose(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Concurrency: 1, Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) }}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()
	first, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // allow the epoll disconnect callback to release the slot
	second, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	_ = second.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.WriteString(second, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := io.ReadAll(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(resp, []byte("204 No Content")) {
		t.Fatalf("connection slot was not released: %q", resp)
	}
	_ = backend.Shutdown(context.Background(), server)
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}

func TestReactorCompletesBufferedRequestBeforePeerHalfClose(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.SetBodyString("half-close-ok")
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tcp := conn.(*net.TCPConn)
	if _, err := io.WriteString(tcp, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := tcp.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = tcp.SetReadDeadline(time.Now().Add(2 * time.Second))
	response, err := io.ReadAll(tcp)
	_ = tcp.Close()
	if err != nil {
		t.Fatalf("read response after half-close: %v", err)
	}
	if !bytes.Contains(response, []byte("200 OK")) || !bytes.HasSuffix(response, []byte("half-close-ok")) {
		t.Fatalf("unexpected response after half-close: %q", response)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}

func TestReactorRejectsUnsupportedTransferEncoding(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusNoContent)
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(conn, "POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: gzip\r\nConnection: close\r\n\r\nbody")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	response, err := io.ReadAll(conn)
	_ = conn.Close()
	if err != nil {
		t.Fatalf("read rejection response: %v", err)
	}
	if !bytes.Contains(response, []byte("400 Bad Request")) {
		t.Fatalf("unsupported transfer encoding was not rejected: %q", response)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}

func TestReactorPreservesMultipartFormPreParsing(t *testing.T) {
	var body bytes.Buffer
	multipartWriter := multipart.NewWriter(&body)
	if err := multipartWriter.WriteField("field", "multipart-value"); err != nil {
		t.Fatal(err)
	}
	if err := multipartWriter.Close(); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetBody(ctx.FormValue("field"))
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	request := fmt.Sprintf("POST /multipart HTTP/1.1\r\nHost: localhost\r\nContent-Type: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", multipartWriter.FormDataContentType(), body.Len())
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(body.Bytes()); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	_ = conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "multipart-value" {
		t.Fatalf("multipart form value = %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}

func TestReactorLargeResponseSurvivesBackpressure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("vectored-response-"), (8<<20)/len("vectored-response-"))
	server := &fasthttp.Server{Handler: func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set("X-Response-Mode", "queued")
		ctx.Response.SetBodyRaw(body)
	}}
	backend := NewReactor()
	serveErr := make(chan error, 1)
	go func() { serveErr <- backend.Serve(server, listener) }()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	// Let the server fill the socket send buffer so the nonblocking write path
	// must preserve and resume the unsent response suffix after EAGAIN.
	time.Sleep(50 * time.Millisecond)
	response, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read large response: %v", err)
	}
	headerEnd := bytes.Index(response, []byte("\r\n\r\n"))
	if headerEnd < 0 {
		t.Fatalf("missing response header terminator: %q", response[:min(len(response), 256)])
	}
	if !bytes.Contains(response[:headerEnd], []byte("X-Response-Mode: queued")) {
		t.Fatalf("missing response header: %q", response[:headerEnd])
	}
	if !bytes.Equal(response[headerEnd+4:], body) {
		t.Fatalf("response body mismatch: got %d bytes, want %d", len(response)-headerEnd-4, len(body))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := backend.Shutdown(ctx, server); err != nil {
		t.Fatal(err)
	}
	if err := <-serveErr; err != nil {
		t.Fatal(err)
	}
}
