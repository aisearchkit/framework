//go:build linux

package epoll

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newRuntimeHandoffLoop(t *testing.T) *Loop {
	t.Helper()
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	t.Setenv("FRAMEWORK_EPOLL_RUNTIME_HANDOFF", "1")
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	return loop
}

func TestRuntimeHandoffReturnsPipelinedBytesToOwnerRing(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			return c.Buffered() >= 6
		}, func(c *Conn) error {
			got <- c.TakeBuffered()
			return nil
		})
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("ab")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	want := []byte("abcdefghijkl") // first frame plus pipelined bytes
	if _, err := client.Write(want[2:]); err != nil {
		t.Fatal(err)
	}
	select {
	case actual := <-got:
		if !bytes.Equal(actual, want) {
			t.Fatalf("owner received %q, want %q", actual, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Runtime-netpoll handoff")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeHandoffReadDeadlineClosesBlockedRead(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan struct{}, 1)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, func(c *Conn) error {
			if err := c.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
				return err
			}
			accepted <- struct{}{}
			return nil
		}, func(c *Conn) bool { return false }, func(*Conn) error { return nil })
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("connection was not accepted")
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected server-side deadline to close the connection")
	} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatalf("client timed out; server-side deadline did not close connection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeHandoffIdleConnectionsDoNotCreateWaiters(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, func(*Conn) error {
			accepted.Add(1)
			return nil
		}, func(*Conn) bool { return false }, func(*Conn) error { return nil })
	}()
	deadline := time.Now().Add(time.Second)
	for accepted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	baseline := runtime.NumGoroutine()
	clients := make([]net.Conn, 128)
	for i := range clients {
		clients[i], err = net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, client := range clients {
			if client != nil {
				_ = client.Close()
			}
		}
	}()
	deadline = time.Now().Add(2 * time.Second)
	for accepted.Load() < int32(len(clients)) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if accepted.Load() != int32(len(clients)) {
		t.Fatalf("accepted %d idle connections, want %d", accepted.Load(), len(clients))
	}
	if delta := runtime.NumGoroutine() - baseline; delta > 8 {
		t.Fatalf("idle handoff mode retained %d additional goroutines for %d connections", delta, len(clients))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeHandoffShutdownInterruptsBlockedRead(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, nil, func(*Conn) bool { return false }, func(*Conn) error { return nil })
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("incomplete")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown did not interrupt Runtime read: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeHandoffMerges64KiBBodyAcrossReads(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const bodySize = 64 << 10
	want := make([]byte, bodySize)
	for i := range want {
		want[i] = byte(i*31 + 7)
	}
	got := make(chan []byte, 1)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			return c.Buffered() >= bodySize
		}, func(c *Conn) error {
			got <- c.TakeBuffered()
			return nil
		})
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	// Force the first owner turn to observe an incomplete body and hand off.
	if _, err := client.Write(want[:1024]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := client.Write(want[1024:]); err != nil {
		t.Fatal(err)
	}
	select {
	case actual := <-got:
		if !bytes.Equal(actual, want) {
			t.Fatalf("received %d bytes, want %d; content mismatch", len(actual), len(want))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for 64KiB body to return to owner")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeHandoffCloseCompletionRace(t *testing.T) {
	loop := newRuntimeHandoffLoop(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const connections = 64
	var handled atomic.Int32
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			return c.Buffered() >= 8
		}, func(c *Conn) error {
			if len(c.TakeBuffered()) == 8 {
				handled.Add(1)
			}
			return nil
		})
	}()
	clients := make([]net.Conn, connections)
	for i := range clients {
		clients[i], err = net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
	}
	var writers sync.WaitGroup
	for i, client := range clients {
		writers.Add(1)
		go func(i int, client net.Conn) {
			defer writers.Done()
			_, _ = client.Write([]byte("head"))
			if i%2 == 0 {
				// Closing while Runtime netpoll is waiting must invalidate any
				// late completion without allowing the duplicate FD to return.
				_ = client.Close()
				return
			}
			time.Sleep(time.Duration(i%5+1) * time.Millisecond)
			_, _ = client.Write([]byte("tail"))
		}(i, client)
	}
	writers.Wait()
	deadline := time.Now().Add(2 * time.Second)
	for handled.Load() != connections/2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := handled.Load(); got != connections/2 {
		t.Fatalf("handled %d completed handoffs, want %d", got, connections/2)
	}
	for _, client := range clients {
		_ = client.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}
