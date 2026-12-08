//go:build linux

package epoll

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLoopDispatchesReadableConnectionsWithoutPerEventTasks(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(c *Conn) error {
			buf := make([]byte, 64)
			n, err := c.Read(buf)
			if err != nil {
				return err
			}
			_, err = c.Write([]byte(strings.ToUpper(string(buf[:n]))))
			return err
		})
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := io.WriteString(client, "hello"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 5)
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "HELLO" {
		t.Fatalf("response = %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestSlowIncompleteConnectionDoesNotOccupyWorker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	partials := make(map[*Conn][]byte)
	var partialsMu sync.Mutex
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(c *Conn) error {
			buf := make([]byte, 128)
			n := c.ReadAvailable(buf)
			partialsMu.Lock()
			partials[c] = append(partials[c], buf[:n]...)
			line := partials[c]
			if i := bytes.IndexByte(line, '\n'); i >= 0 {
				delete(partials, c)
				partialsMu.Unlock()
				_, err := c.Write(bytes.ToUpper(line[:i]))
				return err
			}
			partialsMu.Unlock()
			return ErrWouldBlock
		})
	}()

	slow, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if _, err := io.WriteString(slow, "slow-client-without-newline"); err != nil {
		t.Fatal(err)
	}

	fast, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	if _, err := io.WriteString(fast, "ok\n"); err != nil {
		t.Fatal(err)
	}
	_ = fast.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 2)
	if _, err := io.ReadFull(fast, got); err != nil {
		t.Fatalf("fast client blocked behind incomplete request: %v", err)
	}
	if string(got) != "OK" {
		t.Fatalf("response = %q, want OK", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestClosingListenerStopsServe(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(*Conn) error { return ErrWouldBlock })
	}()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Serve after listener close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not stop after listener close")
	}
}

func TestSlowResponseReaderDoesNotOccupyWorker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	accepted := 0
	large := bytes.Repeat([]byte("x"), 8<<20)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithOnAccept(listener, func(c *Conn) error {
			accepted++
			// Force the first peer's kernel send buffer to fill quickly.
			if accepted == 1 {
				_ = unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
			}
			return nil
		}, func(c *Conn) error {
			buf := make([]byte, 16)
			n := c.ReadAvailable(buf)
			if n == 0 {
				return ErrWouldBlock
			}
			switch string(buf[:n]) {
			case "slow":
				_, err := c.Write(large)
				return err
			case "fast":
				_, err := c.Write([]byte("OK"))
				return err
			default:
				return ErrWouldBlock
			}
		})
	}()

	slow, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if _, err := io.WriteString(slow, "slow"); err != nil {
		t.Fatal(err)
	}
	// Give the single worker time to enqueue the large response and return.
	time.Sleep(30 * time.Millisecond)

	fast, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	if _, err := io.WriteString(fast, "fast"); err != nil {
		t.Fatal(err)
	}
	_ = fast.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 2)
	if _, err := io.ReadFull(fast, got); err != nil {
		t.Fatalf("fast response blocked behind slow reader: %v", err)
	}
	if string(got) != "OK" {
		t.Fatalf("response = %q, want OK", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestReadyHandlerDefersWorkerUntilFrameComplete(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	partials := make(map[*Conn][]byte)
	var mu sync.Mutex
	var workerCalls atomic.Int32
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partials[c] = append(partials[c], fresh...)
			complete := bytes.Contains(partials[c], []byte("\n"))
			mu.Unlock()
			return complete
		}, func(c *Conn) error {
			workerCalls.Add(1)
			mu.Lock()
			line := partials[c]
			delete(partials, c)
			mu.Unlock()
			if i := bytes.IndexByte(line, '\n'); i >= 0 {
				line = line[:i]
			}
			_, err := c.Write(bytes.ToUpper(line))
			return err
		})
	}()

	slow, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	if _, err := io.WriteString(slow, "slow-client"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if got := workerCalls.Load(); got != 0 {
		t.Fatalf("incomplete request reached worker %d times", got)
	}

	fast, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	if _, err := io.WriteString(fast, "fast\n"); err != nil {
		t.Fatal(err)
	}
	_ = fast.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 4)
	if _, err := io.ReadFull(fast, got); err != nil {
		t.Fatalf("fast request blocked by incomplete client: %v", err)
	}
	if string(got) != "FAST" {
		t.Fatalf("fast response = %q", got)
	}
	if got := workerCalls.Load(); got != 1 {
		t.Fatalf("worker calls after fast request = %d, want 1", got)
	}

	if _, err := io.WriteString(slow, "\n"); err != nil {
		t.Fatal(err)
	}
	_ = slow.SetReadDeadline(time.Now().Add(2 * time.Second))
	got = make([]byte, len("SLOW-CLIENT"))
	if _, err := io.ReadFull(slow, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "SLOW-CLIENT" {
		t.Fatalf("slow response = %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestWriteDirectFastPathAvoidsEPOLLOUT(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(c *Conn) error {
			var request [8]byte
			c.ReadAvailable(request[:])
			if _, err := c.Write([]byte("direct")); err != nil {
				return err
			}
			c.mu.Lock()
			armed, queued := c.writeArmed, c.writeBytes
			c.mu.Unlock()
			if armed || queued != 0 {
				return fmt.Errorf("direct write unexpectedly queued: armed=%v bytes=%d", armed, queued)
			}
			return nil
		})
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := io.WriteString(client, "go"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, len("direct"))
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != "direct" {
		t.Fatalf("response = %q, want direct", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestWriteBackpressureFallsBackToEPOLLOUT(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("b"), 8<<20)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithOnAccept(listener, func(c *Conn) error {
			return unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
		}, func(c *Conn) error {
			var request [8]byte
			c.ReadAvailable(request[:])
			if _, err := c.Write(payload); err != nil {
				return err
			}
			c.mu.Lock()
			armed, queued := c.writeArmed, c.writeBytes
			c.mu.Unlock()
			if !armed || queued == 0 {
				return fmt.Errorf("backpressured write did not queue remainder: armed=%v bytes=%d", armed, queued)
			}
			return nil
		})
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := io.WriteString(client, "go"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatalf("read backpressured response: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("backpressured response was corrupted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestOutputQueueCanAppendWhileDispatcherWrites(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte("x"), 8<<20)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithOnAccept(listener, func(c *Conn) error {
			return unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
		}, func(c *Conn) error {
			buf := make([]byte, 16)
			n := c.ReadAvailable(buf)
			if n == 0 {
				return ErrWouldBlock
			}
			switch string(buf[:n]) {
			case "large":
				_, err := c.Write(large)
				return err
			case "tail":
				_, err := c.Write([]byte("OK"))
				return err
			default:
				return fmt.Errorf("unexpected request %q", buf[:n])
			}
		})
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := io.WriteString(client, "large"); err != nil {
		t.Fatal(err)
	}
	// Let the dispatcher hit socket backpressure on the first response.
	time.Sleep(30 * time.Millisecond)
	if _, err := io.WriteString(client, "tail"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	got := make([]byte, len(large)+2)
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatalf("read queued responses: %v", err)
	}
	if !bytes.Equal(got[:len(large)], large) || string(got[len(large):]) != "OK" {
		t.Fatal("responses were corrupted or reordered while output buffers overlapped")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
}

func TestWorkerQueuesShardDispatchAndPromoteOverflowFairly(t *testing.T) {
	loop, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = unix.Close(loop.epfd)
		_ = unix.Close(loop.wakefd)
	}()

	for i := 0; i < 8; i++ {
		loop.schedule(&Conn{loop: loop})
	}
	for i, queue := range loop.workerQueues {
		if got := len(queue); got != 2 {
			t.Fatalf("worker queue %d has %d tasks, want 2", i, got)
		}
	}

	for i := 8; i < loop.workers*loop.queueDepth; i++ {
		loop.schedule(&Conn{loop: loop})
	}
	if got := loop.pendingCount.Load(); got != 0 {
		t.Fatalf("pending tasks after filling worker queues = %d, want 0", got)
	}
	overflow := &Conn{loop: loop}
	loop.schedule(overflow)
	if got := loop.pendingCount.Load(); got != 1 {
		t.Fatalf("pending tasks after queue saturation = %d, want 1", got)
	}

	<-loop.workerQueues[0]
	loop.promotePending()
	if got := loop.pendingCount.Load(); got != 0 {
		t.Fatalf("pending tasks after freeing one slot = %d, want 0", got)
	}
	found := false
	for _, queue := range loop.workerQueues {
		for len(queue) > 0 {
			if <-queue == overflow {
				found = true
			}
		}
	}
	if !found {
		t.Fatal("overflow task was not promoted to an available worker queue")
	}
}

func TestWorkerBatchDispatchesConcurrentConnections(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_BATCH", "2")
	t.Setenv("FRAMEWORK_EPOLL_QUEUE_DEPTH", "8")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	if loop.batchSize != 2 {
		t.Fatalf("worker batch size = %d, want 2", loop.batchSize)
	}
	if loop.queueDepth != 8 {
		t.Fatalf("worker queue depth = %d, want 8", loop.queueDepth)
	}
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(c *Conn) error {
			var input [8]byte
			if n := c.ReadAvailable(input[:]); n == 0 {
				return ErrWouldBlock
			}
			_, err := c.Write([]byte("ok"))
			return err
		})
	}()

	const clients = 32
	conns := make([]net.Conn, 0, clients)
	for i := 0; i < clients; i++ {
		conn, dialErr := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
		if dialErr != nil {
			t.Fatalf("dial client %d: %v", i, dialErr)
		}
		conns = append(conns, conn)
	}
	for i, conn := range conns {
		if _, err := conn.Write([]byte("x")); err != nil {
			t.Fatalf("write client %d: %v", i, err)
		}
	}
	for i, conn := range conns {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		response := make([]byte, 2)
		if _, err := io.ReadFull(conn, response); err != nil {
			t.Fatalf("read client %d: %v", i, err)
		}
		if string(response) != "ok" {
			t.Fatalf("client %d response = %q, want ok", i, response)
		}
		_ = conn.Close()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := loop.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
