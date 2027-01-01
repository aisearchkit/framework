//go:build linux

package epoll

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDefaultQueueDepthScalesForConstrainedDispatcher(t *testing.T) {
	tests := []struct {
		workers int
		poller  bool
		want    int
	}{
		{workers: 1, want: 24},
		{workers: 3, want: 24},
		{workers: 4, want: 8},
		{workers: 12, want: 8},
		{workers: 3, poller: true, want: 8},
	}
	for _, tt := range tests {
		if got := defaultQueueDepth(tt.workers, tt.poller); got != tt.want {
			t.Errorf("defaultQueueDepth(%d, %t) = %d, want %d", tt.workers, tt.poller, got, tt.want)
		}
	}
}

func TestMaxOverflowCanBeConfiguredForExperiments(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_MAX_OVERFLOW", "7")
	loop, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(loop.wakefd)
	defer unix.Close(loop.epfd)
	if loop.maxOverflow != 7 {
		t.Fatalf("maxOverflow = %d, want 7", loop.maxOverflow)
	}
}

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

func TestReadDeadlineIsOwnedByNativeLoop(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	readResult := make(chan error, 1)
	served := make(chan error, 1)
	go func() {
		served <- loop.Serve(listener, func(c *Conn) error {
			var first [1]byte
			if _, err := c.Read(first[:]); err != nil {
				return err
			}
			if err := c.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
				return err
			}
			_, err := c.Read(first[:])
			readResult <- err
			return err
		})
	}()
	client, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-readResult:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("blocked read error = %v, want deadline exceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read deadline did not wake the blocked reader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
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

func TestEnqueuePendingRechecksQueueAfterWorkerDrain(t *testing.T) {
	queue := make(chan *Conn, 1)
	older := &Conn{}
	newer := &Conn{}
	queue <- older

	// schedule's optimistic send observes a full queue.
	select {
	case queue <- newer:
		t.Fatal("optimistic enqueue unexpectedly succeeded")
	default:
	}

	// A worker consumes the older item and its promotion pass observes no
	// pending work. The producer then acquires pendingMu. It must notice the
	// newly available queue slot instead of appending an un-wakeable pending
	// item after that promotion pass.
	if got := <-queue; got != older {
		t.Fatalf("dequeued connection = %p, want %p", got, older)
	}
	var pendingMu sync.Mutex
	var pending []*Conn
	var pendingCount atomic.Int64
	pendingMu.Lock()
	queued := enqueuePendingLocked(queue, &pending, &pendingCount, newer)
	pendingMu.Unlock()

	if !queued {
		t.Fatal("connection was appended to pending after a worker freed a queue slot")
	}
	if got := pendingCount.Load(); got != 0 {
		t.Fatalf("pending count = %d, want 0", got)
	}
	if len(pending) != 0 {
		t.Fatalf("pending slice has %d entries, want 0", len(pending))
	}
	if got := <-queue; got != newer {
		t.Fatalf("queued connection = %p, want %p", got, newer)
	}
}

func TestEnqueuePendingPreservesOverflowWhenQueueRemainsFull(t *testing.T) {
	queue := make(chan *Conn, 1)
	older := &Conn{}
	newer := &Conn{}
	queue <- older
	var pendingMu sync.Mutex
	var pending []*Conn
	var pendingCount atomic.Int64

	pendingMu.Lock()
	queued := enqueuePendingLocked(queue, &pending, &pendingCount, newer)
	pendingMu.Unlock()

	if queued {
		t.Fatal("connection bypassed pending while the bounded queue remained full")
	}
	if got := pendingCount.Load(); got != 1 {
		t.Fatalf("pending count = %d, want 1", got)
	}
	if len(pending) != 1 || pending[0] != newer {
		t.Fatalf("pending queue = %v, want only %p", pending, newer)
	}
	if got := <-queue; got != older {
		t.Fatalf("bounded queue item = %p, want %p", got, older)
	}
}

func TestWorkerQueueDispatchAndPromoteOverflowFIFO(t *testing.T) {
	loop, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	loop.maxOverflow = 0
	defer func() {
		_ = unix.Close(loop.epfd)
		_ = unix.Close(loop.wakefd)
	}()

	capacity := cap(loop.workerQueue)
	for i := 0; i < capacity; i++ {
		loop.schedule(&Conn{loop: loop})
	}
	if got := len(loop.workerQueue); got != capacity {
		t.Fatalf("shared worker queue has %d tasks, want %d", got, capacity)
	}
	if got := loop.pendingCount.Load(); got != 0 {
		t.Fatalf("pending tasks after filling worker queue = %d, want 0", got)
	}

	first := &Conn{loop: loop}
	second := &Conn{loop: loop}
	loop.schedule(first)
	loop.schedule(second)
	if got := loop.pendingCount.Load(); got != 2 {
		t.Fatalf("pending tasks after queue saturation = %d, want 2", got)
	}

	<-loop.workerQueue
	loop.promotePending()
	if got := loop.pendingCount.Load(); got != 1 {
		t.Fatalf("pending tasks after freeing one slot = %d, want 1", got)
	}
	for i := 1; i < capacity; i++ {
		if got := <-loop.workerQueue; got == first || got == second {
			t.Fatal("promoted task appeared before older queued work")
		}
	}
	if got := <-loop.workerQueue; got != first {
		t.Fatalf("first promoted task = %p, want %p", got, first)
	}
	loop.promotePending()
	if got := loop.pendingCount.Load(); got != 0 {
		t.Fatalf("pending tasks after second promotion = %d, want 0", got)
	}
	if got := <-loop.workerQueue; got != second {
		t.Fatalf("second promoted task = %p, want %p", got, second)
	}
}

func TestOverflowAdmissionBoundPromotesPendingAndShutdown(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_QUEUE_DEPTH", "1")
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	defer loop.shutdown()
	if loop.workerOwnedIO || loop.workerPollerMode {
		t.Skip("test targets dispatcher-owned mode only")
	}
	loop.statsEnabled = true
	loop.maxOverflow = 2

	var processed atomic.Int64
	var active atomic.Int64
	var maxActive atomic.Int64
	block := make(chan struct{})
	started := make(chan struct{}, 16)
	blockingHandler := func(*Conn) error {
		cur := active.Add(1)
		for prev := maxActive.Load(); cur > prev; prev = maxActive.Load() {
			if maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		processed.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		<-block
		active.Add(-1)
		return nil
	}
	loop.lifecycleMu.Lock()
	loop.handler = blockingHandler
	loop.lifecycleMu.Unlock()

	// Keep the fixed pool queue saturated so schedule must use overflow/pending.
	loop.workerQueue <- &Conn{loop: loop}

	const total = 5
	for range total {
		loop.schedule(&Conn{loop: loop})
	}

	for range int(loop.maxOverflow) {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("overflow handler did not start")
		}
	}
	if got := loop.overflowActive.Load(); got != loop.maxOverflow {
		t.Fatalf("overflowActive = %d, want %d", got, loop.maxOverflow)
	}
	if got := maxActive.Load(); got > loop.maxOverflow {
		t.Fatalf("max active overflow goroutines = %d, want <= %d", got, loop.maxOverflow)
	}
	if got := loop.pendingCount.Load(); got != int64(total)-loop.maxOverflow {
		t.Fatalf("pending count = %d, want %d", got, int64(total)-loop.maxOverflow)
	}
	if got := loop.tasksScheduled.Load(); got != uint64(total) {
		t.Fatalf("tasksScheduled = %d, want %d", got, total)
	}

	close(block)
	deadline := time.Now().Add(2 * time.Second)
	for loop.overflowActive.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := loop.overflowActive.Load(); got != 0 {
		t.Fatalf("overflow goroutines still active after release: %d", got)
	}

	// Free one queue slot and process all retained pending work.
	select {
	case <-loop.workerQueue:
	case <-time.After(2 * time.Second):
		t.Fatal("failed to drain saturated worker queue")
	}
	quickHandler := func(*Conn) error {
		processed.Add(1)
		return nil
	}
	loop.lifecycleMu.Lock()
	loop.handler = quickHandler
	loop.lifecycleMu.Unlock()
	for range total - int(loop.maxOverflow) {
		loop.promotePending()
		var c *Conn
		select {
		case c = <-loop.workerQueue:
		case <-time.After(2 * time.Second):
			t.Fatal("pending task was not promoted")
		}
		loop.processOverflowConn(c, quickHandler)
	}
	if got := loop.pendingCount.Load(); got != 0 {
		t.Fatalf("pending count after draining = %d, want 0", got)
	}
	if got := processed.Load(); got != int64(total) {
		t.Fatalf("processed tasks = %d, want %d", got, total)
	}

	// Exercise shutdown while an overflow goroutine is active.
	blockShutdown := make(chan struct{})
	shutdownStarted := make(chan struct{}, 1)
	shutdownHandler := func(*Conn) error {
		select {
		case shutdownStarted <- struct{}{}:
		default:
		}
		<-blockShutdown
		return nil
	}
	loop.lifecycleMu.Lock()
	loop.handler = shutdownHandler
	loop.lifecycleMu.Unlock()
	loop.workerQueue <- &Conn{loop: loop}
	overflowConn := &Conn{loop: loop}
	loop.schedule(overflowConn)
	select {
	case <-shutdownStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown overflow handler did not start")
	}
	shutdownDone := make(chan struct{})
	go func() {
		loop.shutdown()
		close(shutdownDone)
	}()
	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not complete")
	}
	close(blockShutdown)
	waitDone := make(chan struct{})
	go func() {
		loop.workersWG.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatal("overflow goroutines did not exit after shutdown")
	}
}

func TestSharedWorkerQueueDispatchesConcurrentConnections(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_QUEUE_DEPTH", "8")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(4)
	if err != nil {
		t.Fatal(err)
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

func TestWorkerOwnedIOHandlesFragmentedRequestAndResponse(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_IO", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	partial := make(map[*Conn][]byte)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partial[c] = append(partial[c], fresh...)
			ready := bytes.Contains(partial[c], []byte{10})
			mu.Unlock()
			return ready
		}, func(c *Conn) error {
			mu.Lock()
			line := partial[c]
			delete(partial, c)
			mu.Unlock()
			if i := bytes.IndexByte(line, 10); i >= 0 {
				line = line[:i]
			}
			_, err := c.Write(bytes.ToUpper(line))
			return err
		})
	}()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	first := "hel" + strings.Repeat("x", 8<<10)
	if _, err := io.WriteString(conn, first); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := io.WriteString(conn, "lo\n"); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	want := strings.ToUpper(first + "lo")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read response: %v", err)
	}
	if string(got) != want {
		t.Fatalf("response length = %d, want %d", len(got), len(want))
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

func TestWorkerPollerHandlesFragmentedRequestAndResponse(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	partial := make(map[*Conn][]byte)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partial[c] = append(partial[c], fresh...)
			ready := bytes.Contains(partial[c], []byte{10})
			mu.Unlock()
			return ready
		}, func(c *Conn) error {
			mu.Lock()
			line := partial[c]
			delete(partial, c)
			mu.Unlock()
			if i := bytes.IndexByte(line, 10); i >= 0 {
				line = line[:i]
			}
			_, err := c.Write(bytes.ToUpper(line))
			return err
		})
	}()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	first := "hel" + strings.Repeat("x", 8<<10)
	if _, err := io.WriteString(conn, first); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := io.WriteString(conn, "lo\n"); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	want := strings.ToUpper(first + "lo")
	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read response: %v", err)
	}
	if string(got) != want {
		t.Fatalf("response length = %d, want %d", len(got), len(want))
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

func TestWorkerPollerKeepsPollingWhileHandlerRuns(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	partial := make(map[*Conn][]byte)
	started := make(chan struct{})
	release := make(chan struct{})
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, nil, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partial[c] = append(partial[c], fresh...)
			ready := bytes.Contains(partial[c], []byte{'\n'})
			mu.Unlock()
			return ready
		}, func(c *Conn) error {
			mu.Lock()
			line := partial[c]
			index := bytes.IndexByte(line, '\n')
			if index < 0 {
				mu.Unlock()
				return errors.New("incomplete line dispatched")
			}
			request := append([]byte(nil), line[:index]...)
			partial[c] = append(partial[c][:0], line[index+1:]...)
			mu.Unlock()
			if bytes.Equal(request, []byte("first")) {
				close(started)
				<-release
			}
			response := append(bytes.ToUpper(request), '\n')
			_, err := c.Write(response)
			return err
		})
	}()
	first, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := io.WriteString(first, "first\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first handler did not start")
	}
	second, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err := io.WriteString(second, "second\n"); err != nil {
		t.Fatal(err)
	}
	_ = second.SetReadDeadline(time.Now().Add(2 * time.Second))
	response := make([]byte, len("SECOND\n"))
	if _, err := io.ReadFull(second, response); err != nil {
		t.Fatalf("second connection stalled behind first handler: %v", err)
	}
	if string(response) != "SECOND\n" {
		t.Fatalf("response = %q", response)
	}
	close(release)
	_ = first.SetReadDeadline(time.Now().Add(2 * time.Second))
	firstResponse := make([]byte, len("FIRST\n"))
	if _, err := io.ReadFull(first, firstResponse); err != nil {
		t.Fatal(err)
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

func TestWorkerPollerConsumesEdgeWhileConnectionOwned(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	partial := make(map[*Conn][]byte)
	accepted := make(chan *Conn, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, func(c *Conn) error {
			accepted <- c
			return nil
		}, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partial[c] = append(partial[c], fresh...)
			ready := bytes.Contains(partial[c], []byte{'\n'})
			mu.Unlock()
			return ready
		}, func(c *Conn) error {
			mu.Lock()
			line := partial[c]
			index := bytes.IndexByte(line, '\n')
			if index < 0 {
				mu.Unlock()
				return errors.New("incomplete request dispatched")
			}
			request := append([]byte(nil), line[:index]...)
			partial[c] = append(partial[c][:0], line[index+1:]...)
			mu.Unlock()
			if bytes.Equal(request, []byte("one")) {
				close(started)
				<-release
			}
			response := append(bytes.ToUpper(request), '\n')
			_, err := c.Write(response)
			return err
		})
	}()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("connection was not accepted")
	}
	if serverConn.netConn != nil {
		t.Fatal("worker-poller connection still owns a runtime net.Conn")
	}
	if serverConn.LocalAddr() == nil || serverConn.RemoteAddr() == nil {
		t.Fatal("detached connection lost its socket addresses")
	}
	if _, err := io.WriteString(conn, "one\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first handler did not start")
	}
	if _, err := io.WriteString(conn, "two\n"); err != nil {
		t.Fatal(err)
	}
	// The poller itself owns this connection turn, so it cannot observe the
	// next edge until the handler returns. The kernel retains ET readiness.
	time.Sleep(20 * time.Millisecond)
	close(release)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	response := make([]byte, len("ONE\nTWO\n"))
	if _, err := io.ReadFull(conn, response); err != nil {
		t.Fatalf("read pipelined responses: %v", err)
	}
	if string(response) != "ONE\nTWO\n" {
		t.Fatalf("responses = %q", response)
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

func TestWorkerOwnedIOConsumesEdgeWhileConnectionOwned(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_IO", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	partial := make(map[*Conn][]byte)
	accepted := make(chan *Conn, 1)
	started := make(chan struct{})
	release := make(chan struct{})
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, func(c *Conn) error {
			accepted <- c
			return nil
		}, func(c *Conn) bool {
			fresh := c.TakeBuffered()
			mu.Lock()
			partial[c] = append(partial[c], fresh...)
			ready := bytes.Contains(partial[c], []byte{'\n'})
			mu.Unlock()
			return ready
		}, func(c *Conn) error {
			mu.Lock()
			line := partial[c]
			index := bytes.IndexByte(line, '\n')
			if index < 0 {
				mu.Unlock()
				return errors.New("incomplete request dispatched")
			}
			request := append([]byte(nil), line[:index]...)
			partial[c] = append(partial[c][:0], line[index+1:]...)
			mu.Unlock()
			if bytes.Equal(request, []byte("one")) {
				close(started)
				<-release
			}
			response := append(bytes.ToUpper(request), '\n')
			_, err := c.Write(response)
			return err
		})
	}()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var serverConn *Conn
	select {
	case serverConn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("connection was not accepted")
	}
	if _, err := io.WriteString(conn, "one\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first handler did not start")
	}
	if _, err := io.WriteString(conn, "two\n"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !serverConn.pendingReady.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !serverConn.pendingReady.Load() {
		t.Fatal("edge arriving during handler was not recorded")
	}
	close(release)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	response := make([]byte, len("ONE\nTWO\n"))
	if _, err := io.ReadFull(conn, response); err != nil {
		t.Fatalf("read pipelined responses: %v", err)
	}
	if string(response) != "ONE\nTWO\n" {
		t.Fatalf("responses = %q", response)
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

// TestDispatcherOwnedWorkerWritesDirectly verifies that the default
// dispatcher-owned mode writes response bytes from the worker goroutine
// without an eventfd/dispatcher roundtrip. It asserts that directWriteCalls
// increases, which only happens when Conn.Write() takes the direct-socket
// path rather than appending to the async write queue.
func TestDispatcherOwnedWorkerWritesDirectly(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	if loop.workerOwnedIO || loop.workerPollerMode {
		t.Skip("test targets dispatcher-owned mode only")
	}
	// Enable stats so directWriteCalls is tracked.
	loop.statsEnabled = true

	const want = "pong"
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, nil,
			func(c *Conn) bool {
				buf := make([]byte, 64)
				return c.ReadAvailable(buf) > 0
			},
			func(c *Conn) error {
				buf := make([]byte, 64)
				c.ReadAvailable(buf)
				_, werr := c.Write([]byte(want))
				return werr
			})
	}()

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conn, dialErr := net.DialTimeout("tcp", listener.Addr().String(), 2*time.Second)
			if dialErr != nil {
				errs[idx] = dialErr
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			for range 10 {
				if _, writeErr := io.WriteString(conn, "ping"); writeErr != nil {
					errs[idx] = writeErr
					return
				}
				got := make([]byte, len(want))
				if _, readErr := io.ReadFull(conn, got); readErr != nil {
					errs[idx] = readErr
					return
				}
				if string(got) != want {
					errs[idx] = fmt.Errorf("conn %d: got %q, want %q", idx, got, want)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Error(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if shutErr := loop.Shutdown(ctx); shutErr != nil {
		t.Fatal(shutErr)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}

	// directWriteCalls must be non-zero: each small response should have
	// gone through Conn.Write()'s direct unix.Write path, not the queued
	// dispatcher path. If this counter is zero the direct-write branch was
	// never taken and responses were routed through the old eventfd path.
	if loop.directWriteCalls.Load() == 0 {
		t.Error("directWriteCalls == 0: worker did not use the direct-write path")
	}
	// No write-queue enqueues should have occurred for these small responses:
	// the socket should have accepted each full response immediately.
	if q := loop.writeQueueEnqueues.Load(); q > 0 {
		t.Logf("writeQueueEnqueues=%d (some responses hit backpressure; acceptable on a loaded system)", q)
	}
}

// TestDispatcherOwnedWorkerEAGAINArmsEPOLLOUT verifies that when the socket
// returns EAGAIN during a worker direct-write, EPOLLOUT is properly armed so
// the dispatcher can flush the remaining bytes once the socket drains.
func TestDispatcherOwnedWorkerEAGAINArmsEPOLLOUT(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	if loop.workerOwnedIO || loop.workerPollerMode {
		t.Skip("test targets dispatcher-owned mode only")
	}

	// A large payload forces EAGAIN so the EPOLLOUT arming path is exercised.
	large := bytes.Repeat([]byte("Z"), 4<<20)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithOnAccept(listener, func(c *Conn) error {
			// Shrink the socket send buffer to force backpressure quickly.
			return unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
		}, func(c *Conn) error {
			buf := make([]byte, 8)
			n := c.ReadAvailable(buf)
			if n == 0 {
				return ErrWouldBlock
			}
			_, writeErr := c.Write(large)
			return writeErr
		})
	}()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_ = client.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.WriteString(client, "request"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(large))
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatalf("read large response: %v", err)
	}
	if !bytes.Equal(got, large) {
		t.Fatal("response bytes corrupted")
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
