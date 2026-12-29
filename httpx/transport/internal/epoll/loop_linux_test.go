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

func TestWorkerPollerReadinessDefersUntilKnownFrameIsComplete(t *testing.T) {
	conn := &Conn{loop: &Loop{}, input: newByteRing(make([]byte, 128))}
	conn.GrowInput(64)
	if !conn.deferReadinessUntilFrameComplete() {
		t.Fatal("readiness was not deferred for an incomplete known frame")
	}

	conn.mu.Lock()
	conn.input.commitWrite(32)
	conn.mu.Unlock()
	if !conn.deferReadinessUntilFrameComplete() {
		t.Fatal("readiness was not deferred while the frame remained incomplete")
	}

	conn.mu.Lock()
	conn.input.commitWrite(32)
	conn.mu.Unlock()
	if conn.deferReadinessUntilFrameComplete() {
		t.Fatal("readiness remained deferred after the complete frame arrived")
	}
	if target := conn.readTarget.Load(); target != 0 {
		t.Fatalf("completed frame retained read target %d", target)
	}
	if got := len(conn.TakeBuffered()); got != 64 {
		t.Fatalf("TakeBuffered returned %d bytes, want 64", got)
	}
}

func TestWorkerPollerReadinessDoesNotDeferAfterReadError(t *testing.T) {
	conn := &Conn{loop: &Loop{}, input: newByteRing(make([]byte, 128))}
	conn.GrowInput(64)
	conn.mu.Lock()
	conn.readErr = io.EOF
	conn.mu.Unlock()
	if conn.deferReadinessUntilFrameComplete() {
		t.Fatal("readiness was deferred after the connection reached EOF")
	}
	if target := conn.readTarget.Load(); target != 0 {
		t.Fatalf("EOF retained read target %d", target)
	}
}

func TestWorkerPollerReadDeadlineTimerUsesOwner(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan *Conn, 1)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, func(conn *Conn) error {
			accepted <- conn
			return conn.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
		}, func(*Conn) bool { return false }, func(*Conn) error { return nil })
	}()
	client, err := net.DialTimeout("tcp", listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var conn *Conn
	select {
	case conn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("connection was not accepted")
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("client read after owner-applied timeout = %v, want EOF/closed", err)
	}
	if !conn.closed.Load() {
		t.Fatal("read deadline timer did not close through the owner")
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

func TestWorkerPollerExternalCloseIsExecutedByOwner(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan *Conn, 1)
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, func(conn *Conn) error { accepted <- conn; return nil }, func(*Conn) bool { return false }, func(*Conn) error { return nil })
	}()
	client, err := net.DialTimeout("tcp", listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var conn *Conn
	select {
	case conn = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("connection was not accepted")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !conn.closed.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !conn.closed.Load() {
		t.Fatal("external Close was not executed by the owner poller")
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("client read after owner close = %v, want EOF/closed", err)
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

func TestWorkerPollerCloseRunsOnOwnerCommandDrain(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	loop := &Loop{conns: make(map[int]*Conn)}
	poller := &workerPoller{loop: loop, wakefd: -1, conns: make(map[int32]*Conn), commandLimit: 1}
	conn := &Conn{loop: loop, poller: poller, fd: fds[0], pollKey: 1}
	conn.cond = sync.NewCond(&conn.mu)
	loop.conns[fds[0]] = conn
	poller.conns[1] = conn
	conn.poller.running.Store(true)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if conn.closed.Load() {
		t.Fatal("connection closed before owner drained command")
	}
	if _, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETFD, 0); err != nil {
		t.Fatalf("fd closed before owner drain: %v", err)
	}
	poller.drainOwnerCommands()
	if !conn.closed.Load() {
		t.Fatal("owner did not close connection")
	}
	if _, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETFD, 0); !errors.Is(err, unix.EBADF) {
		t.Fatalf("fd still open after owner drain, err=%v", err)
	}
}

func TestWorkerPollerOwnerCommandOverflowClosesAllConnections(t *testing.T) {
	loop := &Loop{conns: make(map[int]*Conn)}
	poller := &workerPoller{loop: loop, wakefd: -1, conns: make(map[int32]*Conn), commandLimit: 1, commandQueue: make([]*Conn, 0, 1), commandBatch: make([]*Conn, 0, 1)}
	fdsList := make([][2]int, 0, 2)
	for i := 0; i < 2; i++ {
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		fdsList = append(fdsList, fds)
		conn := &Conn{loop: loop, poller: poller, fd: fds[0], pollKey: int32(i + 1)}
		conn.cond = sync.NewCond(&conn.mu)
		loop.conns[fds[0]] = conn
		poller.conns[conn.pollKey] = conn
		conn.requestOwnerCommand(ownerCommandClose)
	}
	defer func() {
		for _, fds := range fdsList {
			_ = unix.Close(fds[1])
		}
	}()
	if len(poller.commandQueue) != 1 || !poller.commandScan {
		t.Fatalf("queue=%d scan=%v, want bounded queue and overflow scan", len(poller.commandQueue), poller.commandScan)
	}
	poller.drainOwnerCommands()
	for _, fds := range fdsList {
		if _, err := unix.FcntlInt(uintptr(fds[0]), unix.F_GETFD, 0); !errors.Is(err, unix.EBADF) {
			t.Fatalf("fd %d was not closed by owner: %v", fds[0], err)
		}
	}
}

func TestWorkerPollerReadDeadlineIsAppliedByOwner(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	loop := &Loop{conns: make(map[int]*Conn)}
	poller := &workerPoller{loop: loop, wakefd: -1, conns: make(map[int32]*Conn), commandLimit: 2, commandQueue: make([]*Conn, 0, 2), commandBatch: make([]*Conn, 0, 2)}
	conn := &Conn{loop: loop, poller: poller, fd: fds[0], pollKey: 1}
	conn.cond = sync.NewCond(&conn.mu)
	loop.conns[fds[0]] = conn
	poller.conns[1] = conn
	if err := conn.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if conn.closed.Load() || conn.ReadError() != nil {
		t.Fatal("deadline was applied outside the owning poller")
	}
	poller.drainOwnerCommands()
	if !conn.closed.Load() || !errors.Is(conn.ReadError(), os.ErrDeadlineExceeded) {
		t.Fatalf("owner did not apply read timeout: closed=%v err=%v", conn.closed.Load(), conn.ReadError())
	}
}

func TestWorkerPollerIgnoresStaleWriteDeadlineCommand(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	loop := &Loop{conns: make(map[int]*Conn)}
	poller := &workerPoller{loop: loop, wakefd: -1, conns: make(map[int32]*Conn), commandLimit: 1, commandQueue: make([]*Conn, 0, 1), commandBatch: make([]*Conn, 0, 1)}
	conn := &Conn{loop: loop, poller: poller, fd: fds[0], pollKey: 1, writeBytes: 1}
	conn.cond = sync.NewCond(&conn.mu)
	loop.conns[fds[0]] = conn
	poller.conns[1] = conn
	conn.writeDeadline = time.Now().Add(-time.Second)
	conn.requestOwnerCommand(ownerCommandWriteTimeout)
	if err := conn.SetWriteDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	poller.drainOwnerCommands()
	if conn.closed.Load() {
		t.Fatal("stale write timeout closed a connection after deadline extension")
	}
	conn.mu.Lock()
	if conn.writeTimer != nil {
		conn.writeTimer.Stop()
		conn.writeTimer = nil
	}
	conn.mu.Unlock()
	_ = conn.closeNow()
}

func TestWorkerPollerQueueWriteDrainsOnOwningPoller(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	wakefd, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(wakefd)

	loop := &Loop{}
	poller := &workerPoller{loop: loop, wakefd: wakefd}
	conn := &Conn{
		loop: loop, poller: poller, fd: fds[0],
		writeBuf: []byte("owner-poller-write"), writeBytes: len("owner-poller-write"),
	}
	conn.writePending.Store(true)

	loop.queueWrite(conn)
	if !conn.writeQueued.Load() {
		t.Fatal("worker-poller write was not queued")
	}
	if got := len(poller.writeQueue); got != 1 {
		t.Fatalf("owning poller queue length = %d, want 1", got)
	}

	poller.drainPendingWrites()
	if conn.writePending.Load() {
		t.Fatal("write remains pending after owner poller drain")
	}
	if conn.writeQueued.Load() {
		t.Fatal("write queued flag remains set after drain")
	}
	got := make([]byte, len("owner-poller-write"))
	if _, err := unix.Read(fds[1], got); err != nil {
		t.Fatalf("read peer socket: %v", err)
	}
	if string(got) != "owner-poller-write" {
		t.Fatalf("peer received %q", got)
	}
}

func TestWorkerPollerWriteNeverBypassesOwner(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	loop := &Loop{workerOwnedIO: true}
	poller := &workerPoller{loop: loop, wakefd: -1}
	conn := &Conn{loop: loop, poller: poller, fd: fds[0]}
	conn.workerActive.Store(true)
	conn.workerDirectWrite.Store(true)

	payload := []byte("only-the-owner-may-write")
	if n, err := conn.Write(payload); err != nil || n != len(payload) {
		t.Fatalf("Write() = (%d, %v), want (%d, nil)", n, err, len(payload))
	}
	var probe [1]byte
	if _, err := unix.Read(fds[1], probe[:]); !errors.Is(err, unix.EAGAIN) {
		t.Fatalf("peer observed a non-owner socket write: err=%v", err)
	}
	if !conn.writePending.Load() {
		t.Fatal("write was not retained for the owner")
	}

	// Simulate the owner finishing its handler turn and draining the response.
	conn.workerActive.Store(false)
	if err := conn.writeReady(); err != nil {
		t.Fatalf("owner writeReady(): %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := unix.Read(fds[1], got); err != nil {
		t.Fatalf("read peer socket: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("peer received %q, want %q", got, payload)
	}

	// The HTTP adapter may use the explicit owner-only fast path while the
	// synchronous callback is running on this poller.
	conn.workerActive.Store(true)
	ownerPayload := []byte("owner-callback-fast-path")
	if n, err := conn.WriteOwned(ownerPayload); err != nil || n != len(ownerPayload) {
		t.Fatalf("WriteOwned() = (%d, %v), want (%d, nil)", n, err, len(ownerPayload))
	}
	got = make([]byte, len(ownerPayload))
	if _, err := unix.Read(fds[1], got); err != nil {
		t.Fatalf("read owner fast-path response: %v", err)
	}
	if !bytes.Equal(got, ownerPayload) {
		t.Fatalf("owner fast-path peer received %q, want %q", got, ownerPayload)
	}
}

func TestWorkerPollerWriteQueueOverflowIsRecovered(t *testing.T) {
	loop := &Loop{workerOwnedIO: true}
	poller := &workerPoller{
		loop: loop, wakefd: -1, conns: make(map[int32]*Conn),
		writeQueue: make([]*Conn, 0, 1), writeQueueLimit: 1,
		writeBatch: make([]*Conn, 0, 1),
	}
	peers := make([]int, 0, 2)
	for i, payload := range []string{"first", "overflow"} {
		fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Close(fds[0])
		defer unix.Close(fds[1])
		peers = append(peers, fds[1])
		conn := &Conn{
			loop: loop, poller: poller, fd: fds[0], pollKey: int32(i + 1),
			writeBuf: []byte(payload), writeBytes: len(payload),
		}
		conn.writePending.Store(true)
		poller.conns[conn.pollKey] = conn
		poller.queueWrite(conn)
	}
	if got := len(poller.writeQueue); got != 1 {
		t.Fatalf("bounded queue length = %d, want 1", got)
	}
	if !poller.writeQueueScan {
		t.Fatal("overflow did not request a registry scan")
	}
	poller.drainPendingWrites()
	for i, want := range []string{"first", "overflow"} {
		got := make([]byte, len(want))
		if _, err := unix.Read(peers[i], got); err != nil {
			t.Fatalf("read peer %d: %v", i, err)
		}
		if string(got) != want {
			t.Fatalf("peer %d received %q, want %q", i, got, want)
		}
	}
}

func TestWorkerQueueDepthIncludesPendingTasks(t *testing.T) {
	loop := &Loop{workerQueue: make(chan *Conn, 4)}
	loop.workerQueue <- &Conn{}
	loop.workerQueue <- &Conn{}
	loop.pendingCount.Store(3)

	if got, want := loop.workerQueueDepth(), uint64(5); got != want {
		t.Fatalf("worker queue depth = %d, want %d", got, want)
	}
}

func TestAverageNanoseconds(t *testing.T) {
	if got := averageNanoseconds(0, 0); got != 0 {
		t.Fatalf("average with no samples = %v, want 0", got)
	}
	if got, want := averageNanoseconds(2500, 2), 1250.0; got != want {
		t.Fatalf("average = %v, want %v", got, want)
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
	// Exercise the worker-owned direct-write path. The deliberately small send
	// buffer below forces EAGAIN so the unsent suffix must return to the
	// dispatcher without monopolizing the only worker.
	t.Setenv("FRAMEWORK_EPOLL_WORKER_WRITE_BODY", "1")
	t.Setenv("FRAMEWORK_EPOLL_STATS", "1")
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
		served <- loop.ServeWithHandlers(listener, func(c *Conn) error {
			accepted++
			// Force the first peer's kernel send buffer to fill quickly.
			if accepted == 1 {
				_ = unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
			}
			return nil
		}, func(c *Conn) bool {
			c.SetWorkerDirectWrite(true)
			return true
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
	if loop.directWriteCalls.Load() == 0 {
		t.Fatal("worker direct-write path was not exercised")
	}
	if loop.directWriteEAGAIN.Load()+loop.directWriteShort.Load() == 0 {
		t.Fatal("large response did not exercise direct-write partial/EAGAIN fallback")
	}
	writeDeadline := time.Now().Add(time.Second)
	for loop.writeEAGAIN.Load() == 0 && time.Now().Before(writeDeadline) {
		time.Sleep(time.Millisecond)
	}
	if loop.writeEAGAIN.Load() == 0 {
		t.Fatal("large response did not exercise dispatcher EPOLLOUT retry")
	}
	// Closing the slow peer while its response is still queued must not
	// leave a stale EPOLLOUT registration or block the worker pool.
	_ = slow.Close()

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

func TestSharedWorkerQueueDefaultDepth(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_QUEUE_DEPTH", "")
	loop, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(loop.epfd)
	defer unix.Close(loop.wakefd)
	if loop.queueDepth != 16 {
		t.Fatalf("default worker queue depth = %d, want 16", loop.queueDepth)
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

func TestWorkerPollerStreamedWritesResumeAfterBackpressureAndClose(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", "1")
	t.Setenv("FRAMEWORK_EPOLL_STATS", "1")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	loop, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte("stream-chunk-"), (4<<20)/len("stream-chunk-"))
	middle := []byte("-helper-write-")
	last := []byte("-final-flush-")
	served := make(chan error, 1)
	go func() {
		served <- loop.ServeWithHandlers(listener, func(c *Conn) error {
			return unix.SetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096)
		}, nil, func(c *Conn) error {
			request := make([]byte, 4)
			if n := c.ReadAvailable(request); n != 4 {
				return ErrWouldBlock
			}
			if !bytes.Equal(request, []byte("send")) {
				return fmt.Errorf("unexpected request %q", request)
			}
			if n, err := c.WriteOwned(large); err != nil || n != len(large) {
				return fmt.Errorf("first streamed write = (%d, %v)", n, err)
			}
			// A helper write must queue behind the first chunk; the following
			// owner write must in turn remain behind that queued helper write.
			helperDone := make(chan error, 1)
			go func() { _, err := c.Write(middle); helperDone <- err }()
			select {
			case err := <-helperDone:
				if err != nil {
					return err
				}
			case <-time.After(2 * time.Second):
				return errors.New("helper write did not enqueue")
			}
			if n, err := c.WriteOwned(last); err != nil || n != len(last) {
				return fmt.Errorf("final streamed write = (%d, %v)", n, err)
			}
			return c.CloseAfterWrite()
		})
	}()
	client, err := net.DialTimeout("tcp", listener.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := io.WriteString(client, "send"); err != nil {
		t.Fatal(err)
	}
	// Keep the receive window closed long enough to force a partial direct
	// write and owner-poller EPOLLOUT retry before consuming any response.
	time.Sleep(80 * time.Millisecond)
	_ = client.SetReadDeadline(time.Now().Add(12 * time.Second))
	got, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("read streamed response: %v", err)
	}
	want := make([]byte, 0, len(large)+len(middle)+len(last))
	want = append(want, large...)
	want = append(want, middle...)
	want = append(want, last...)
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed output mismatch: got %d bytes, want %d", len(got), len(want))
	}
	if loop.directWriteEAGAIN.Load()+loop.directWriteShort.Load() == 0 {
		t.Fatal("streaming did not exercise direct-write short/EAGAIN fallback")
	}
	if loop.writeEAGAIN.Load() == 0 {
		t.Fatal("owner poller did not resume output through EPOLLOUT after EAGAIN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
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

func TestLeastLoadedWorkerPollerBalancesExpandedSet(t *testing.T) {
	pollers := []*workerPoller{
		{conns: map[int32]*Conn{1: {}, 2: {}, 3: {}}},
		{conns: map[int32]*Conn{4: {}, 5: {}, 6: {}}},
		{conns: map[int32]*Conn{}},
		{conns: map[int32]*Conn{}},
	}
	for i := 0; i < 6; i++ {
		p := leastLoadedWorkerPoller(pollers, 4, uint64(i))
		p.connsMu.Lock()
		p.conns[int32(100+i)] = &Conn{}
		p.connsMu.Unlock()
	}
	for i, p := range pollers {
		if got := len(p.conns); got != 3 {
			t.Fatalf("poller %d owns %d connections, want 3", i, got)
		}
	}
}

func TestLeastLoadedWorkerPollerCountsPendingAccepts(t *testing.T) {
	pollers := []*workerPoller{
		{conns: map[int32]*Conn{}, accepted: make(chan net.Conn, 4)},
		{conns: map[int32]*Conn{}, accepted: make(chan net.Conn, 4)},
	}
	// Simulate connections assigned to poller 0 but not yet registered in its
	// owner map. They must still contribute to its effective load.
	pollers[0].accepted <- nil
	pollers[0].accepted <- nil
	if got := leastLoadedWorkerPoller(pollers, 2, 0); got != pollers[1] {
		t.Fatalf("selected poller with pending accepts, want the empty poller")
	}
}

func TestWorkerPollerLimitUsesConnectionHysteresis(t *testing.T) {
	loop := &Loop{workerPollers: make([]*workerPoller, 4), conns: make(map[int]*Conn)}
	loop.workerPollerLimit.Store(2)
	started := 0
	loop.workerPollerStart = func(*workerPoller) { started++ }
	for i := 0; i < workerPollerExpandAt; i++ {
		loop.conns[i] = &Conn{}
	}
	if got := loop.updateWorkerPollerLimit(); got != 4 {
		t.Fatalf("worker poller limit at expansion threshold = %d, want 4", got)
	}
	if started != 2 {
		t.Fatalf("newly started pollers = %d, want 2", started)
	}
	for i := workerPollerShrinkAt; i < workerPollerExpandAt; i++ {
		delete(loop.conns, i)
	}
	if got := loop.updateWorkerPollerLimit(); got != 4 {
		t.Fatalf("worker poller limit above shrink threshold = %d, want 4", got)
	}
	for i := 0; i < workerPollerShrinkAt; i++ {
		delete(loop.conns, i)
	}
	if got := loop.updateWorkerPollerLimit(); got != 2 {
		t.Fatalf("worker poller limit below shrink threshold = %d, want 2", got)
	}
}

func TestWorkerLatencyHistogramPercentiles(t *testing.T) {
	var histogram [workerLatencyBuckets]atomic.Uint64
	for _, duration := range []uint64{1, 2, 4, 8, 16, 32, 64, 128, 256, 512} {
		recordLatencyBucket(&histogram, duration)
	}
	if got := histogramCount(&histogram); got != 10 {
		t.Fatalf("histogram samples = %d, want 10", got)
	}
	if got := latencyHistogramPercentile(&histogram, 0.50); got != 16 {
		t.Fatalf("p50 upper bound = %d, want 16", got)
	}
	if got := latencyHistogramPercentile(&histogram, 0.95); got != 512 {
		t.Fatalf("p95 upper bound = %d, want 512", got)
	}
	if got := latencyHistogramPercentile(&histogram, 0.99); got != 512 {
		t.Fatalf("p99 upper bound = %d, want 512", got)
	}
}

func TestConfiguredWriteBatchLimit(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int
	}{
		{name: "default", want: 64},
		{name: "sixteen", value: "16", want: 16},
		{name: "thirty-two", value: "32", want: 32},
		{name: "sixty-four", value: "64", want: 64},
		{name: "one-twenty-eight", value: "128", want: 128},
		{name: "invalid", value: "invalid", want: 64},
		{name: "out-of-range", value: "4097", want: 64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT", tt.value)
			if got := configuredWriteBatchLimit(); got != tt.want {
				t.Fatalf("configuredWriteBatchLimit() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestConfiguredWorkerSubmitBatchSize(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  int
	}{
		{name: "default", want: 1},
		{name: "single", value: "1", want: 1},
		{name: "batch-eight", value: "8", want: 8},
		{name: "invalid", value: "nope", want: 1},
		{name: "out-of-range", value: "65", want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH", tt.value)
			if got := configuredWorkerSubmitBatchSize(); got != tt.want {
				t.Fatalf("configuredWorkerSubmitBatchSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestWorkerWriteBatchSeal(t *testing.T) {
	batch := &workerWriteBatch{accepting: true}
	first, second := &Conn{}, &Conn{}
	if !batch.tryAppend(first) || !batch.tryAppend(second) {
		t.Fatal("batch rejected a connection before seal")
	}
	got := batch.seal()
	if len(got) != 2 || got[0] != first || got[1] != second {
		t.Fatalf("sealed connections = %v, want first and second", got)
	}
	if batch.tryAppend(&Conn{}) {
		t.Fatal("batch accepted a connection after seal")
	}
}

func TestWorkerSubmissionBatchPreservesResponses(t *testing.T) {
	t.Setenv("FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH", "8")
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
			var request [1]byte
			if _, err := io.ReadFull(c, request[:]); err != nil {
				return err
			}
			request[0] = bytes.ToUpper(request[:])[0]
			_, err := c.Write(request[:])
			return err
		})
	}()

	const clients = 32
	var wg sync.WaitGroup
	errCh := make(chan error, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(value byte) {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", listener.Addr().String(), 2*time.Second)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if _, err := conn.Write([]byte{value}); err != nil {
				errCh <- err
				return
			}
			var response [1]byte
			if _, err := io.ReadFull(conn, response[:]); err != nil {
				errCh <- err
				return
			}
			if want := bytes.ToUpper([]byte{value})[0]; response[0] != want {
				errCh <- fmt.Errorf("response = %q, want %q", response[0], want)
			}
		}(byte('a' + i%26))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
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

func TestWriteMutexDiagnosticsMeasureWaitAndHold(t *testing.T) {
	loop := &Loop{lockStatsEnabled: true}
	loop.writeMu.Lock()
	go func() {
		time.Sleep(time.Millisecond)
		loop.writeMu.Unlock()
	}()
	sample := loop.lockWriteMu(writeMuSingleWrite)
	time.Sleep(time.Millisecond)
	loop.unlockWriteMu(writeMuSingleWrite, sample)

	if sample.waitNs < uint64(500*time.Microsecond) {
		t.Fatalf("write mutex wait = %d ns, want at least 500 µs", sample.waitNs)
	}
	if got := loop.writeMuSamples[writeMuSingleWrite].Load(); got != 1 {
		t.Fatalf("write mutex samples = %d, want 1", got)
	}
	if got := loop.writeMuHoldNs[writeMuSingleWrite].Load(); got < uint64(time.Millisecond) {
		t.Fatalf("write mutex hold duration = %d ns, want at least 1 ms", got)
	}
	if got := histogramCount(&loop.writeMuWaitHistogram[writeMuSingleWrite]); got != 1 {
		t.Fatalf("write mutex wait histogram samples = %d, want 1", got)
	}
}

func TestRestoreBufferedInputAppendsToTransferredBuffer(t *testing.T) {
	loop := &Loop{}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	conn := &Conn{loop: loop, fd: fds[0], input: newByteRing(make([]byte, 0, 4))}
	defer unix.Close(fds[0])
	storage := make([]byte, 4, 32)
	copy(storage, "head")
	if !conn.RestoreBufferedInput(storage, 16) {
		t.Fatal("RestoreBufferedInput returned false")
	}
	if &conn.input.data[0] != &storage[0] {
		t.Fatal("restore copied a buffer that already had enough capacity")
	}
	if _, err := unix.Write(fds[1], []byte("body")); err != nil {
		t.Fatal(err)
	}
	if err := loop.readReadyWorkerOwned(conn); err != nil {
		t.Fatal(err)
	}
	got := conn.TakeBuffered()
	if string(got) != "headbody" {
		t.Fatalf("restored input = %q, want headbody", got)
	}
	if &got[0] != &storage[0] {
		t.Fatal("read path did not preserve the transferred backing buffer")
	}
}

func TestRestoreBufferedInputGrowsForKnownFrame(t *testing.T) {
	loop := &Loop{}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[1])
	conn := &Conn{loop: loop, fd: fds[0]}
	defer unix.Close(fds[0])
	storage := make([]byte, 4, 4)
	copy(storage, "head")
	if !conn.RestoreBufferedInput(storage, 64) {
		t.Fatal("RestoreBufferedInput returned false")
	}
	if cap(conn.input.data) < 64 {
		t.Fatalf("restored ring capacity = %d, want at least 64", cap(conn.input.data))
	}
	if got := string(conn.input.data[:conn.input.size]); got != "head" {
		t.Fatalf("restored bytes = %q, want head", got)
	}
}
