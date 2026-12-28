//go:build linux

package epoll

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// runtimeHandoffProbe deliberately lives in tests: it exercises the Linux FD
// ownership protocol without exposing an experimental production API.
type runtimeHandoffProbe struct {
	conn net.Conn
	fd   int
	epfd int
}

func newRuntimeHandoffProbe(t *testing.T) *runtimeHandoffProbe {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		c, e := ln.Accept()
		if e != nil {
			acceptErr <- e
			return
		}
		accepted <- c
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	var server net.Conn
	select {
	case server = <-accepted:
	case err = <-acceptErr:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("accept timeout")
	}
	_ = ln.Close()
	raw, ok := server.(interface {
		SyscallConn() (syscall.RawConn, error)
	})
	if !ok {
		t.Fatal("accepted connection does not expose SyscallConn")
	}
	control, err := raw.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	fd := -1
	var dupErr error
	if err := control.Control(func(v uintptr) { fd, dupErr = unix.Dup(int(v)) }); err != nil {
		t.Fatal(err)
	}
	if dupErr != nil {
		t.Fatal(dupErr)
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		t.Fatal(err)
	}
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	ev := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLET, Fd: int32(fd)}
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, fd, ev); err != nil {
		t.Fatal(err)
	}
	p := &runtimeHandoffProbe{conn: server, fd: fd, epfd: epfd}
	t.Cleanup(func() {
		_ = unix.EpollCtl(epfd, unix.EPOLL_CTL_DEL, fd, nil)
		_ = unix.Close(epfd)
		_ = unix.Close(fd)
		_ = server.Close()
		_ = client.Close()
	})
	// The client endpoint is returned through a test-local registry below.
	runtimeHandoffClients.Lock()
	runtimeHandoffClients.clients[p] = client
	runtimeHandoffClients.Unlock()
	t.Cleanup(func() {
		runtimeHandoffClients.Lock()
		delete(runtimeHandoffClients.clients, p)
		runtimeHandoffClients.Unlock()
	})
	return p
}

var runtimeHandoffClients = struct {
	sync.Mutex
	clients map[*runtimeHandoffProbe]net.Conn
}{clients: make(map[*runtimeHandoffProbe]net.Conn)}

func (p *runtimeHandoffProbe) client() net.Conn {
	runtimeHandoffClients.Lock()
	defer runtimeHandoffClients.Unlock()
	return runtimeHandoffClients.clients[p]
}

func (p *runtimeHandoffProbe) waitReadable() error {
	events := make([]unix.EpollEvent, 1)
	for {
		n, err := unix.EpollWait(p.epfd, events, 2000)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if n == 1 {
			return nil
		}
		return fmt.Errorf("epoll readiness timeout")
	}
}

func TestRuntimeNetpollHandoffConcurrentConnections(t *testing.T) {
	const connections = 32
	probes := make([]*runtimeHandoffProbe, connections)
	for i := range probes {
		probes[i] = newRuntimeHandoffProbe(t)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, connections)
	for i, p := range probes {
		wg.Add(1)
		go func(i int, p *runtimeHandoffProbe) {
			defer wg.Done()
			client := p.client()
			payload := []byte(fmt.Sprintf("connection-%02d-payload", i))
			if _, err := client.Write(payload[:4]); err != nil {
				errCh <- err
				return
			}
			if err := p.waitReadable(); err != nil {
				errCh <- err
				return
			}
			// Runtime Netpoll parks this goroutine while the remaining bytes arrive.
			go func() { time.Sleep(2 * time.Millisecond); _, _ = client.Write(payload[4:]) }()
			got := make([]byte, len(payload))
			if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, p.fd, nil); err != nil {
				errCh <- err
				return
			}
			if _, err := io.ReadFull(p.conn, got); err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got, payload) {
				errCh <- fmt.Errorf("connection %d: payload mismatch", i)
				return
			}
			ev := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLET, Fd: int32(p.fd)}
			if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, p.fd, ev); err != nil {
				errCh <- err
			}
		}(i, p)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestRuntimeNetpollHandoffIdleConnectionsRetainNoWaiters(t *testing.T) {
	const connections = 128
	probes := make([]*runtimeHandoffProbe, connections)
	for i := range probes {
		probes[i] = newRuntimeHandoffProbe(t)
	}
	runtime.GC()
	before := runtime.NumGoroutine()
	time.Sleep(20 * time.Millisecond)
	after := runtime.NumGoroutine()
	if delta := after - before; delta > 8 {
		t.Fatalf("idle handoff probes retained %d goroutines", delta)
	}
}

func TestRuntimeNetpollHandoffDeadlineAndClose(t *testing.T) {
	p := newRuntimeHandoffProbe(t)
	if err := p.conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_DEL, p.fd, nil); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1)
	if _, err := p.conn.Read(buf); err == nil {
		t.Fatal("expected runtime read deadline")
	}
	if err := p.conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.conn.Read(buf); err == nil {
		t.Fatal("expected closed connection error")
	}
}
