//go:build linux

package epoll

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// workerPoller owns an independent epoll instance and a local bounded worker
// queue. Its dispatcher only transfers one-shot readiness; the selected worker
// owns the complete nonblocking read/handler/write/rearm cycle for that turn.
type workerPoller struct {
	loop         *Loop
	epfd         int
	wakefd       int
	accepted     chan net.Conn
	connsMu      sync.RWMutex
	conns        map[int]*Conn
	writeMu      sync.Mutex
	writeQueue   []*Conn
	writeBatch   []*Conn
	wakeQueued   bool
	tasks        chan *Conn
	pending      []*Conn
	pendingCount atomic.Int64
}

func newWorkerPoller(loop *Loop, queueSize int) (*workerPoller, error) {
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("worker epoll create: %w", err)
	}
	wakefd, err := unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK)
	if err != nil {
		_ = unix.Close(epfd)
		return nil, fmt.Errorf("worker eventfd: %w", err)
	}
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, wakefd, &unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(wakefd)}); err != nil {
		_ = unix.Close(wakefd)
		_ = unix.Close(epfd)
		return nil, fmt.Errorf("worker register eventfd: %w", err)
	}
	return &workerPoller{
		loop: loop, epfd: epfd, wakefd: wakefd,
		accepted:   make(chan net.Conn, queueSize),
		conns:      make(map[int]*Conn),
		writeQueue: make([]*Conn, 0, queueSize),
		writeBatch: make([]*Conn, 0, queueSize),
		tasks:      make(chan *Conn, queueSize),
		pending:    make([]*Conn, 0, queueSize),
	}, nil
}

func (l *Loop) serveWorkerPollers() error {
	pollers := make([]*workerPoller, 0, l.workers)
	for i := 0; i < l.workers; i++ {
		poller, err := newWorkerPoller(l, l.queueDepth*8)
		if err != nil {
			for _, created := range pollers {
				_ = unix.Close(created.wakefd)
				_ = unix.Close(created.epfd)
			}
			l.shutdown()
			close(l.serveDone)
			return err
		}
		pollers = append(pollers, poller)
	}
	l.workerPollers = pollers
	if l.closed.Load() {
		l.shutdown()
		for _, poller := range pollers {
			_ = unix.Close(poller.wakefd)
			_ = unix.Close(poller.epfd)
		}
		close(l.serveDone)
		return nil
	}

	pollerErrors := make(chan error, len(pollers))
	for _, poller := range pollers {
		l.workersWG.Add(1)
		go func(p *workerPoller) {
			defer l.workersWG.Done()
			if err := p.run(); err != nil && !l.closed.Load() {
				select {
				case pollerErrors <- err:
				default:
				}
			}
		}(poller)
		l.workersWG.Add(1)
		go func(p *workerPoller) {
			defer l.workersWG.Done()
			p.runWorker()
		}(poller)
	}
	l.acceptWG.Add(1)
	go l.acceptLoop()

	var serveErr error
	select {
	case <-l.stopCh:
	case serveErr = <-pollerErrors:
		l.shutdown()
	}
	l.shutdown()
	l.acceptWG.Wait()
	l.workersWG.Wait()
	close(l.serveDone)
	if errors.Is(serveErr, net.ErrClosed) || errors.Is(serveErr, syscall.EBADF) {
		return nil
	}
	return serveErr
}

func (p *workerPoller) run() error {
	defer unix.Close(p.wakefd)
	defer unix.Close(p.epfd)
	events := make([]unix.EpollEvent, 256)
	for !p.loop.closed.Load() {
		p.registerAccepted()
		n, err := unix.EpollWait(p.epfd, events, 100)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if p.loop.closed.Load() || errors.Is(err, unix.EBADF) {
				return nil
			}
			return fmt.Errorf("worker epoll wait: %w", err)
		}
		for i := 0; i < n; i++ {
			fd := int(events[i].Fd)
			if fd == p.wakefd {
				p.drainWake()
				p.registerAccepted()
				p.drainPendingWrites()
				p.promotePending()
				continue
			}
			p.connsMu.RLock()
			conn := p.conns[fd]
			p.connsMu.RUnlock()
			if conn == nil || conn.closed.Load() {
				continue
			}
			if !conn.scheduled.CompareAndSwap(false, true) {
				// Preserve an ET edge observed while its worker owns the socket.
				conn.pendingReady.Store(true)
				continue
			}
			p.enqueue(conn)
		}
	}
	return nil
}

func (p *workerPoller) registerAccepted() {
	for {
		select {
		case nc := <-p.accepted:
			if nc == nil || p.loop.closed.Load() {
				if nc != nil {
					_ = nc.Close()
				}
				continue
			}
			sc, ok := nc.(syscall.Conn)
			if !ok {
				_ = nc.Close()
				continue
			}
			raw, err := sc.SyscallConn()
			if err != nil {
				_ = nc.Close()
				continue
			}
			fd := -1
			if err := raw.Control(func(value uintptr) { fd = int(value) }); err != nil || fd < 0 {
				_ = nc.Close()
				continue
			}
			conn := &Conn{loop: p.loop, poller: p, netConn: nc, fd: fd, input: newByteRing(make([]byte, 0, defaultReadBuffer)), wake: make(chan struct{}, 1)}
			conn.cond = sync.NewCond(&conn.mu)
			event := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLRDHUP | unix.EPOLLET, Fd: int32(fd)}
			if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, event); err != nil {
				_ = nc.Close()
				continue
			}
			conn.registered = true
			p.loop.connsMu.Lock()
			p.connsMu.Lock()
			p.loop.conns[fd] = conn
			p.conns[fd] = conn
			p.connsMu.Unlock()
			p.loop.connsMu.Unlock()

			conn.workerActive.Store(true)
			if p.loop.onAccept != nil {
				if err := p.loop.onAccept(conn); err != nil {
					conn.workerActive.Store(false)
					_ = conn.Close()
					continue
				}
			}
			if !conn.closed.Load() && (conn.writePending.Load() || conn.closeAfterWritePending.Load()) {
				if err := conn.writeReady(); err != nil {
					conn.workerActive.Store(false)
					_ = conn.Close()
					continue
				}
			}
			conn.workerActive.Store(false)
		default:
			return
		}
	}
}

func (p *workerPoller) enqueue(conn *Conn) {
	select {
	case p.tasks <- conn:
	default:
		p.pendingCount.Add(1)
		p.pending = append(p.pending, conn)
	}
}

func (p *workerPoller) runWorker() {
	for {
		if p.loop.closed.Load() {
			return
		}
		select {
		case <-p.loop.stopCh:
			return
		case conn := <-p.tasks:
			if conn == nil {
				continue
			}
			if !conn.closed.Load() {
				p.loop.processWorkerOwnedConn(conn)
			} else {
				conn.scheduled.Store(false)
			}
			if conn.writeQueued.Load() || p.pendingCount.Load() > 0 {
				p.wake()
			}
		}
	}
}

func (p *workerPoller) drainPendingWrites() {
	p.writeMu.Lock()
	batch := p.writeQueue
	p.writeQueue = p.writeBatch[:0]
	p.writeBatch = batch
	p.wakeQueued = false
	p.writeMu.Unlock()
	for _, conn := range batch {
		if conn.closed.Load() {
			conn.writeQueued.Store(false)
			continue
		}
		if conn.scheduled.CompareAndSwap(false, true) {
			conn.writeQueued.Store(false)
			p.enqueue(conn)
			continue
		}
		// The current worker still owns this connection. Keep its notification
		// pending; that worker will wake the poller after releasing ownership.
		p.writeMu.Lock()
		p.writeQueue = append(p.writeQueue, conn)
		p.writeMu.Unlock()
	}
	for i := range batch {
		batch[i] = nil
	}
	p.writeBatch = batch[:0]
}

func (p *workerPoller) promotePending() {
	for len(p.pending) > 0 {
		conn := p.pending[0]
		select {
		case p.tasks <- conn:
			p.pending[0] = nil
			p.pending = p.pending[1:]
			p.pendingCount.Add(-1)
		default:
			return
		}
	}
}

func (p *workerPoller) queueWrite(conn *Conn) {
	if conn == nil || conn.closed.Load() || !conn.writeQueued.CompareAndSwap(false, true) {
		return
	}
	p.writeMu.Lock()
	p.writeQueue = append(p.writeQueue, conn)
	signal := !p.wakeQueued
	p.wakeQueued = true
	p.writeMu.Unlock()
	if signal {
		p.wake()
	}
}

func (p *workerPoller) drainWake() {
	var counter [8]byte
	for {
		if _, err := unix.Read(p.wakefd, counter[:]); err != nil {
			return
		}
	}
}

func (p *workerPoller) wake() {
	var one [8]byte
	one[0] = 1
	_, _ = unix.Write(p.wakefd, one[:])
}

func (p *workerPoller) remove(conn *Conn) {
	p.connsMu.Lock()
	if p.conns[conn.fd] == conn {
		delete(p.conns, conn.fd)
	}
	p.connsMu.Unlock()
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
