//go:build linux

package epoll

import (
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// workerPoller owns an independent epoll instance and a shard-local task
// queue. Its workers own complete connection turns; readiness and deferred
// writes are handed only within the same shard.
type workerPoller struct {
	loop       *Loop
	epfd       int
	wakefd     int
	accepted   chan net.Conn
	taskQueues []chan *Conn
	nextWorker atomic.Uint32
	workersWG  sync.WaitGroup
	workers    int
	connsMu    sync.RWMutex
	conns      map[int]*Conn
	writeMu    sync.Mutex
	writeQueue []*Conn
	writeBatch []*Conn
	wakeQueued bool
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
	}, nil
}

func (l *Loop) serveWorkerPollers() error {
	pollerCount := l.workers
	if pollerCount < 1 {
		pollerCount = 1
	}
	// Keep two independent connection workers behind each poller. This lets
	// the event loop continue draining readiness while another connection in
	// the same shard is in its handler or socket syscall.
	workersPerPoller := min(2, max(1, runtime.GOMAXPROCS(0)))
	pollers := make([]*workerPoller, 0, pollerCount)
	for i := 0; i < pollerCount; i++ {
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
		poller.workers = workersPerPoller
		poller.taskQueues = make([]chan *Conn, workersPerPoller)
		for worker := range poller.taskQueues {
			capacity := l.queueDepth * 8 / workersPerPoller
			if capacity < 1 {
				capacity = 1
			}
			poller.taskQueues[worker] = make(chan *Conn, capacity)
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
	var pollersWG sync.WaitGroup
	for _, poller := range pollers {
		for _, queue := range poller.taskQueues {
			poller.workersWG.Add(1)
			go poller.worker(queue)
		}
		pollersWG.Add(1)
		go func(p *workerPoller) {
			defer pollersWG.Done()
			if err := p.run(); err != nil && !l.closed.Load() {
				select {
				case pollerErrors <- err:
				default:
				}
			}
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
	// Poller loops close their local task queues; drain each shard's worker
	// before reporting the loop stopped.
	pollersWG.Wait()
	for _, poller := range pollers {
		poller.workersWG.Wait()
	}
	close(l.serveDone)
	l.reportStats()
	if errors.Is(serveErr, net.ErrClosed) || errors.Is(serveErr, syscall.EBADF) {
		return nil
	}
	return serveErr
}

func (p *workerPoller) run() error {
	defer func() {
		for _, queue := range p.taskQueues {
			close(queue)
		}
	}()
	defer unix.Close(p.wakefd)
	defer unix.Close(p.epfd)
	events := make([]unix.EpollEvent, 256)
	for !p.loop.closed.Load() {
		p.registerAccepted()
		n, err := unix.EpollWait(p.epfd, events, 100)
		p.loop.recordEpollWait(n)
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
				continue
			}
			p.connsMu.RLock()
			conn := p.conns[fd]
			p.connsMu.RUnlock()
			if conn == nil || conn.closed.Load() {
				continue
			}
			if !conn.scheduled.CompareAndSwap(false, true) {
				conn.pendingReady.Store(true)
				continue
			}
			if !p.enqueue(conn) {
				return nil
			}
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

func (p *workerPoller) enqueue(conn *Conn) bool {
	if len(p.taskQueues) == 0 {
		return false
	}
	start := int(p.nextWorker.Add(1)-1) % len(p.taskQueues)
	for offset := range p.taskQueues {
		queue := p.taskQueues[(start+offset)%len(p.taskQueues)]
		select {
		case queue <- conn:
			return true
		default:
		}
	}
	select {
	case p.taskQueues[start] <- conn:
		return true
	case <-p.loop.stopCh:
		return false
	}
}

func (p *workerPoller) worker(queue <-chan *Conn) {
	defer p.workersWG.Done()
	for conn := range queue {
		p.loop.processWorkerOwnedConn(conn)
	}
}

// queueWrite hands deferred output back to the poller that owns this socket.
// One eventfd notification covers the whole pending batch.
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

func (p *workerPoller) drainPendingWrites() {
	p.writeMu.Lock()
	batch := p.writeQueue
	p.writeQueue = p.writeBatch[:0]
	p.writeBatch = batch
	p.wakeQueued = false
	p.writeMu.Unlock()
	for _, conn := range batch {
		conn.writeQueued.Store(false)
		if conn.closed.Load() || !conn.scheduled.CompareAndSwap(false, true) {
			continue
		}
		if !p.enqueue(conn) {
			return
		}
	}
	for i := range batch {
		batch[i] = nil
	}
	p.writeBatch = batch[:0]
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
