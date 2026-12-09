//go:build linux

// Package epoll implements the Linux socket I/O side of the framework's
// native transport reactor. It deliberately has no dependency on third-party pollers.
package epoll

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/trace"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	defaultReadBuffer   = 4 << 10
	maxQueuedWriteBytes = 16 << 20
)

func startTraceRegion(name string) *trace.Region {
	if !trace.IsEnabled() {
		return nil
	}
	return trace.StartRegion(context.Background(), name)
}

func endTraceRegion(region *trace.Region) {
	if region != nil {
		region.End()
	}
}

// ErrWouldBlock asks the scheduler to resume this connection on its next read event.
var ErrWouldBlock = errors.New("epoll: more input required")

// Handler runs on a bounded worker. It must not wait for network input: consume
// what is currently buffered and return ErrWouldBlock when more bytes are
// needed. The loop will resume it on the next read-ready event. Conn.Read is
// retained for compatibility with io.Reader consumers, but blocks a worker and
// must not be used for request parsing or body reads.
type Handler func(*Conn) error

// ReadyHandler runs on the event dispatcher after input is drained. It may
// retain buffered bytes and returns true only when a worker task is ready.
type ReadyHandler func(*Conn) bool

// Loop owns one epoll instance, one event dispatcher, and a bounded worker
// pool. Read readiness is coalesced per connection: at most one queued/running
// handler task exists for a connection, regardless of the number of EPOLLIN
// notifications received while it is active.
type Loop struct {
	epfd         int
	wakefd       int
	lifecycleMu  sync.RWMutex
	acceptMu     sync.Mutex
	listener     net.Listener
	handler      Handler
	ready        ReadyHandler
	onAccept     func(*Conn) error
	workers      int
	batchSize    int
	batchBudget  time.Duration
	workerQueues []chan *Conn
	workerBusy   []atomic.Bool
	queueDepth   int
	nextWorker   atomic.Uint64
	pendingMu    sync.Mutex
	pending      []*Conn
	pendingHead  int
	pendingCount atomic.Int64
	accepted     chan net.Conn
	connsMu      sync.RWMutex
	conns        map[int]*Conn
	closed       atomic.Bool
	serveDone    chan struct{}
	workersWG    sync.WaitGroup
	acceptWG     sync.WaitGroup
	closeOnce    sync.Once
	writeMu      sync.Mutex
	drainMu      sync.Mutex
	readyPending []*Conn
	readyBatch   []*Conn
	writePending []*Conn
	writeBatch   []*Conn
	wakePending  bool
	serveError   error
}

// Conn is a socket registered in its Loop. The event dispatcher owns socket
// reads and writes; application workers consume buffered input and enqueue
// output without waiting for peer backpressure.
type connTraceContext struct{ ctx context.Context }

type Conn struct {
	loop                         *Loop
	netConn                      net.Conn
	fd                           int
	eventMu                      sync.Mutex
	mu                           sync.Mutex
	cond                         *sync.Cond
	input                        []byte
	spare                        []byte
	readOff                      int
	readErr                      error
	readWaiters                  atomic.Int32
	writeBuf                     []byte // worker-owned append queue under mu
	writeInFlight                []byte // immutable while dispatcher writes outside mu
	writeInFlightOff             int
	writeSpare                   []byte // reusable buffer returned after in-flight drain
	writeBytes                   int
	writeDeadline                time.Time
	writeTimer                   *time.Timer
	clearWriteDeadlineAfterDrain bool
	writeArmed                   bool
	writeQueued                  atomic.Bool
	registered                   bool
	closeAfterWrite              bool
	closed                       atomic.Bool
	scheduled                    atomic.Bool
	wake                         chan struct{}
	userData                     any
	traceContext                 atomic.Pointer[connTraceContext]
	onClose                      func()
}

// New creates a native event loop. A worker count of zero selects a modest
// CPU-scaled default; callers may set a limit to control active handler work.
func New(workers int) (*Loop, error) {
	fd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("epoll create: %w", err)
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0) * 4
		if workers < 4 {
			workers = 4
		}
	}
	batchSize := 2
	if configured := os.Getenv("FRAMEWORK_EPOLL_BATCH"); configured != "" {
		if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed >= 1 && parsed <= 32 {
			batchSize = parsed
		}
	}
	batchBudget := 25 * time.Microsecond
	if configured := os.Getenv("FRAMEWORK_EPOLL_BATCH_BUDGET_US"); configured != "" {
		if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed >= 1 && parsed <= 1000 {
			batchBudget = time.Duration(parsed) * time.Microsecond
		}
	}
	wakefd, err := unix.Eventfd(0, unix.EFD_CLOEXEC|unix.EFD_NONBLOCK)
	if err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("epoll eventfd: %w", err)
	}
	if err := unix.EpollCtl(fd, unix.EPOLL_CTL_ADD, wakefd, &unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(wakefd)}); err != nil {
		_ = unix.Close(wakefd)
		_ = unix.Close(fd)
		return nil, fmt.Errorf("epoll register eventfd: %w", err)
	}
	queueDepth := 8
	if configured := os.Getenv("FRAMEWORK_EPOLL_QUEUE_DEPTH"); configured != "" {
		if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed >= 1 && parsed <= 1024 {
			queueDepth = parsed
		}
	}
	workerQueues := make([]chan *Conn, workers)
	for i := range workerQueues {
		workerQueues[i] = make(chan *Conn, queueDepth)
	}
	return &Loop{
		epfd: fd, wakefd: wakefd, workers: workers, batchSize: batchSize, batchBudget: batchBudget, workerQueues: workerQueues,
		workerBusy: make([]atomic.Bool, workers), queueDepth: queueDepth,
		accepted: make(chan net.Conn, workers*4), conns: make(map[int]*Conn),
		readyPending: make([]*Conn, 0, workers*4), readyBatch: make([]*Conn, 0, workers*4),
		serveDone: make(chan struct{}),
	}, nil
}

// Serve blocks until the listener is closed or a permanent poller error occurs.
func (l *Loop) Serve(listener net.Listener, handler Handler) error {
	return l.ServeWithOnAccept(listener, nil, handler)
}

// ServeWithOnAccept runs onAccept on the dispatcher when a socket is accepted,
// before registering it for request events. It is intended for small,
// nonblocking connection bookkeeping; HTTP work belongs in handler.
func (l *Loop) ServeWithOnAccept(listener net.Listener, onAccept func(*Conn) error, handler Handler) error {
	return l.ServeWithHandlers(listener, onAccept, nil, handler)
}

// ServeWithHandlers separates dispatcher-owned readiness checks from worker
// execution. ready must be nonblocking and returns true only for complete work.
func (l *Loop) ServeWithHandlers(listener net.Listener, onAccept func(*Conn) error, ready ReadyHandler, handler Handler) error {
	if listener == nil || handler == nil {
		return errors.New("epoll: listener and handler are required")
	}
	if l.handler != nil {
		return errors.New("epoll: loop already serving")
	}
	l.lifecycleMu.Lock()
	l.listener, l.handler, l.ready, l.onAccept = listener, handler, ready, onAccept
	l.lifecycleMu.Unlock()
	for i := 0; i < l.workers; i++ {
		l.workersWG.Add(1)
		go l.worker(i, l.workerQueues[i])
	}
	l.acceptWG.Add(1)
	go l.acceptLoop()
	dispatchers := runtime.GOMAXPROCS(0)
	if dispatchers > 4 {
		dispatchers = 4
	}
	if dispatchers > l.workers {
		dispatchers = l.workers
	}
	if dispatchers < 1 {
		dispatchers = 1
	}
	var dispatchWG sync.WaitGroup
	dispatchErr := make(chan error, dispatchers)
	for i := 0; i < dispatchers; i++ {
		dispatchWG.Add(1)
		go func() {
			defer dispatchWG.Done()
			dispatchErr <- l.dispatch()
		}()
	}
	err := <-dispatchErr
	l.shutdown()
	dispatchWG.Wait()
	l.acceptWG.Wait()
	for _, queue := range l.workerQueues {
		// Wake idle workers without putting a select on their steady-state
		// receive path. Busy workers observe l.closed after their current task.
		select {
		case queue <- nil:
		default:
		}
	}
	l.workersWG.Wait()
	close(l.serveDone)
	if errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EBADF) {
		return nil
	}
	return err
}

func (l *Loop) acceptLoop() {
	defer l.acceptWG.Done()
	for {
		conn, err := l.listener.Accept()
		if err != nil {
			if l.closed.Load() {
				return
			}
			if errors.Is(err, net.ErrClosed) {
				// Match net.Listener/SERVE semantics when the owner closes the
				// listener directly instead of calling Reactor.Shutdown.
				l.shutdown()
				return
			}
			time.Sleep(time.Millisecond)
			continue
		}
		select {
		case l.accepted <- conn:
			var one [8]byte
			one[0] = 1
			_, _ = unix.Write(l.wakefd, one[:])
		case <-l.serveDone:
			_ = conn.Close()
			return
		}
	}
}

func (l *Loop) dispatch() error {
	events := make([]unix.EpollEvent, 256)
	for !l.closed.Load() {
		l.registerAccepted()
		n, err := unix.EpollWait(l.epfd, events, 100)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return err
		}
		for i := 0; i < n; i++ {
			fd := int(events[i].Fd)
			if fd == l.wakefd {
				var counter [8]byte
				for {
					if _, err := unix.Read(l.wakefd, counter[:]); err != nil {
						break
					}
				}
				l.registerAccepted()
				l.drainPendingTasks()
				continue
			}
			l.connsMu.RLock()
			conn := l.conns[fd]
			l.connsMu.RUnlock()
			if conn == nil {
				continue
			}
			l.handleConnEvent(conn, events[i].Events)
		}
	}
	return nil
}

// handleConnEvent serializes readiness callbacks for one connection. Multiple
// dispatchers may receive the same level-triggered event from the shared epoll
// fd, but protocol readiness checks must never run concurrently for that Conn.
func (l *Loop) handleConnEvent(conn *Conn, mask uint32) {
	conn.eventMu.Lock()
	defer conn.eventMu.Unlock()
	if conn.closed.Load() {
		return
	}
	if mask&(unix.EPOLLERR|unix.EPOLLHUP) != 0 {
		conn.setReadError(net.ErrClosed)
		_ = conn.Close()
		return
	}
	if mask&(unix.EPOLLIN|unix.EPOLLRDHUP) != 0 {
		if err := l.readReady(conn); err != nil {
			if errors.Is(err, io.EOF) {
				// A level-triggered RDHUP remains readable forever. Remove the
				// half-closed socket, deliver EOF, and finish buffered requests.
				conn.markReadClosed()
				conn.setReadError(io.EOF)
				l.dispatchReady(conn)
				return
			}
			conn.setReadError(err)
			_ = conn.Close()
			return
		}
		l.dispatchReady(conn)
	}
	if mask&unix.EPOLLOUT != 0 {
		writeReadyRegion := startTraceRegion("epoll.write.epollout-ready")
		if err := conn.writeReady(); err != nil {
			endTraceRegion(writeReadyRegion)
			_ = conn.Close()
		} else {
			endTraceRegion(writeReadyRegion)
		}
	}
}

func (l *Loop) registerAccepted() {
	l.acceptMu.Lock()
	defer l.acceptMu.Unlock()
	for {
		select {
		case nc := <-l.accepted:
			if nc == nil {
				return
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
			if err = raw.Control(func(v uintptr) { fd = int(v) }); err != nil || fd < 0 {
				_ = nc.Close()
				continue
			}
			c := &Conn{loop: l, netConn: nc, fd: fd, input: make([]byte, 0, defaultReadBuffer), wake: make(chan struct{}, 1)}
			c.cond = sync.NewCond(&c.mu)
			ev := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLRDHUP, Fd: int32(fd)}
			if err := unix.EpollCtl(l.epfd, unix.EPOLL_CTL_ADD, fd, ev); err != nil {
				_ = nc.Close()
				continue
			}
			l.connsMu.Lock()
			c.registered = true
			l.conns[fd] = c
			l.connsMu.Unlock()
			if l.onAccept != nil {
				if err := l.onAccept(c); err != nil {
					_ = c.Close()
					continue
				}
			}
		default:
			return
		}
	}
}

func (l *Loop) readReady(c *Conn) error {
	var region *trace.Region
	if trace.IsEnabled() {
		region = trace.StartRegion(context.Background(), "epoll.socket-read")
	}
	defer func() {
		if region != nil {
			region.End()
		}
	}()
	for {
		c.mu.Lock()
		if c.readOff > 0 {
			if c.readOff == len(c.input) {
				c.input = c.input[:0]
				c.readOff = 0
			} else if c.readOff >= len(c.input)/2 || len(c.input) == cap(c.input) {
				compactRegion := startTraceRegion("epoll.read-buffer.compact")
				copy(c.input, c.input[c.readOff:])
				endTraceRegion(compactRegion)
				c.input = c.input[:len(c.input)-c.readOff]
				c.readOff = 0
			}
		}
		if len(c.input) == 0 && cap(c.input) == 0 && cap(c.spare) > 0 {
			c.input = c.spare[:0]
			c.spare = nil
		}
		if len(c.input) == cap(c.input) {
			growRegion := startTraceRegion("epoll.read-buffer.grow")
			newCap := cap(c.input) * 2
			if newCap < defaultReadBuffer {
				newCap = defaultReadBuffer
			}
			if newCap == 0 {
				newCap = defaultReadBuffer
			}
			next := make([]byte, len(c.input), newCap)
			copy(next, c.input)
			c.input = next
			endTraceRegion(growRegion)
		}
		if cap(c.input) == 0 {
			c.input = make([]byte, 0, defaultReadBuffer)
		}
		free := c.input[len(c.input):cap(c.input)]
		readRegion := startTraceRegion("epoll.read-buffer.syscall")
		n, err := unix.Read(c.fd, free)
		endTraceRegion(readRegion)
		if n > 0 {
			c.input = c.input[:len(c.input)+n]
			if c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
		}
		c.mu.Unlock()
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.EOF
		}
	}
}

func (l *Loop) schedule(c *Conn) {
	if c.closed.Load() || l.closed.Load() || !c.scheduled.CompareAndSwap(false, true) {
		return
	}
	traceCtx := c.currentTraceContext()
	if l.pendingCount.Load() == 0 {
		if l.enqueueLeastLoaded(c) {
			if traceCtx != nil {
				trace.Log(traceCtx, "epoll.queue", "jobs-enqueued")
			}
			return
		}
	}
	l.pendingMu.Lock()
	l.pending = append(l.pending, c)
	l.pendingCount.Add(1)
	l.pendingMu.Unlock()
	if traceCtx != nil {
		trace.Log(traceCtx, "epoll.queue", "overflow-enqueued")
	}
}

// enqueueLeastLoaded directs a task to the least-loaded worker shard. A busy
// worker counts as one unit even when its channel is empty, so a long-running
// handler does not attract more work while another worker is idle.
func (l *Loop) enqueueLeastLoaded(c *Conn) bool {
	start := int(l.nextWorker.Add(1)-1) % len(l.workerQueues)
	best := -1
	bestLoad := int(^uint(0) >> 1)
	for offset := 0; offset < len(l.workerQueues); offset++ {
		index := (start + offset) % len(l.workerQueues)
		load := len(l.workerQueues[index])
		if l.workerBusy[index].Load() {
			load++
		}
		if load < bestLoad {
			best, bestLoad = index, load
		}
	}
	if best < 0 {
		return false
	}
	select {
	case l.workerQueues[best] <- c:
		return true
	default:
		// Queue occupancy may change between the load sample and send. Try
		// the remaining shards in rotating order rather than overflowing early.
	}
	for offset := 1; offset < len(l.workerQueues); offset++ {
		index := (best + offset) % len(l.workerQueues)
		select {
		case l.workerQueues[index] <- c:
			return true
		default:
		}
	}
	return false
}

func (l *Loop) worker(index int, queue <-chan *Conn) {
	defer l.workersWG.Done()
	for {
		if l.closed.Load() {
			return
		}
		first := <-queue
		if first == nil || l.closed.Load() {
			return
		}
		l.workerBusy[index].Store(true)
		batchDeadline := time.Now().Add(l.batchBudget)
		l.processWorkerConn(first)
		stop := false
		for n := 1; n < l.batchSize && time.Now().Before(batchDeadline) && !l.closed.Load(); n++ {
			// This worker is the queue's only receiver, so a positive len is a
			// stable indication that the following receive will not block.
			if len(queue) == 0 {
				break
			}
			next := <-queue
			if next == nil || l.closed.Load() {
				stop = true
				break
			}
			l.processWorkerConn(next)
		}
		l.workerBusy[index].Store(false)
		if stop || l.closed.Load() {
			return
		}
	}
}

func (l *Loop) processWorkerConn(c *Conn) {
	traceCtx := c.currentTraceContext()
	if traceCtx != nil {
		trace.Log(traceCtx, "epoll.queue", "worker-started")
	}
	if !c.closed.Load() {
		handlerRegion := startTraceRegion("epoll.worker-handler")
		err := l.handler(c)
		endTraceRegion(handlerRegion)
		if traceCtx != nil {
			trace.Log(traceCtx, "epoll.queue", "worker-finished")
		}
		if err != nil && !errors.Is(err, ErrWouldBlock) {
			_ = c.Close()
		}
	}
	c.scheduled.Store(false)
	if !c.closed.Load() {
		if l.ready != nil {
			if c.ReadError() != nil || c.hasBufferedInput() {
				l.queueReady(c)
			}
		} else if c.ReadError() != nil {
			if !c.closePendingOutput() {
				_ = c.Close()
			}
		} else if c.hasBufferedInput() {
			l.schedule(c)
		}
	}
	l.promotePending()
}

func (l *Loop) promotePending() {
	if l.closed.Load() || l.pendingCount.Load() == 0 {
		return
	}
	l.pendingMu.Lock()
	defer l.pendingMu.Unlock()
	if l.closed.Load() {
		return
	}
	for l.pendingHead < len(l.pending) {
		c := l.pending[l.pendingHead]
		if c == nil || c.closed.Load() {
			l.pending[l.pendingHead] = nil
			l.pendingHead++
			l.pendingCount.Add(-1)
			continue
		}
		if !l.enqueueLeastLoaded(c) {
			break
		}
		if traceCtx := c.currentTraceContext(); traceCtx != nil {
			trace.Log(traceCtx, "epoll.queue", "overflow-promoted")
		}
		l.pending[l.pendingHead] = nil
		l.pendingHead++
		l.pendingCount.Add(-1)
	}
	if l.pendingHead == len(l.pending) {
		l.pending = l.pending[:0]
		l.pendingHead = 0
	} else if l.pendingHead > 1024 && l.pendingHead*2 >= len(l.pending) {
		l.pending = append(l.pending[:0], l.pending[l.pendingHead:]...)
		l.pendingHead = 0
	}
}

// SetTraceContext associates an optional runtime-trace task with this connection.
// It is used only for diagnostic queue and output events.
func (c *Conn) SetTraceContext(ctx context.Context) {
	if ctx == nil {
		c.traceContext.Store(nil)
		return
	}
	c.traceContext.Store(&connTraceContext{ctx: ctx})
}

func (c *Conn) currentTraceContext() context.Context {
	if value := c.traceContext.Load(); value != nil {
		return value.ctx
	}
	return nil
}

func (c *Conn) setReadError(err error) {
	c.mu.Lock()
	if c.readErr == nil {
		c.readErr = err
	}
	c.cond.Broadcast()
	c.mu.Unlock()
}

func (c *Conn) hasBufferedInput() bool {
	c.mu.Lock()
	ok := c.readOff < len(c.input)
	c.mu.Unlock()
	return ok
}

// Read implements io.Reader over the connection-owned input buffer.
func (c *Conn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.readOff == len(c.input) && c.readErr == nil && !c.closed.Load() {
		c.readWaiters.Add(1)
		c.cond.Wait()
		c.readWaiters.Add(-1)
	}
	if c.readOff < len(c.input) {
		n := copy(p, c.input[c.readOff:])
		c.readOff += n
		if c.readOff == len(c.input) {
			c.input = c.input[:0]
			c.readOff = 0
		}
		return n, nil
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	return 0, net.ErrClosed
}

// TakeBuffered transfers ownership of all currently buffered bytes to the
// serialized protocol worker without copying. The previous worker buffer can
// be returned with RecycleBuffer for reuse by the next socket read cycle.
func (c *Conn) TakeBuffered() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readOff == 0 {
		out := c.input
		c.input = c.spare[:0]
		c.spare = nil
		return out
	}
	copyRegion := startTraceRegion("epoll.read-buffer.take-copy")
	out := append([]byte(nil), c.input[c.readOff:]...)
	endTraceRegion(copyRegion)
	c.input = c.input[:0]
	c.readOff = 0
	return out
}

func (c *Conn) RecycleBuffer(buf []byte) {
	if cap(buf) < defaultReadBuffer {
		return
	}
	c.mu.Lock()
	if cap(buf) > cap(c.spare) {
		c.spare = buf[:0]
	}
	c.mu.Unlock()
}

// ReadAvailable copies currently buffered bytes without blocking.
func (c *Conn) ReadAvailable(dst []byte) int {
	c.mu.Lock()
	n := copy(dst, c.input[c.readOff:])
	c.readOff += n
	if c.readOff == len(c.input) {
		c.input = c.input[:0]
		c.readOff = 0
	}
	c.mu.Unlock()
	return n
}

// SetContext associates protocol state with this connection. It is set during
// the first worker callback and thereafter owned by the serialized handler.
func (c *Conn) SetContext(v any) { c.mu.Lock(); c.userData = v; c.mu.Unlock() }
func (c *Conn) Context() any     { c.mu.Lock(); v := c.userData; c.mu.Unlock(); return v }
func (c *Conn) SetCloseCallback(fn func()) {
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		if fn != nil {
			fn()
		}
		return
	}
	c.onClose = fn
	c.mu.Unlock()
}

func (c *Conn) ReadError() error { c.mu.Lock(); err := c.readErr; c.mu.Unlock(); return err }

func (c *Conn) Buffered() int {
	c.mu.Lock()
	n := len(c.input) - c.readOff
	c.mu.Unlock()
	return n
}

func (c *Conn) appendBuffered(dst []byte) []byte {
	c.mu.Lock()
	dst = append(dst, c.input[c.readOff:]...)
	c.readOff = len(c.input)
	c.input = c.input[:0]
	c.readOff = 0
	c.mu.Unlock()
	return dst
}

// Write copies p into the connection's bounded output queue. The epoll
// dispatcher drains it on EPOLLOUT; callers never wait for peer read progress.
func (c *Conn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	total := len(p)
	traceCtx := c.currentTraceContext()
	lockWait := startTraceRegion("epoll.output.mutex-wait")
	c.mu.Lock()
	endTraceRegion(lockWait)
	lockHold := startTraceRegion("epoll.output.mutex-held")
	defer func() { endTraceRegion(lockHold); c.mu.Unlock() }()
	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
		return 0, os.ErrDeadlineExceeded
	}
	if total > maxQueuedWriteBytes-c.writeBytes {
		return 0, errors.New("epoll: output queue limit exceeded")
	}
	appendRegion := startTraceRegion("epoll.output.append-copy")
	c.writeBuf = append(c.writeBuf, p...)
	endTraceRegion(appendRegion)
	if traceCtx != nil {
		trace.Logf(traceCtx, "epoll.output", "queued-bytes=%d", total)
	}
	c.writeBytes += total
	c.armWriteTimerLocked()
	// Wake the dispatcher through the loop's coalesced eventfd path. Only
	// arm EPOLLOUT if the socket actually applies backpressure (EAGAIN).
	c.loop.queueWrite(c)
	return total, nil
}

func (c *Conn) modifyEventsLocked(writable bool) error {
	events := uint32(0)
	if !c.closeAfterWrite {
		events = unix.EPOLLIN | unix.EPOLLRDHUP
	}
	if writable {
		events |= unix.EPOLLOUT
	}
	op := unix.EPOLL_CTL_MOD
	if !c.registered {
		op = unix.EPOLL_CTL_ADD
	}
	if events == 0 {
		if c.registered {
			_ = unix.EpollCtl(c.loop.epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
			c.registered = false
		}
		return nil
	}
	if err := unix.EpollCtl(c.loop.epfd, op, c.fd, &unix.EpollEvent{Events: events, Fd: int32(c.fd)}); err != nil {
		return err
	}
	c.registered = true
	return nil
}

// markReadClosed removes read readiness after FIN while retaining the socket
// so a complete request already buffered can still receive its response.
func (c *Conn) markReadClosed() {
	c.mu.Lock()
	c.closeAfterWrite = true
	if c.registered {
		_ = unix.EpollCtl(c.loop.epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
		c.registered = false
	}
	c.mu.Unlock()
}

// writeReady is called only by the event dispatcher. It handles short writes
// and EAGAIN, and removes EPOLLOUT interest once the queue has drained.
func (c *Conn) armWriteTimerLocked() {
	if c.writeDeadline.IsZero() || c.writeBytes == 0 {
		return
	}
	delay := time.Until(c.writeDeadline)
	if delay <= 0 {
		go c.Close()
		return
	}
	if c.writeTimer == nil {
		c.writeTimer = time.AfterFunc(delay, func() {
			c.mu.Lock()
			expired := c.writeBytes > 0 && !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline)
			c.mu.Unlock()
			if expired {
				_ = c.Close()
			}
		})
	} else {
		c.writeTimer.Reset(delay)
	}
}

func (c *Conn) writeReady() error {
	region := startTraceRegion("epoll.socket-write")
	defer endTraceRegion(region)
	for {
		lockWait := startTraceRegion("epoll.write.mutex-wait")
		c.mu.Lock()
		endTraceRegion(lockWait)
		lockHold := startTraceRegion("epoll.write.mutex-held")
		if c.closed.Load() {
			endTraceRegion(lockHold)
			c.mu.Unlock()
			return net.ErrClosed
		}
		if len(c.writeInFlight) == 0 {
			if len(c.writeBuf) == 0 {
				closeAfterWrite := c.closeAfterWrite && c.writeBytes == 0
				if c.writeBytes == 0 {
					if c.clearWriteDeadlineAfterDrain {
						c.writeDeadline = time.Time{}
						c.clearWriteDeadlineAfterDrain = false
					}
					if c.writeTimer != nil {
						c.writeTimer.Stop()
						c.writeTimer = nil
					}
					if c.writeArmed {
						if err := c.modifyEventsLocked(false); err != nil {
							endTraceRegion(lockHold)
							c.mu.Unlock()
							return err
						}
						c.writeArmed = false
					}
				}
				endTraceRegion(lockHold)
				c.mu.Unlock()
				if closeAfterWrite {
					return c.Close()
				}
				return nil
			}
			c.writeInFlight = c.writeBuf
			c.writeInFlightOff = 0
			c.writeBuf = c.writeSpare[:0]
			c.writeSpare = nil
		}

		// Accepted sockets are nonblocking. Keep the connection lock across
		// this single write so queue offsets and the in-flight buffer can be
		// updated without a second lock/unlock round trip. EAGAIN releases the
		// lock before waiting for the next EPOLLOUT notification.
		remaining := c.writeInFlight[c.writeInFlightOff:]
		writeRegion := startTraceRegion("epoll.write.syscall")
		n, err := unix.Write(c.fd, remaining)
		endTraceRegion(writeRegion)

		if n > 0 {
			if n < len(remaining) {
				shortWriteRegion := startTraceRegion("epoll.write.short-write")
				endTraceRegion(shortWriteRegion)
				if traceCtx := c.currentTraceContext(); traceCtx != nil {
					trace.Logf(traceCtx, "epoll.output", "short-write=%d/%d", n, len(remaining))
				}
			}
			c.writeInFlightOff += n
			c.writeBytes -= n
		}
		if c.writeInFlightOff == len(c.writeInFlight) {
			if cap(c.writeInFlight) <= 64<<10 {
				c.writeSpare = c.writeInFlight[:0]
			}
			c.writeInFlight = nil
			c.writeInFlightOff = 0
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				endTraceRegion(lockHold)
				c.mu.Unlock()
				continue
			}
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				eagainRegion := startTraceRegion("epoll.write.eagain")
				endTraceRegion(eagainRegion)
				if traceCtx := c.currentTraceContext(); traceCtx != nil {
					trace.Log(traceCtx, "epoll.output", "write-eagain")
				}
				if !c.writeArmed {
					if armErr := c.modifyEventsLocked(true); armErr != nil {
						endTraceRegion(lockHold)
						c.mu.Unlock()
						return armErr
					}
					c.writeArmed = true
				}
				endTraceRegion(lockHold)
				c.mu.Unlock()
				return nil
			}
			endTraceRegion(lockHold)
			c.mu.Unlock()
			return err
		}
		if n == 0 {
			endTraceRegion(lockHold)
			c.mu.Unlock()
			return io.ErrNoProgress
		}

		// The common case is a single successful write that drains the entire
		// response. Finish that transition while still holding the lock instead
		// of unlocking and immediately reacquiring it just to discover an empty
		// queue and remove EPOLLOUT interest.
		if len(c.writeInFlight) == 0 && len(c.writeBuf) == 0 && c.writeBytes == 0 {
			closeAfterWrite := c.closeAfterWrite
			if c.clearWriteDeadlineAfterDrain {
				c.writeDeadline = time.Time{}
				c.clearWriteDeadlineAfterDrain = false
			}
			if c.writeTimer != nil {
				c.writeTimer.Stop()
				c.writeTimer = nil
			}
			if c.writeArmed {
				if err := c.modifyEventsLocked(false); err != nil {
					endTraceRegion(lockHold)
					c.mu.Unlock()
					return err
				}
				c.writeArmed = false
			}
			endTraceRegion(lockHold)
			c.mu.Unlock()
			if closeAfterWrite {
				return c.Close()
			}
			return nil
		}
		endTraceRegion(lockHold)
		c.mu.Unlock()
	}
}

func (l *Loop) queueReady(c *Conn) {
	if c == nil || c.closed.Load() {
		return
	}
	l.writeMu.Lock()
	l.readyPending = append(l.readyPending, c)
	signal := !l.wakePending
	l.wakePending = true
	l.writeMu.Unlock()
	if signal {
		l.wakeDispatcher()
	}
}

// queueWrite coalesces pending output notifications per connection. Normal
// writes use the existing eventfd wakeup; EPOLLOUT is reserved for sockets
// that returned EAGAIN and therefore need kernel-driven retry notification.
func (l *Loop) queueWrite(c *Conn) {
	if c == nil || c.closed.Load() || !c.writeQueued.CompareAndSwap(false, true) {
		return
	}
	l.writeMu.Lock()
	l.writePending = append(l.writePending, c)
	signal := !l.wakePending
	l.wakePending = true
	l.writeMu.Unlock()
	if signal {
		l.wakeDispatcher()
	}
}

func (l *Loop) wakeDispatcher() {
	var one [8]byte
	one[0] = 1
	_, _ = unix.Write(l.wakefd, one[:])
}

func (l *Loop) dispatchReady(c *Conn) {
	if c == nil || c.closed.Load() || c.scheduled.Load() {
		return
	}
	if l.ready == nil {
		l.schedule(c)
		return
	}
	if l.ready(c) {
		l.schedule(c)
		return
	}
	if c.ReadError() != nil && !c.closePendingOutput() {
		_ = c.Close()
	}
}

func (l *Loop) drainPendingTasks() {
	// Multiple goroutines may wait on the shared epoll fd. Only one drains
	// the coalesced eventfd queues at a time; other dispatchers keep handling
	// socket readiness instead of contending on the queue lock.
	l.drainMu.Lock()
	defer l.drainMu.Unlock()
	l.writeMu.Lock()
	readyBatch := l.readyBatch[:0]
	readyBatch = append(readyBatch, l.readyPending...)
	for i := range l.readyPending {
		l.readyPending[i] = nil
	}
	l.readyPending = l.readyPending[:0]
	l.readyBatch = readyBatch
	writeBatch := l.writeBatch[:0]
	writeBatch = append(writeBatch, l.writePending...)
	for i := range l.writePending {
		l.writePending[i] = nil
	}
	l.writePending = l.writePending[:0]
	l.writeBatch = writeBatch
	l.wakePending = false
	l.writeMu.Unlock()
	for _, c := range writeBatch {
		c.writeQueued.Store(false)
		if c.closed.Load() {
			continue
		}
		if err := c.writeReady(); err != nil {
			_ = c.Close()
		}
	}
	for _, c := range readyBatch {
		l.dispatchReady(c)
	}
	l.writeMu.Lock()
	for i := range l.readyBatch {
		l.readyBatch[i] = nil
	}
	l.readyBatch = l.readyBatch[:0]
	for i := range l.writeBatch {
		l.writeBatch[i] = nil
	}
	l.writeBatch = l.writeBatch[:0]
	l.writeMu.Unlock()
}

func (c *Conn) closePendingOutput() bool {
	c.mu.Lock()
	pending := c.closeAfterWrite && c.writeBytes > 0
	c.mu.Unlock()
	return pending
}

// CloseAfterWrite closes the socket once queued response bytes have drained.
// It is used for HTTP Connection: close and protocol-error responses.
func (c *Conn) CloseAfterWrite() error {
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return nil
	}
	if c.writeBytes == 0 {
		c.mu.Unlock()
		return c.Close()
	}
	c.closeAfterWrite = true
	c.mu.Unlock()
	return nil
}

func (c *Conn) LocalAddr() net.Addr  { return c.netConn.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr { return c.netConn.RemoteAddr() }
func (c *Conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}
func (c *Conn) SetReadDeadline(t time.Time) error { return c.netConn.SetReadDeadline(t) }
func (c *Conn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	if t.IsZero() && c.writeBytes > 0 {
		// Flush is asynchronous: retain the active deadline until queued bytes
		// drain, rather than clearing it when the handler returns.
		c.clearWriteDeadlineAfterDrain = true
	} else {
		c.writeDeadline = t
		c.clearWriteDeadlineAfterDrain = false
	}
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.armWriteTimerLocked()
	c.mu.Unlock()
	return nil
}

// Close unregisters the descriptor and wakes any worker blocked in Read.
func (c *Conn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.loop.remove(c)
	c.mu.Lock()
	c.readErr = net.ErrClosed
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.writeBuf = nil
	c.writeInFlight = nil
	c.writeInFlightOff = 0
	c.writeSpare = nil
	c.writeBytes = 0
	callback := c.onClose
	c.onClose = nil
	c.cond.Broadcast()
	c.mu.Unlock()
	err := c.netConn.Close()
	if callback != nil {
		callback()
	}
	return err
}

func (l *Loop) remove(c *Conn) {
	l.connsMu.Lock()
	if l.conns[c.fd] == c {
		delete(l.conns, c.fd)
	}
	l.connsMu.Unlock()
	_ = unix.EpollCtl(l.epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
	c.setReadError(net.ErrClosed)
}

// Shutdown stops accepting work and closes all registered connections.
func (l *Loop) Shutdown(ctx context.Context) error {
	l.shutdown()
	select {
	case <-l.serveDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Loop) shutdown() {
	l.closeOnce.Do(func() {
		l.closed.Store(true)
		l.lifecycleMu.RLock()
		listener := l.listener
		l.lifecycleMu.RUnlock()
		if listener != nil {
			_ = listener.Close()
		}
		l.connsMu.RLock()
		all := make([]*Conn, 0, len(l.conns))
		for _, c := range l.conns {
			all = append(all, c)
		}
		l.connsMu.RUnlock()
		for _, c := range all {
			_ = c.Close()
		}
		_ = unix.Close(l.epfd)
		_ = unix.Close(l.wakefd)
	})
}
