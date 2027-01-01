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

// defaultQueueDepth scales the shared dispatcher queue to the worker pool.
// A 1C pool needs enough slots for the 64 concurrent clients to avoid
// one-turn overflow goroutines; a 4C pool benefits from a moderate cushion,
// while worker-poller mode uses owner-local queues and keeps this queue small.
func defaultQueueDepth(workers int, workerPollerMode bool) int {
	if workerPollerMode || workers <= 0 {
		return 8
	}
	if workers <= 3 {
		return 24
	}
	return 8
}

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

func recordAtomicMax(value *atomic.Uint64, candidate uint64) {
	for current := value.Load(); candidate > current; current = value.Load() {
		if value.CompareAndSwap(current, candidate) {
			return
		}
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

// ReadyHandler runs after input is drained. It may retain buffered bytes and
// returns true only when a request is ready for the handler.
type ReadyHandler func(*Conn) bool

// Loop owns the listener and connection lifecycle. Its default mode uses one
// epoll dispatcher plus a bounded worker pool; worker-poller mode assigns each
// connection to one of several independent epoll loops that execute its I/O
// and handler inline without a per-request dispatcher handoff.
type Loop struct {
	epfd                   int
	wakefd                 int
	lifecycleMu            sync.RWMutex
	listener               net.Listener
	handler                Handler
	ready                  ReadyHandler
	onAccept               func(*Conn) error
	workers                int
	workerOwnedIO          bool
	workerPollerMode       bool
	perWorkerFIFO          bool
	nextHandoffWorker      atomic.Uint64
	workerTaskCount        [64]atomic.Uint64
	workerIdleWaits        [64]atomic.Uint64
	workerWakeups          [64]atomic.Uint64
	workerQueueWait        [64]atomic.Uint64
	workerQueueWaitMax     [64]atomic.Uint64
	workerQueueWaitBuckets [64][32]atomic.Uint64
	workerPollers          []*workerPoller
	nextWorkerPoller       atomic.Uint64
	nextWorkerShard        atomic.Uint64
	nextEventKey           atomic.Uint32
	connsFast              []atomic.Pointer[Conn]
	workerQueue            chan *Conn
	workerQueues           []chan *Conn
	workerPending          [][]*Conn
	workerPendingHead      []int
	workerPendingCount     []atomic.Int64
	queueDepth             int
	pendingMu              sync.Mutex
	pending                []*Conn
	pendingHead            int
	pendingCount           atomic.Int64
	overflowActive         atomic.Int64 // goroutines spawned beyond pool for burst traffic
	overflowStarted        atomic.Uint64
	maxOverflow            int64
	accepted               chan net.Conn
	connsMu                sync.RWMutex
	conns                  map[int]*Conn
	closed                 atomic.Bool
	stopCh                 chan struct{}
	serveDone              chan struct{}
	workersWG              sync.WaitGroup
	acceptWG               sync.WaitGroup
	closeOnce              sync.Once
	writeMu                sync.Mutex
	readyPending           []*Conn
	readyBatch             []*Conn
	writePending           []*Conn
	writeBatch             []*Conn
	wakePending            bool
	serveError             error
	waitCalls              atomic.Uint64
	waitEvents             atomic.Uint64
	emptyWaits             atomic.Uint64
	maxBatch               atomic.Uint64
	tasksScheduled         atomic.Uint64
	coalescedEdges         atomic.Uint64
	statsEnabled           bool
	readCalls              atomic.Uint64
	readBytes              atomic.Uint64
	writeCalls             atomic.Uint64
	writeBytes             atomic.Uint64
	writeShort             atomic.Uint64
	writeEAGAIN            atomic.Uint64
	directWriteCalls       atomic.Uint64
	directWriteShort       atomic.Uint64
	directWriteEAGAIN      atomic.Uint64
	epollCtlCalls          atomic.Uint64
	epollWaitNs            atomic.Uint64
	eventBatchNs           atomic.Uint64
	scheduleNs             atomic.Uint64
	workerQueueWaitNs      atomic.Uint64
	workerRunNs            atomic.Uint64
	workerTurns            atomic.Uint64
	queueDirect            atomic.Uint64
	queueOverflow          atomic.Uint64
	wakeWrites             atomic.Uint64
	writeQueueEnqueues     atomic.Uint64
	writeQueueCoalesced    atomic.Uint64
	writeQueueBatches      atomic.Uint64
	writeQueueBatchConns   atomic.Uint64
	writeCopyBytes         atomic.Uint64
	writeQueueWaitNs       atomic.Uint64
	eventfdWriteCalls      atomic.Uint64
	eventfdReadCalls       atomic.Uint64
	shardWaitNs            [64]atomic.Uint64
	shardWaitMaxNs         [64]atomic.Uint64
	shardRunNs             [64]atomic.Uint64
	shardRunMaxNs          [64]atomic.Uint64
	shardTurns             [64]atomic.Uint64
	shardQueueSum          [64]atomic.Uint64
	shardQueueMax          [64]atomic.Uint64
	shardQueueSamples      [64]atomic.Uint64
}

// Conn is a socket registered in its Loop. Depending on the selected mode,
// its I/O owner is the central dispatcher, a queued worker, or a dedicated
// worker poller that owns an independent epoll instance.
type connTraceContext struct{ ctx context.Context }

type Conn struct {
	loop                         *Loop
	poller                       *workerPoller
	netConn                      net.Conn
	localAddr                    net.Addr
	remoteAddr                   net.Addr
	pollKey                      int32
	eventKey                     uint32
	fd                           int
	mu                           sync.Mutex
	cond                         *sync.Cond
	input                        byteRing
	readBufferHint               int
	spare                        []byte
	readErr                      error
	readDeadline                 time.Time
	readDeadlineActive           atomic.Bool
	readTimer                    *time.Timer
	readWaiters                  atomic.Int32
	writeBuf                     []byte // worker-owned append queue under mu
	writeInFlight                []byte // immutable while dispatcher writes outside mu
	writeInFlightOff             int
	writeSpare                   []byte // reusable buffer returned after in-flight drain
	writeBytes                   int
	writePending                 atomic.Bool
	writeDeadline                time.Time
	writeDeadlineActive          atomic.Bool
	writeTimer                   *time.Timer
	clearWriteDeadlineAfterDrain bool
	writeArmed                   bool
	writeQueued                  atomic.Bool
	writeQueuedAt                atomic.Int64
	registered                   bool
	closeAfterWrite              bool
	closeAfterWritePending       atomic.Bool
	pendingReady                 atomic.Bool
	readHangupPending            atomic.Bool
	closed                       atomic.Bool
	scheduled                    atomic.Bool
	workerActive                 atomic.Bool
	workerShard                  int
	scheduledAt                  atomic.Int64
	wake                         chan struct{}
	userData                     atomic.Pointer[connUserData]
	traceContext                 atomic.Pointer[connTraceContext]
	onClose                      func()
}

// connUserData wraps the arbitrary per-connection value so the atomic pointer
// never stores a nil interface value (which would require an atomic.Value and
// carry a concrete-type invariant that can panic on mixed-type or nil stores).
type connUserData struct{ v any }

func newConnInputBuffer(fd int) (byteRing, int) {
	hint := defaultReadBuffer
	if size, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF); err == nil && size > hint {
		hint = size
	}
	if hint > MaxPooledByteRingCapacity {
		hint = MaxPooledByteRingCapacity
	}
	ring := newByteRing(make([]byte, 0, defaultReadBuffer))
	ring.growthHint = hint
	return ring, hint
}

// New creates a native event loop. A worker count of zero selects a modest
// CPU-scaled default; callers may set a limit to control active handler work.
func New(workers int) (*Loop, error) {
	fd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("epoll create: %w", err)
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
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
	workerPollerMode := os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1"
	perWorkerFIFO := os.Getenv("FRAMEWORK_EPOLL_HANDOFF") == "per-worker-fifo"
	queueDepth := defaultQueueDepth(workers, workerPollerMode)
	if configured := os.Getenv("FRAMEWORK_EPOLL_QUEUE_DEPTH"); configured != "" {
		if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed >= 1 && parsed <= 1024 {
			queueDepth = parsed
		}
	}
	// Overflow goroutines are spawned beyond the fixed pool when all pool
	// workers are busy, matching the Go net-poller's one-goroutine-per-active-
	// connection behaviour for burst traffic. The limit is workers*32 so that
	// a GOMAXPROCS=2 / workers=2 deployment can serve up to 64 concurrent
	// requests (the benchmark's default CONCURRENCY) without queueing.
	maxOverflow := int64(workers) * 32
	if maxOverflow > 256 {
		maxOverflow = 256
	}
	// Allow controlled same-runner experiments of the saturated-pool fallback.
	// An unset value preserves the production default; zero disables overflow
	// goroutines and forces all work through the bounded worker queue.
	if configured := os.Getenv("FRAMEWORK_EPOLL_MAX_OVERFLOW"); configured != "" {
		if parsed, parseErr := strconv.ParseInt(configured, 10, 64); parseErr == nil && parsed >= 0 && parsed <= 4096 {
			maxOverflow = parsed
		}
	}
	workerQueue := make(chan *Conn, workers*queueDepth)
	return &Loop{
		epfd: fd, wakefd: wakefd, workers: workers, workerQueue: workerQueue,
		queueDepth: queueDepth, maxOverflow: maxOverflow,
		workerOwnedIO:    os.Getenv("FRAMEWORK_EPOLL_WORKER_IO") == "1" || workerPollerMode,
		workerPollerMode: workerPollerMode, perWorkerFIFO: perWorkerFIFO,
		statsEnabled: os.Getenv("FRAMEWORK_EPOLL_STATS") == "1",
		accepted:     make(chan net.Conn, workers*4), conns: make(map[int]*Conn),
		connsFast:    make([]atomic.Pointer[Conn], 1<<16),
		readyPending: make([]*Conn, 0, workers*4), readyBatch: make([]*Conn, 0, workers*4),
		stopCh: make(chan struct{}), serveDone: make(chan struct{}),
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

// ServeWithHandlers separates readiness checks from protocol execution in the
// shared-dispatcher mode. Worker-poller mode invokes both on the owning poller.
// ready must be nonblocking and returns true only for complete work.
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
	if l.workerPollerMode {
		return l.serveWorkerPollers()
	}
	if l.workerOwnedIO || l.perWorkerFIFO {
		l.workerQueues = make([]chan *Conn, l.workers)
		l.workerPending = make([][]*Conn, l.workers)
		l.workerPendingHead = make([]int, l.workers)
		l.workerPendingCount = make([]atomic.Int64, l.workers)
		capacity := l.queueDepth
		if l.workerOwnedIO {
			capacity = max(1, l.queueDepth*8)
		}
		for i := range l.workerQueues {
			l.workerQueues[i] = make(chan *Conn, capacity)
			l.workersWG.Add(1)
			go l.worker(l.workerQueues[i], i)
		}
	} else {
		for i := 0; i < l.workers; i++ {
			l.workersWG.Add(1)
			go l.worker(l.workerQueue, i)
		}
	}
	l.acceptWG.Add(1)
	go l.acceptLoop()
	err := l.dispatch()
	l.shutdown()
	l.acceptWG.Wait()
	// Closing worker queues wakes idle workers. Busy workers observe l.closed
	// after their current connection turn and leave without draining backlogs.
	if len(l.workerQueues) > 0 {
		for _, queue := range l.workerQueues {
			close(queue)
		}
	} else {
		close(l.workerQueue)
	}
	l.workersWG.Wait()
	close(l.serveDone)
	l.reportStats()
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
		if l.workerPollerMode {
			if len(l.workerPollers) == 0 {
				_ = conn.Close()
				return
			}
			index := (l.nextWorkerPoller.Add(1) - 1) % uint64(len(l.workerPollers))
			poller := l.workerPollers[index]
			select {
			case poller.accepted <- conn:
				poller.wake()
			case <-l.stopCh:
				_ = conn.Close()
				return
			}
			continue
		}
		select {
		case l.accepted <- conn:
			var one [8]byte
			one[0] = 1
			_, _ = unix.Write(l.wakefd, one[:])
		case <-l.stopCh:
			_ = conn.Close()
			return
		}
	}
}

func (l *Loop) dispatch() error {
	events := make([]unix.EpollEvent, 256)
	for !l.closed.Load() {
		l.registerAccepted()
		var waitStarted time.Time
		if l.statsEnabled {
			waitStarted = time.Now()
		}
		n, err := unix.EpollWait(l.epfd, events, 100)
		if l.statsEnabled {
			l.epollWaitNs.Add(uint64(time.Since(waitStarted)))
		}
		l.recordEpollWait(n)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return err
		}
		var batchStarted time.Time
		if l.statsEnabled {
			batchStarted = time.Now()
		}
		for i := 0; i < n; i++ {
			fd := int(events[i].Fd)
			if fd == l.wakefd {
				var counter [8]byte
				for {
					if _, err := unix.Read(l.wakefd, counter[:]); err != nil {
						break
					}
					if l.statsEnabled {
						l.eventfdReadCalls.Add(1)
					}
				}
				l.registerAccepted()
				l.drainPendingTasks()
				continue
			}
			var conn *Conn
			if fd >= 0 && fd < len(l.connsFast) {
				conn = l.connsFast[fd].Load()
			} else {
				l.connsMu.RLock()
				conn = l.conns[fd]
				l.connsMu.RUnlock()
			}
			if conn == nil || conn.eventKey != uint32(events[i].Pad) {
				continue
			}
			if l.workerOwnedIO {
				if events[i].Events&unix.EPOLLRDHUP != 0 {
					conn.readHangupPending.Store(true)
				}
				if events[i].Events&(unix.EPOLLERR|unix.EPOLLHUP) != 0 {
					conn.setReadError(net.ErrClosed)
					_ = conn.Close()
					continue
				}
				l.schedule(conn)
				continue
			}
			if events[i].Events&(unix.EPOLLERR|unix.EPOLLHUP) != 0 {
				conn.setReadError(net.ErrClosed)
				_ = conn.Close()
				continue
			}
			if events[i].Events&(unix.EPOLLIN|unix.EPOLLRDHUP) != 0 {
				if err := l.readReady(conn); err != nil {
					if errors.Is(err, io.EOF) {
						// A level-triggered RDHUP remains readable forever. Remove
						// the half-closed socket from epoll, deliver EOF to its
						// serialized protocol task, and let that task finish any
						// complete request already buffered before closing it.
						conn.markReadClosed()
						conn.setReadError(io.EOF)
						l.dispatchReady(conn)
						continue
					}
					conn.setReadError(err)
					_ = conn.Close()
					continue
				}
				l.dispatchReady(conn)
			}
			if events[i].Events&unix.EPOLLOUT != 0 {
				writeReadyRegion := startTraceRegion("epoll.write.epollout-ready")
				if err := conn.writeReady(); err != nil {
					endTraceRegion(writeReadyRegion)
					_ = conn.Close()
				} else {
					endTraceRegion(writeReadyRegion)
				}
			}
		}
		if l.statsEnabled {
			l.eventBatchNs.Add(uint64(time.Since(batchStarted)))
		}
	}
	return nil
}

func (l *Loop) registerAccepted() {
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
			input, readBufferHint := newConnInputBuffer(fd)
			c := &Conn{loop: l, netConn: nc, fd: fd, input: input, readBufferHint: readBufferHint, wake: make(chan struct{}, 1)}
			c.eventKey = l.nextEventKey.Add(1)
			if c.eventKey == 0 {
				c.eventKey = l.nextEventKey.Add(1)
			}
			if l.workerOwnedIO && len(l.workerQueues) > 0 {
				c.workerShard = int((l.nextWorkerShard.Add(1) - 1) % uint64(len(l.workerQueues)))
			}
			c.cond = sync.NewCond(&c.mu)
			events := uint32(unix.EPOLLIN | unix.EPOLLRDHUP)
			if l.workerOwnedIO {
				events |= unix.EPOLLET
			}
			ev := &unix.EpollEvent{Events: events, Fd: int32(fd), Pad: int32(c.eventKey)}
			if err := unix.EpollCtl(l.epfd, unix.EPOLL_CTL_ADD, fd, ev); err != nil {
				_ = nc.Close()
				continue
			}
			l.connsMu.Lock()
			c.registered = true
			l.conns[fd] = c
			if fd >= 0 && fd < len(l.connsFast) {
				l.connsFast[fd].Store(c)
			}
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
	region := startTraceRegion("epoll.socket-read")
	defer endTraceRegion(region)
	// Hold the lock for the entire read loop. In dispatcher-owned mode the
	// connection is not yet scheduled to any worker, so no other goroutine
	// accesses the input buffer concurrently. Acquiring once instead of once
	// per syscall eliminates one lock/unlock pair per EAGAIN-terminated read.
	c.mu.Lock()
	for {
		if len(c.input.data) == 0 && cap(c.spare) > 0 {
			c.input = newByteRing(c.spare)
			c.spare = nil
		}
		free := c.input.writable()
		readRegion := startTraceRegion("epoll.read-buffer.syscall")
		if l.statsEnabled {
			l.readCalls.Add(1)
			if c.poller != nil {
				c.poller.readCalls.Add(1)
			}
		}
		n, err := unix.Read(c.fd, free)
		endTraceRegion(readRegion)
		if n > 0 {
			if l.statsEnabled {
				l.readBytes.Add(uint64(n))
				if c.poller != nil {
					c.poller.readBytes.Add(uint64(n))
				}
			}
			c.input.commitWrite(n)
			if c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
			// Dispatcher-owned mode uses level-triggered EPOLLIN, so a short read
			// indicates currently available bytes were drained. Return without an
			// extra EAGAIN probe syscall; unread bytes, if any, trigger another
			// readiness event.
			if n < len(free) {
				c.mu.Unlock()
				return nil
			}
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			c.mu.Unlock()
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				return nil
			}
			return err
		}
		if n == 0 {
			c.mu.Unlock()
			return io.EOF
		}
	}
}

// readReadyWorkerOwned consumes an edge-triggered connection while holding its
// state lock once. A short read normally means the socket's queued bytes were
// drained; when EPOLLRDHUP was reported, keep reading after a short read so a
// queued FIN is observed before the edge is consumed. The worker remains the
// exclusive I/O owner until it consumes pendingReady and releases scheduled.
func (l *Loop) readReadyWorkerOwned(c *Conn) error {
	region := startTraceRegion("epoll.socket-read")
	defer endTraceRegion(region)
	c.mu.Lock()
	readAny := false
	for {
		if len(c.input.data) == 0 && cap(c.spare) > 0 {
			c.input = newByteRing(c.spare)
			c.spare = nil
		}
		free := c.input.writable()
		readRegion := startTraceRegion("epoll.read-buffer.syscall")
		if l.statsEnabled {
			l.readCalls.Add(1)
			if c.poller != nil {
				c.poller.readCalls.Add(1)
			}
		}
		n, err := unix.Read(c.fd, free)
		endTraceRegion(readRegion)
		if n > 0 {
			if l.statsEnabled {
				l.readBytes.Add(uint64(n))
				if c.poller != nil {
					c.poller.readBytes.Add(uint64(n))
				}
			}
			c.input.commitWrite(n)
			readAny = true
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				c.readHangupPending.Store(false)
				if readAny && c.readWaiters.Load() > 0 {
					c.cond.Broadcast()
				}
				c.mu.Unlock()
				return nil
			}
			c.mu.Unlock()
			return err
		}
		if n == 0 {
			c.readHangupPending.Store(false)
			if readAny && c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
			c.mu.Unlock()
			return io.EOF
		}
		if n < len(free) && !c.readHangupPending.Load() {
			if readAny && c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
			c.mu.Unlock()
			return nil
		}
	}
}

func (l *Loop) recordEpollWait(n int) {
	l.waitCalls.Add(1)
	if n <= 0 {
		l.emptyWaits.Add(1)
		return
	}
	l.waitEvents.Add(uint64(n))
	value := uint64(n)
	for current := l.maxBatch.Load(); value > current; current = l.maxBatch.Load() {
		if l.maxBatch.CompareAndSwap(current, value) {
			break
		}
	}
}

func (l *Loop) reportStats() {
	if !l.statsEnabled {
		return
	}
	waits := l.waitCalls.Load()
	events := l.waitEvents.Load()
	average := float64(0)
	if waits > 0 {
		average = float64(events) / float64(waits)
	}
	fmt.Fprintf(os.Stderr, "epoll-stats workers=%d worker_io=%t worker_poller=%t wait_calls=%d wait_events=%d empty_waits=%d avg_batch=%.2f max_batch=%d tasks=%d coalesced_edges=%d read_calls=%d read_bytes=%d write_calls=%d write_bytes=%d write_short=%d write_eagain=%d direct_write_calls=%d direct_write_short=%d direct_write_eagain=%d epoll_ctl=%d epoll_wait_ns=%d event_batch_ns=%d schedule_ns=%d worker_queue_wait_ns=%d worker_run_ns=%d worker_turns=%d queue_direct=%d queue_overflow=%d overflow_started=%d wake_writes=%d write_queue_enqueues=%d write_queue_coalesced=%d write_queue_batches=%d write_queue_batch_conns=%d write_copy_bytes=%d write_queue_wait_ns=%d eventfd_write_calls=%d eventfd_read_calls=%d\n",
		l.workers, l.workerOwnedIO, l.workerPollerMode, waits, events, l.emptyWaits.Load(), average, l.maxBatch.Load(), l.tasksScheduled.Load(), l.coalescedEdges.Load(),
		l.readCalls.Load(), l.readBytes.Load(), l.writeCalls.Load(), l.writeBytes.Load(), l.writeShort.Load(), l.writeEAGAIN.Load(), l.directWriteCalls.Load(), l.directWriteShort.Load(), l.directWriteEAGAIN.Load(), l.epollCtlCalls.Load(),
		l.epollWaitNs.Load(), l.eventBatchNs.Load(), l.scheduleNs.Load(), l.workerQueueWaitNs.Load(), l.workerRunNs.Load(), l.workerTurns.Load(), l.queueDirect.Load(), l.queueOverflow.Load(), l.overflowStarted.Load(), l.wakeWrites.Load(), l.writeQueueEnqueues.Load(), l.writeQueueCoalesced.Load(), l.writeQueueBatches.Load(), l.writeQueueBatchConns.Load(), l.writeCopyBytes.Load(), l.writeQueueWaitNs.Load(), l.eventfdWriteCalls.Load(), l.eventfdReadCalls.Load())
	if !l.workerOwnedIO && !l.workerPollerMode {
		fmt.Fprint(os.Stderr, "epoll-worker-handoff")
		for worker := 0; worker < l.workers; worker++ {
			fmt.Fprintf(os.Stderr, " worker=%d tasks=%d park_waits=%d wakeups=%d queue_wait_ns=%d queue_wait_max_ns=%d queue_wait_log2_ns=", worker, l.workerTaskCount[worker].Load(), l.workerIdleWaits[worker].Load(), l.workerWakeups[worker].Load(), l.workerQueueWait[worker].Load(), l.workerQueueWaitMax[worker].Load())
			for bucket := range l.workerQueueWaitBuckets[worker] {
				if bucket > 0 {
					fmt.Fprint(os.Stderr, ",")
				}
				fmt.Fprint(os.Stderr, l.workerQueueWaitBuckets[worker][bucket].Load())
			}
		}
		fmt.Fprintln(os.Stderr)
	}
	if l.workerOwnedIO && len(l.workerQueues) > 0 {
		fmt.Fprint(os.Stderr, "epoll-worker-shards")
		for shard := range l.workerQueues {
			turns := l.shardTurns[shard].Load()
			wait := l.shardWaitNs[shard].Load()
			run := l.shardRunNs[shard].Load()
			depthSum := l.shardQueueSum[shard].Load()
			depthSamples := l.shardQueueSamples[shard].Load()
			depthAverage := float64(0)
			if depthSamples > 0 {
				depthAverage = float64(depthSum) / float64(depthSamples)
			}
			avgWaitUs, avgRunUs := float64(0), float64(0)
			if turns > 0 {
				avgWaitUs = float64(wait) / float64(turns) / 1000
				avgRunUs = float64(run) / float64(turns) / 1000
			}
			fmt.Fprintf(os.Stderr, " shard=%d turns=%d queue_wait_ns=%d queue_wait_avg_us=%.2f queue_wait_max_ns=%d worker_run_ns=%d worker_run_avg_us=%.2f worker_run_max_ns=%d queue_depth_avg=%.2f queue_depth_max=%d", shard, turns, wait, avgWaitUs, l.shardWaitMaxNs[shard].Load(), run, avgRunUs, l.shardRunMaxNs[shard].Load(), depthAverage, l.shardQueueMax[shard].Load())
		}
		fmt.Fprintln(os.Stderr)
	}
	if l.workerPollerMode && len(l.workerPollers) > 0 {
		fmt.Fprint(os.Stderr, "epoll-worker-pollers")
		for _, poller := range l.workerPollers {
			fmt.Fprintf(os.Stderr, " poller=%d accepted=%d active=%d max_active=%d waits=%d wait_events=%d empty_waits=%d wait_ns=%d conn_events=%d owner_turns=%d owner_run_ns=%d read_calls=%d read_bytes=%d write_calls=%d write_bytes=%d write_queue_enqueues=%d write_queue_batches=%d write_queue_batch_conns=%d wake_writes=%d wake_reads=%d",
				poller.index, poller.acceptedTotal.Load(), poller.activeConns.Load(), poller.maxActiveConns.Load(), poller.waitCalls.Load(), poller.waitEvents.Load(), poller.emptyWaits.Load(), poller.waitNs.Load(), poller.connEvents.Load(), poller.ownerTurns.Load(), poller.ownerRunNs.Load(), poller.readCalls.Load(), poller.readBytes.Load(), poller.writeCalls.Load(), poller.writeBytes.Load(), poller.writeQueueEnqueues.Load(), poller.writeQueueBatches.Load(), poller.writeQueueBatchConns.Load(), poller.wakeWrites.Load(), poller.wakeReads.Load())
		}
		fmt.Fprintln(os.Stderr)
	}
}

// enqueuePendingLocked rechecks the bounded queue while holding pendingMu.
// The first nonblocking send in schedule may fail just before a worker drains
// the queue. Without this second check, the connection is appended to pending
// after the worker's promotion pass has already observed an empty pending list,
// leaving work stranded until another connection happens to complete.
//
// The caller must hold pendingMu. pendingCount must describe the supplied
// pending slice (the per-shard count for worker-owned I/O, or the shared count
// for dispatcher-owned I/O).
func enqueuePendingLocked(queue chan *Conn, pending *[]*Conn, pendingCount *atomic.Int64, c *Conn) bool {
	if pendingCount.Load() == 0 {
		select {
		case queue <- c:
			return true
		default:
		}
	}
	*pending = append(*pending, c)
	pendingCount.Add(1)
	return false
}

func (l *Loop) schedule(c *Conn) {
	var scheduleStarted time.Time
	if l.statsEnabled {
		scheduleStarted = time.Now()
		defer func() { l.scheduleNs.Add(uint64(time.Since(scheduleStarted))) }()
	}
	if c.closed.Load() || l.closed.Load() {
		return
	}
	if !c.scheduled.CompareAndSwap(false, true) {
		if l.workerOwnedIO {
			if l.statsEnabled {
				l.coalescedEdges.Add(1)
			}
			c.pendingReady.Store(true)
		}
		return
	}
	if l.statsEnabled {
		l.tasksScheduled.Add(1)
		c.scheduledAt.Store(time.Now().UnixNano())
	}
	traceCtx := c.currentTraceContext()
	if l.workerOwnedIO && len(l.workerQueues) > 0 {
		shard := c.workerShard
		if l.workerPendingCount[shard].Load() == 0 {
			depth := uint64(len(l.workerQueues[shard]))
			if l.statsEnabled {
				l.shardQueueSum[shard].Add(depth)
				l.shardQueueSamples[shard].Add(1)
				for current := l.shardQueueMax[shard].Load(); depth > current; current = l.shardQueueMax[shard].Load() {
					if l.shardQueueMax[shard].CompareAndSwap(current, depth) {
						break
					}
				}
			}
			select {
			case l.workerQueues[shard] <- c:
				if l.statsEnabled {
					l.queueDirect.Add(1)
				}
				if traceCtx != nil {
					trace.Log(traceCtx, "epoll.queue", "owner-shard-enqueued")
				}
				return
			default:
			}
		}
		l.pendingMu.Lock()
		queued := enqueuePendingLocked(l.workerQueues[shard], &l.workerPending[shard], &l.workerPendingCount[shard], c)
		if queued {
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
		} else if l.statsEnabled {
			l.queueOverflow.Add(1)
		}
		if !queued {
			l.pendingCount.Add(1)
		}
		l.pendingMu.Unlock()
		if traceCtx != nil {
			if queued {
				trace.Log(traceCtx, "epoll.queue", "owner-shard-enqueued")
			} else {
				trace.Log(traceCtx, "epoll.queue", "owner-shard-overflow")
			}
		}
		return
	}
	if l.perWorkerFIFO && len(l.workerQueues) > 0 {
		worker := int((l.nextHandoffWorker.Add(1) - 1) % uint64(len(l.workerQueues)))
		l.pendingMu.Lock()
		queued := enqueuePendingLocked(l.workerQueues[worker], &l.workerPending[worker], &l.workerPendingCount[worker], c)
		if queued {
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
		} else if l.statsEnabled {
			l.queueOverflow.Add(1)
		}
		if !queued {
			l.pendingCount.Add(1)
		}
		l.pendingMu.Unlock()
		return
	}
	if l.pendingCount.Load() == 0 {
		select {
		case l.workerQueue <- c:
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
			if traceCtx != nil {
				trace.Log(traceCtx, "epoll.queue", "jobs-enqueued")
			}
			return
		default:
		}
	}
	// Pool is busy. Spawn an overflow goroutine rather than queueing in the
	// pending list when below the burst limit. This matches the Go net poller's
	// one-goroutine-per-active-connection behaviour so burst traffic does not
	// serialise through the two-worker pool, and avoids the pending-list mutex
	// overhead. Overflow goroutines are temporary: they exit after one request
	// turn and idle connections never hold them.
	//
	// handler and ready are captured through lifecycleMu here (held by the
	// caller thread through the initial ServeWithHandlers call site), so the
	// closure sees the fully-initialised values without a data race.
	if !l.workerOwnedIO && l.maxOverflow > 0 {
		if next := l.overflowActive.Add(1); next <= l.maxOverflow && !l.closed.Load() {
			l.lifecycleMu.RLock()
			handler := l.handler
			l.lifecycleMu.RUnlock()
			if handler == nil {
				l.overflowActive.Add(-1)
				// fall through to pending queue
			} else {
				l.overflowStarted.Add(1)
				l.workersWG.Add(1)
				go func() {
					defer l.workersWG.Done()
					defer l.overflowActive.Add(-1)
					l.processOverflowConn(c, handler)
				}()
				if traceCtx != nil {
					trace.Log(traceCtx, "epoll.queue", "overflow-goroutine")
				}
				return
			}
		} else {
			l.overflowActive.Add(-1) // undo increment; fall through to pending queue
		}
	}
	l.pendingMu.Lock()
	queued := enqueuePendingLocked(l.workerQueue, &l.pending, &l.pendingCount, c)
	if queued {
		if l.statsEnabled {
			l.queueDirect.Add(1)
		}
	} else if l.statsEnabled {
		l.queueOverflow.Add(1)
	}
	l.pendingMu.Unlock()
	if traceCtx != nil {
		if queued {
			trace.Log(traceCtx, "epoll.queue", "jobs-enqueued")
		} else {
			trace.Log(traceCtx, "epoll.queue", "overflow-enqueued")
		}
	}
}

// worker consumes the shared bounded FIFO queue. A shared queue avoids the
// per-request scan of worker shards and naturally assigns the next task to the
// first worker that becomes available.
func (l *Loop) worker(queue <-chan *Conn, workerID int) {
	defer l.workersWG.Done()
	var workerTraceCtx context.Context
	var workerTraceTask *trace.Task
	if trace.IsEnabled() {
		workerTraceCtx, workerTraceTask = trace.NewTask(context.Background(), fmt.Sprintf("epoll.worker.%d", workerID))
		defer workerTraceTask.End()
	}
	for {
		if l.closed.Load() {
			return
		}
		var first *Conn
		var ok bool
		parked := false
		select {
		case first, ok = <-queue:
		default:
			parked = true
			if l.statsEnabled && workerID >= 0 && workerID < len(l.workerIdleWaits) {
				l.workerIdleWaits[workerID].Add(1)
			}
			first, ok = <-queue
		}
		if parked && ok && l.statsEnabled && workerID >= 0 && workerID < len(l.workerWakeups) {
			l.workerWakeups[workerID].Add(1)
		}
		if !ok || first == nil || l.closed.Load() {
			return
		}
		if workerTraceCtx != nil {
			trace.Logf(workerTraceCtx, "epoll.worker", "dequeue conn_event=%d shard=%d", first.eventKey, first.workerShard)
		}
		if l.statsEnabled && workerID >= 0 && workerID < len(l.workerTaskCount) {
			l.workerTaskCount[workerID].Add(1)
			if at := first.scheduledAt.Load(); at > 0 {
				wait := uint64(time.Now().UnixNano() - at)
				l.workerQueueWait[workerID].Add(wait)
				recordAtomicMax(&l.workerQueueWaitMax[workerID], wait)
				bucket := 0
				for value := wait; value > 1 && bucket < len(l.workerQueueWaitBuckets[workerID])-1; value >>= 1 {
					bucket++
				}
				l.workerQueueWaitBuckets[workerID][bucket].Add(1)
			}
		}
		l.processWorkerConn(first, workerTraceCtx)
		if workerTraceCtx != nil {
			trace.Logf(workerTraceCtx, "epoll.worker", "turn-complete conn_event=%d shard=%d", first.eventKey, first.workerShard)
		}
		if len(l.workerQueues) > 0 && l.pendingCount.Load() > 0 {
			l.promotePending()
		}
	}
}

func (l *Loop) processWorkerConn(c *Conn, workerTraceCtx context.Context) {
	var workerStarted time.Time
	traceCtx := c.currentTraceContext()
	shard := c.workerShard
	if l.statsEnabled {
		workerStarted = time.Now()
		if queuedAt := c.scheduledAt.Swap(0); queuedAt > 0 {
			queueWait := uint64(workerStarted.UnixNano() - queuedAt)
			l.workerQueueWaitNs.Add(queueWait)
			if shard >= 0 && shard < len(l.shardWaitNs) {
				l.shardWaitNs[shard].Add(queueWait)
				recordAtomicMax(&l.shardWaitMaxNs[shard], queueWait)
			}
			if traceCtx != nil {
				trace.Logf(traceCtx, "epoll.worker", "dequeue shard=%d queue_wait_ns=%d", shard, queueWait)
			}
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "queue-wait shard=%d queue_wait_ns=%d", shard, queueWait)
			}
		}
		l.workerTurns.Add(1)
		if shard >= 0 && shard < len(l.shardTurns) {
			l.shardTurns[shard].Add(1)
		}
		defer func() {
			duration := uint64(time.Since(workerStarted))
			l.workerRunNs.Add(duration)
			if shard >= 0 && shard < len(l.shardRunNs) {
				l.shardRunNs[shard].Add(duration)
				recordAtomicMax(&l.shardRunMaxNs[shard], duration)
			}
			if traceCtx != nil {
				trace.Logf(traceCtx, "epoll.worker", "run-complete shard=%d worker_run_ns=%d", shard, duration)
			}
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "turn-run shard=%d worker_run_ns=%d", shard, duration)
			}
		}()
	}
	if l.workerOwnedIO {
		l.processWorkerOwnedConn(c)
		return
	}
	if traceCtx != nil {
		trace.Log(traceCtx, "epoll.queue", "worker-started")
	}
	if !c.closed.Load() {
		// Mark the worker active so Write() can attempt direct socket writes
		// instead of routing through the eventfd/dispatcher write-queue path.
		// This eliminates two eventfd syscalls and one dispatcher wakeup per
		// request on the common path where the socket accepts the full response.
		c.workerActive.Store(true)
		handlerRegion := startTraceRegion("epoll.worker-handler")
		err := l.handler(c)
		endTraceRegion(handlerRegion)
		if traceCtx != nil {
			trace.Log(traceCtx, "epoll.queue", "worker-finished")
		}
		// Flush any response bytes that Write() deferred (e.g. because
		// writeBuf was non-empty) before releasing the active-worker claim.
		// In the EAGAIN case, writeReady arms EPOLLOUT so the dispatcher
		// handles the remaining bytes when the socket drains.
		if !c.closed.Load() && c.writePending.Load() {
			if writeErr := c.writeReady(); writeErr != nil {
				c.workerActive.Store(false)
				_ = c.Close()
				if err == nil {
					err = writeErr
				}
			}
		}
		c.workerActive.Store(false)
		if err != nil && !errors.Is(err, ErrWouldBlock) {
			_ = c.Close()
		}
		// Safety net: if EAGAIN left pending bytes without EPOLLOUT armed
		// (should not happen with the fixed writeReady), queue write for the
		// dispatcher. Use the atomic writePending as a cheap first check.
		if !c.closed.Load() && c.writePending.Load() {
			c.mu.Lock()
			needsDispatch := c.writeBytes > 0 && !c.writeArmed
			c.mu.Unlock()
			if needsDispatch {
				c.loop.queueWrite(c)
			}
		}
	}
	c.scheduled.Store(false)
	if !c.closed.Load() {
		readErr, buffered := c.readStateUnderLock()
		if l.ready != nil {
			if readErr != nil || buffered {
				l.queueReady(c)
			}
		} else if readErr != nil {
			if !c.closePendingOutput() {
				_ = c.Close()
			}
		} else if buffered {
			l.schedule(c)
		}
	}
	l.promotePending()
}

// processOverflowConn runs the dispatcher-owned request handler for a
// connection that did not fit in the fixed worker pool. It is called from a
// temporary goroutine spawned by schedule when the pool is saturated, with
// the handler captured under lifecycleMu to avoid a data race with
// ServeWithHandlers. The implementation mirrors processWorkerConn but omits
// the stats/trace machinery that is managed by the persistent worker loop.
func (l *Loop) processOverflowConn(c *Conn, handler Handler) {
	if c.closed.Load() || l.closed.Load() {
		c.scheduled.Store(false)
		return
	}
	c.workerActive.Store(true)
	err := handler(c)
	if !c.closed.Load() && c.writePending.Load() {
		if writeErr := c.writeReady(); writeErr != nil {
			c.workerActive.Store(false)
			_ = c.Close()
			c.scheduled.Store(false)
			return
		}
	}
	c.workerActive.Store(false)
	if err != nil && !errors.Is(err, ErrWouldBlock) {
		_ = c.Close()
	}
	if !c.closed.Load() && c.writePending.Load() {
		c.mu.Lock()
		needsDispatch := c.writeBytes > 0 && !c.writeArmed
		c.mu.Unlock()
		if needsDispatch {
			c.loop.queueWrite(c)
		}
	}
	c.scheduled.Store(false)
	if !c.closed.Load() {
		readErr, buffered := c.readStateUnderLock()
		l.lifecycleMu.RLock()
		ready := l.ready
		l.lifecycleMu.RUnlock()
		if ready != nil {
			if readErr != nil || buffered {
				l.queueReady(c)
			}
		} else if readErr != nil {
			if !c.closePendingOutput() {
				_ = c.Close()
			}
		} else if buffered {
			l.schedule(c)
		}
	}
	l.promotePending()
}

// processWorkerOwnedConn keeps the complete nonblocking socket-I/O cycle on
// the worker that owns the connection task. Worker-owned modes use EPOLLET;
// the worker drains to EAGAIN and consumes any edge observed during the turn
// before releasing ownership, avoiding per-request EPOLL_CTL_MOD rearming.
func (l *Loop) processWorkerOwnedConn(c *Conn) {
	if c.closed.Load() || l.closed.Load() {
		return
	}
	c.workerActive.Store(true)
	defer func() {
		c.workerActive.Store(false)
		c.mu.Lock()
		pending := c.writeBytes > 0 && !c.writeArmed
		c.mu.Unlock()
		if pending {
			c.loop.queueWrite(c)
		}
	}()

	for {
		if err := l.readReadyWorkerOwned(c); err != nil {
			if errors.Is(err, io.EOF) {
				c.markReadClosed()
				c.setReadError(io.EOF)
			} else {
				c.setReadError(err)
				_ = c.Close()
				return
			}
		}
		if !c.closed.Load() {
			ready := l.ready == nil
			if l.ready != nil {
				ready = l.ready(c)
			}
			if ready {
				if err := l.handler(c); err != nil && !errors.Is(err, ErrWouldBlock) {
					_ = c.Close()
					return
				}
			} else if c.ReadError() != nil && !c.closePendingOutput() {
				_ = c.Close()
				return
			}
		}
		if !c.closed.Load() && c.writePending.Load() {
			if err := c.writeReady(); err != nil {
				_ = c.Close()
				return
			}
		}
		if c.closed.Load() || l.closed.Load() {
			return
		}

		// EPOLLET can deliver another edge while the worker is in the handler.
		// Consume it before releasing ownership. Clear scheduled before the
		// second check so a racing edge is either consumed here or queued anew.
		if c.pendingReady.Swap(false) {
			continue
		}
		c.scheduled.Store(false)
		if c.pendingReady.Swap(false) && c.scheduled.CompareAndSwap(false, true) {
			continue
		}
		break
	}
}

func (l *Loop) promotePending() {
	if l.closed.Load() {
		return
	}
	l.pendingMu.Lock()
	defer l.pendingMu.Unlock()
	if l.closed.Load() || l.pendingCount.Load() == 0 {
		return
	}
	if len(l.workerQueues) > 0 {
		for shard, pending := range l.workerPending {
			head := l.workerPendingHead[shard]
			for head < len(pending) {
				c := pending[head]
				if c == nil || c.closed.Load() {
					pending[head] = nil
					head++
					l.workerPendingCount[shard].Add(-1)
					l.pendingCount.Add(-1)
					continue
				}
				queued := false
				select {
				case l.workerQueues[shard] <- c:
					if l.statsEnabled {
						l.queueDirect.Add(1)
					}
					queued = true
				default:
				}
				if !queued {
					break
				}
				pending[head] = nil
				head++
				l.workerPendingCount[shard].Add(-1)
				l.pendingCount.Add(-1)
			}
			l.workerPendingHead[shard] = head
			if head == len(pending) {
				l.workerPending[shard] = pending[:0]
				l.workerPendingHead[shard] = 0
			} else if head > 1024 && head*2 >= len(pending) {
				l.workerPending[shard] = append(pending[:0], pending[head:]...)
				l.workerPendingHead[shard] = 0
			}
		}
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
		select {
		case l.workerQueue <- c:
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
		default:
			return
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
	ok := c.input.size > 0
	c.mu.Unlock()
	return ok
}

// readStateUnderLock returns the read error and whether input is buffered
// in one mutex acquisition, reducing lock overhead on the post-handler path.
func (c *Conn) readStateUnderLock() (err error, buffered bool) {
	c.mu.Lock()
	err = c.readErr
	buffered = c.input.size > 0
	c.mu.Unlock()
	return
}

// Read implements io.Reader over the connection-owned input buffer.
func (c *Conn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.input.size == 0 && c.readErr == nil && !c.closed.Load() {
		c.readWaiters.Add(1)
		c.cond.Wait()
		c.readWaiters.Add(-1)
	}
	if c.input.size > 0 {
		return c.input.readInto(p), nil
	}
	if c.readErr != nil {
		return 0, c.readErr
	}
	return 0, net.ErrClosed
}

// TakeBuffered transfers buffered input to the serialized protocol worker.
// Contiguous data is transferred without copying; wrapped ring data is
// linearized once because the current HTTP parser consumes a contiguous slice.
// Returned storage can be passed to RecycleBuffer for reuse.
func (c *Conn) TakeBuffered() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.input.take()
	if len(c.input.data) == 0 && cap(c.spare) > 0 {
		c.input = newByteRing(c.spare)
		c.input.growthHint = c.readBufferHint
		c.spare = nil
	}
	return out
}

// AcquireBuffer obtains a pooled, power-of-two buffer for request framing.
func (c *Conn) AcquireBuffer(required int) []byte {
	return acquireByteRingStorage(required)
}

func (c *Conn) RecycleBuffer(buf []byte) {
	if cap(buf) > 64<<10 {
		releaseByteRingStorage(buf)
		return
	}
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
	n := c.input.readInto(dst)
	c.mu.Unlock()
	return n
}

// SetContext associates protocol state with this connection. It is set during
// the first worker callback and thereafter owned by the serialized handler.
func (c *Conn) SetContext(v any) { c.userData.Store(&connUserData{v}) }
func (c *Conn) Context() any {
	if w := c.userData.Load(); w != nil {
		return w.v
	}
	return nil
}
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
	n := c.input.size
	c.mu.Unlock()
	return n
}

func (c *Conn) appendBuffered(dst []byte) []byte {
	c.mu.Lock()
	dst = c.input.appendTo(dst)
	c.mu.Unlock()
	return dst
}

// Write sends directly when called by the current worker owner, otherwise it
// copies p into a bounded output queue drained by the owning event loop.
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
	// When a worker is active (either worker-owned-IO or dispatcher-owned with
	// direct-write enabled), try the socket write immediately before copying
	// into the async queue. This eliminates the eventfd/dispatcher roundtrip
	// on the common path where the socket accepts the full response at once.
	if c.workerActive.Load() && c.writeBytes == 0 &&
		len(c.writeBuf) == 0 && len(c.writeInFlight) == 0 {
		for {
			writeRegion := startTraceRegion("epoll.output.direct-write")
			if c.loop.statsEnabled {
				c.loop.directWriteCalls.Add(1)
				c.loop.writeCalls.Add(1)
				if c.poller != nil {
					c.poller.writeCalls.Add(1)
				}
			}
			n, writeErr := unix.Write(c.fd, p)
			endTraceRegion(writeRegion)
			if n > 0 && c.loop.statsEnabled {
				c.loop.writeBytes.Add(uint64(n))
				if c.poller != nil {
					c.poller.writeBytes.Add(uint64(n))
				}
			}
			if errors.Is(writeErr, unix.EINTR) {
				continue
			}
			wrote := n
			if wrote < 0 {
				wrote = 0
			}
			if writeErr == nil && wrote == total {
				if traceCtx != nil {
					trace.Logf(traceCtx, "epoll.output", "direct-bytes=%d", wrote)
				}
				return total, nil
			}
			if writeErr != nil && !errors.Is(writeErr, unix.EAGAIN) && !errors.Is(writeErr, unix.EWOULDBLOCK) {
				return wrote, writeErr
			}
			if writeErr != nil && c.loop.statsEnabled {
				c.loop.directWriteEAGAIN.Add(1)
				c.loop.writeEAGAIN.Add(1)
			}
			if wrote == 0 && writeErr == nil {
				return 0, io.ErrNoProgress
			}
			remaining := p[wrote:]
			if wrote > 0 && wrote < total && c.loop.statsEnabled {
				c.loop.directWriteShort.Add(1)
				c.loop.writeShort.Add(1)
			}
			appendRegion := startTraceRegion("epoll.output.append-copy")
			c.writeBuf = append(c.writeBuf, remaining...)
			if c.loop.statsEnabled {
				c.loop.writeCopyBytes.Add(uint64(len(remaining)))
			}
			endTraceRegion(appendRegion)
			c.writeBytes += len(remaining)
			c.writePending.Store(true)
			c.armWriteTimerLocked()
			if traceCtx != nil {
				trace.Logf(traceCtx, "epoll.output", "direct-partial=%d/%d", wrote, total)
			}
			return total, nil
		}
	}
	appendRegion := startTraceRegion("epoll.output.append-copy")
	c.writeBuf = append(c.writeBuf, p...)
	if c.loop.statsEnabled {
		c.loop.writeCopyBytes.Add(uint64(total))
	}
	endTraceRegion(appendRegion)
	if traceCtx != nil {
		trace.Logf(traceCtx, "epoll.output", "queued-bytes=%d", total)
	}
	c.writeBytes += total
	c.armWriteTimerLocked()
	// Worker-owned I/O and dispatcher-owned workers both drain this queue
	// directly via writeReady() before releasing the connection. The legacy
	// dispatcher wakeup path is only used when no worker holds the write lock.
	if !c.workerActive.Load() {
		c.loop.queueWrite(c)
	}
	return total, nil
}

func (c *Conn) modifyEventsLocked(writable bool) error {
	events := uint32(0)
	if !c.closeAfterWrite {
		events = unix.EPOLLIN | unix.EPOLLRDHUP
	}
	if c.poller != nil || c.loop.workerOwnedIO {
		events |= unix.EPOLLET
	}
	if writable {
		events |= unix.EPOLLOUT
	}
	op := unix.EPOLL_CTL_MOD
	if !c.registered {
		op = unix.EPOLL_CTL_ADD
	}
	epfd := c.loop.epfd
	if c.poller != nil {
		epfd = c.poller.epfd
	}
	if events == 0 {
		if c.registered {
			_ = unix.EpollCtl(epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
			c.registered = false
		}
		return nil
	}
	eventFD := int32(c.fd)
	eventPad := int32(c.eventKey)
	if c.poller != nil {
		eventFD = c.pollKey
		eventPad = 0
	}
	if c.loop.statsEnabled {
		c.loop.epollCtlCalls.Add(1)
	}
	if err := unix.EpollCtl(epfd, op, c.fd, &unix.EpollEvent{Events: events, Fd: eventFD, Pad: eventPad}); err != nil {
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
	c.closeAfterWritePending.Store(true)
	epfd := c.loop.epfd
	if c.poller != nil {
		epfd = c.poller.epfd
	}
	if c.registered {
		_ = unix.EpollCtl(epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
		c.registered = false
	}
	c.mu.Unlock()
}

// writeReady handles short writes and EAGAIN. It runs on the current socket
// owner; only the legacy mode delegates queued output to the central dispatcher.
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
				c.writePending.Store(false)
				closeAfterWrite := c.closeAfterWrite && c.writeBytes == 0
				if c.writeBytes == 0 {
					if c.clearWriteDeadlineAfterDrain {
						c.writeDeadline = time.Time{}
						c.writeDeadlineActive.Store(false)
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
		if c.loop.statsEnabled {
			c.loop.writeCalls.Add(1)
			if c.poller != nil {
				c.poller.writeCalls.Add(1)
			}
		}
		n, err := unix.Write(c.fd, remaining)
		endTraceRegion(writeRegion)

		if n > 0 {
			if c.loop.statsEnabled {
				c.loop.writeBytes.Add(uint64(n))
				if c.poller != nil {
					c.poller.writeBytes.Add(uint64(n))
				}
			}
			if n < len(remaining) {
				if c.loop.statsEnabled {
					c.loop.writeShort.Add(1)
				}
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
				if c.loop.statsEnabled {
					c.loop.writeEAGAIN.Add(1)
				}
				eagainRegion := startTraceRegion("epoll.write.eagain")
				endTraceRegion(eagainRegion)
				if traceCtx := c.currentTraceContext(); traceCtx != nil {
					trace.Log(traceCtx, "epoll.output", "write-eagain")
				}
				if !c.writeArmed {
					// Always arm EPOLLOUT on backpressure so the dispatcher can
					// retry via the EPOLLOUT event regardless of which goroutine
					// (dispatcher or worker) encountered the socket backpressure.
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
			c.writePending.Store(false)
			closeAfterWrite := c.closeAfterWrite
			if c.clearWriteDeadlineAfterDrain {
				c.writeDeadline = time.Time{}
				c.writeDeadlineActive.Store(false)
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
	if c != nil && c.poller != nil {
		c.poller.queueWrite(c)
		return
	}
	if c == nil || c.closed.Load() {
		return
	}
	if !c.writeQueued.CompareAndSwap(false, true) {
		if l.statsEnabled {
			l.writeQueueCoalesced.Add(1)
		}
		return
	}
	if l.statsEnabled {
		l.writeQueueEnqueues.Add(1)
		c.writeQueuedAt.Store(time.Now().UnixNano())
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
	if l.statsEnabled {
		l.wakeWrites.Add(1)
	}
	var one [8]byte
	one[0] = 1
	if l.statsEnabled {
		l.eventfdWriteCalls.Add(1)
	}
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
	// Swap the pending slices with the previous batch buffers instead of
	// copying every queued connection into a second slice. Producers append to
	// the now-detached pending buffers while the dispatcher drains this batch.
	l.writeMu.Lock()
	readyBatch := l.readyPending
	l.readyPending = l.readyBatch[:0]
	l.readyBatch = readyBatch
	writeBatch := l.writePending
	l.writePending = l.writeBatch[:0]
	l.writeBatch = writeBatch
	l.wakePending = false
	l.writeMu.Unlock()

	if l.statsEnabled && len(writeBatch) > 0 {
		l.writeQueueBatches.Add(1)
		l.writeQueueBatchConns.Add(uint64(len(writeBatch)))
	}
	for _, c := range writeBatch {
		if l.statsEnabled {
			if queuedAt := c.writeQueuedAt.Swap(0); queuedAt != 0 {
				if waited := time.Now().UnixNano() - queuedAt; waited > 0 {
					l.writeQueueWaitNs.Add(uint64(waited))
				}
			}
		}
		c.writeQueued.Store(false)
		if c.closed.Load() {
			continue
		}
		if l.workerOwnedIO && len(l.workerQueues) > 0 {
			// The dispatcher only transfers deferred output to the connection's
			// owner shard. Socket writes remain serialized with that worker's
			// read/handler turn, including EAGAIN and EPOLLOUT retries.
			l.schedule(c)
			continue
		}
		if err := c.writeReady(); err != nil {
			_ = c.Close()
		}
	}
	for _, c := range readyBatch {
		l.dispatchReady(c)
	}

	// Clear pointer slots only after processing, then make these buffers
	// available for the next swap. This also prevents completed connections
	// from being retained by the reusable batch capacity.
	for i := range readyBatch {
		readyBatch[i] = nil
	}
	for i := range writeBatch {
		writeBatch[i] = nil
	}
	// Batch buffers are dispatcher-owned; producers only touch the pending
	// slices under writeMu, so resetting these detached buffers needs no lock.
	l.readyBatch = readyBatch[:0]
	l.writeBatch = writeBatch[:0]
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
	c.closeAfterWritePending.Store(true)
	c.mu.Unlock()
	return nil
}

func (c *Conn) LocalAddr() net.Addr {
	if c.localAddr != nil {
		return c.localAddr
	}
	if c.netConn != nil {
		return c.netConn.LocalAddr()
	}
	return nil
}

func (c *Conn) RemoteAddr() net.Addr {
	if c.remoteAddr != nil {
		return c.remoteAddr
	}
	if c.netConn != nil {
		return c.netConn.RemoteAddr()
	}
	return nil
}
func (c *Conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

// SetReadDeadline is owned by the native loop rather than the Go runtime
// poller. Accepted sockets are read exclusively through epoll, so registering
// a second runtime-poller deadline for every RequestCtx would add needless
// poller bookkeeping and split deadline ownership across two event loops.
func (c *Conn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return net.ErrClosed
	}
	c.readDeadline = t
	c.readDeadlineActive.Store(!t.IsZero())
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	expired := !t.IsZero() && !time.Now().Before(t)
	if expired {
		if c.readErr == nil {
			c.readErr = os.ErrDeadlineExceeded
		}
		c.cond.Broadcast()
	} else if !t.IsZero() {
		delay := time.Until(t)
		c.readTimer = time.AfterFunc(delay, func() {
			c.mu.Lock()
			expired := !c.closed.Load() && !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline)
			if expired {
				if c.readErr == nil {
					c.readErr = os.ErrDeadlineExceeded
				}
				c.cond.Broadcast()
			}
			c.mu.Unlock()
			if expired {
				_ = c.Close()
			}
		})
	}
	c.mu.Unlock()
	if expired {
		_ = c.Close()
	}
	return nil
}

// ReadDeadlineActive and WriteDeadlineActive let the HTTP adapter avoid
// taking the connection mutex merely to clear a deadline that was never set.
func (c *Conn) ReadDeadlineActive() bool  { return c.readDeadlineActive.Load() }
func (c *Conn) WriteDeadlineActive() bool { return c.writeDeadlineActive.Load() }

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
	c.writeDeadlineActive.Store(!c.writeDeadline.IsZero())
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
	if c.readErr == nil {
		c.readErr = net.ErrClosed
	}
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	c.writeBuf = nil
	c.writeInFlight = nil
	c.writeInFlightOff = 0
	c.writeSpare = nil
	c.writeBytes = 0
	c.writePending.Store(false)
	c.closeAfterWritePending.Store(false)
	callback := c.onClose
	c.onClose = nil
	c.cond.Broadcast()
	c.mu.Unlock()
	var err error
	if c.netConn != nil {
		err = c.netConn.Close()
	} else {
		err = unix.Close(c.fd)
	}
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
	if c.poller == nil && c.fd >= 0 && c.fd < len(l.connsFast) && l.connsFast[c.fd].Load() == c {
		l.connsFast[c.fd].Store(nil)
	}
	l.connsMu.Unlock()
	epfd := l.epfd
	if c.poller != nil {
		c.poller.remove(c)
		epfd = c.poller.epfd
	}
	_ = unix.EpollCtl(epfd, unix.EPOLL_CTL_DEL, c.fd, nil)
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
		close(l.stopCh)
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
		for _, poller := range l.workerPollers {
			poller.wake()
		}
		_ = unix.Close(l.epfd)
		_ = unix.Close(l.wakefd)
	})
}
