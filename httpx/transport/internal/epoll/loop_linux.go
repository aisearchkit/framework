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
	rmetrics "runtime/metrics"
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

// threadCPUTime samples CLOCK_THREAD_CPUTIME_ID for the current OS thread.
// Callers compare TID before and after a measured region and discard samples
// if the goroutine migrated, avoiding a false CPU-time delta across threads.
func threadCPUTime() (int, uint64, bool) {
	tid := unix.Gettid()
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_THREAD_CPUTIME_ID, &ts); err != nil {
		return tid, 0, false
	}
	return tid, uint64(ts.Sec)*uint64(time.Second) + uint64(ts.Nsec), true
}

func recordAtomicMax(value *atomic.Uint64, candidate uint64) {
	for current := value.Load(); candidate > current; current = value.Load() {
		if value.CompareAndSwap(current, candidate) {
			return
		}
	}
}

const (
	writeMuReadyQueue = iota
	writeMuSingleWrite
	writeMuBatchWrite
	writeMuDrain
	writeMuCarry
	writeMuKinds
)

var writeMuKindNames = [writeMuKinds]string{"ready_queue", "single_write", "batch_write", "dispatcher_drain", "dispatcher_carry"}

type writeMuLockSample struct {
	acquired time.Time
	waitNs   uint64
}

// lockWriteMu records acquisition delay only when the dedicated diagnostic
// switch is enabled. unlockWriteMu publishes measurements after releasing the
// mutex so diagnostic atomics do not inflate the measured critical section.
func (l *Loop) lockWriteMu(kind int) writeMuLockSample {
	if !l.lockStatsEnabled {
		l.writeMu.Lock()
		return writeMuLockSample{}
	}
	started := time.Now()
	l.writeMu.Lock()
	acquired := time.Now()
	return writeMuLockSample{acquired: acquired, waitNs: uint64(acquired.Sub(started))}
}

func (l *Loop) unlockWriteMu(kind int, sample writeMuLockSample) {
	if !l.lockStatsEnabled || sample.acquired.IsZero() {
		l.writeMu.Unlock()
		return
	}
	held := uint64(time.Since(sample.acquired))
	l.writeMu.Unlock()
	l.writeMuWaitNs[kind].Add(sample.waitNs)
	l.writeMuSamples[kind].Add(1)
	recordAtomicMax(&l.writeMuWaitMaxNs[kind], sample.waitNs)
	recordLatencyBucket(&l.writeMuWaitHistogram[kind], sample.waitNs)
	l.writeMuHoldNs[kind].Add(held)
	recordAtomicMax(&l.writeMuHoldMaxNs[kind], held)
	recordLatencyBucket(&l.writeMuHoldHistogram[kind], held)
}

// ErrWouldBlock asks the scheduler to resume this connection on its next read event.
var ErrWouldBlock = errors.New("epoll: more input required")

// ErrYield asks a worker-poller owner to resume already-buffered protocol work
// in a later fair scheduling slice without waiting for another EPOLLET edge.
var ErrYield = errors.New("epoll: yield owner turn")

// Handler runs on a bounded worker. It must not wait for network input: consume
// what is currently buffered and return ErrWouldBlock when more bytes are
// needed. The loop will resume it on the next read-ready event. Conn.Read is
// retained for compatibility with io.Reader consumers, but blocks a worker and
// must not be used for request parsing or body reads.
type Handler func(*Conn) error

// ReadyHandler runs after input is drained. It may retain buffered bytes and
// returns true only when a request is ready for the handler.
type ReadyHandler func(*Conn) bool

const workerLatencyBuckets = 32

type workerTimingStats struct {
	queueWaitHistogram       [workerLatencyBuckets]atomic.Uint64
	workerRunHistogram       [workerLatencyBuckets]atomic.Uint64
	scheduleHistogram        [workerLatencyBuckets]atomic.Uint64
	writeQueueHistogram      [workerLatencyBuckets]atomic.Uint64
	readyQueueHistogram      [workerLatencyBuckets]atomic.Uint64
	writeBatchHistogram      [workerLatencyBuckets]atomic.Uint64
	scheduleToEnqueueNs      atomic.Uint64
	channelWaitNs            atomic.Uint64
	handoffNs                atomic.Uint64
	scheduleToEnqueueSamples atomic.Uint64
	channelWaitSamples       atomic.Uint64
	handoffSamples           atomic.Uint64
	queueDepthSum            atomic.Uint64
	queueDepthSamples        atomic.Uint64
	queueDepthMax            atomic.Uint64
	tasksByID                [64]atomic.Uint64
	waitByID                 [64]atomic.Uint64
	runNsByID                [64]atomic.Uint64
	schedLatencyBuckets      []float64
	schedLatencyBase         []uint64
}

// Loop owns the listener and connection lifecycle. Its default mode uses one
// epoll dispatcher plus a bounded worker pool; worker-poller mode assigns each
// connection to one of several independent epoll loops that execute its I/O
// and handler inline without a per-request dispatcher handoff.
type Loop struct {
	writeBatchLimit         int
	workerSubmitBatchSize   int
	epfd                    int
	wakefd                  int
	lifecycleMu             sync.RWMutex
	listener                net.Listener
	handler                 Handler
	ready                   ReadyHandler
	onAccept                func(*Conn) error
	workers                 int
	workerOwnedIO           bool
	workerDirectWriteBodies bool
	workerPollerMode        bool
	runtimeHandoff          bool
	workerPollers           []*workerPoller
	workerPollerLimit       atomic.Int32
	workerPollerStart       func(*workerPoller)
	nextWorkerPoller        atomic.Uint64
	nextWorkerShard         atomic.Uint64
	nextEventKey            atomic.Uint32
	connsFast               []atomic.Pointer[Conn]
	workerQueue             chan *Conn
	workerQueues            []chan *Conn
	workerPending           [][]*Conn
	workerPendingHead       []int
	workerPendingCount      []atomic.Int64
	queueDepth              int
	pendingMu               sync.Mutex
	pending                 []*Conn
	pendingHead             int
	pendingCount            atomic.Int64
	accepted                chan net.Conn
	connsMu                 sync.RWMutex
	conns                   map[int]*Conn
	closed                  atomic.Bool
	stopCh                  chan struct{}
	serveDone               chan struct{}
	workersWG               sync.WaitGroup
	acceptWG                sync.WaitGroup
	closeOnce               sync.Once
	writeMu                 sync.Mutex
	// lockStatsEnabled is an opt-in focused diagnostic independent of
	// statsEnabled; it measures writeMu contention and Dispatcher batch delay.
	lockStatsEnabled              bool
	writeMuWaitNs                 [5]atomic.Uint64
	writeMuHoldNs                 [5]atomic.Uint64
	writeMuSamples                [5]atomic.Uint64
	writeMuWaitMaxNs              [5]atomic.Uint64
	writeMuHoldMaxNs              [5]atomic.Uint64
	writeMuWaitHistogram          [5][workerLatencyBuckets]atomic.Uint64
	writeMuHoldHistogram          [5][workerLatencyBuckets]atomic.Uint64
	dispatchWriteNs               atomic.Uint64
	dispatchWriteSamples          atomic.Uint64
	dispatchWriteHistogram        [workerLatencyBuckets]atomic.Uint64
	dispatcherDrainNs             atomic.Uint64
	dispatcherDrainSamples        atomic.Uint64
	dispatcherDrainHistogram      [workerLatencyBuckets]atomic.Uint64
	dispatcherDrainWriteCount     atomic.Uint64
	dispatcherDrainWriteMax       atomic.Uint64
	dispatcherSocketDelayNs       atomic.Uint64
	dispatcherSocketSamples       atomic.Uint64
	dispatcherSocketHistogram     [workerLatencyBuckets]atomic.Uint64
	dispatcherAfterWakeDelayNs    atomic.Uint64
	dispatcherAfterWakeSamples    atomic.Uint64
	dispatcherAfterWakeHistogram  [workerLatencyBuckets]atomic.Uint64
	dispatcherBeforeWakeDelayNs   atomic.Uint64
	dispatcherBeforeWakeSamples   atomic.Uint64
	dispatcherBeforeWakeHistogram [workerLatencyBuckets]atomic.Uint64
	readyPending                  []*Conn
	readyBatch                    []*Conn
	writePending                  []*Conn
	writeBatch                    []*Conn
	wakePending                   bool
	serveError                    error
	waitCalls                     atomic.Uint64
	waitEvents                    atomic.Uint64
	emptyWaits                    atomic.Uint64
	maxBatch                      atomic.Uint64
	tasksScheduled                atomic.Uint64
	coalescedEdges                atomic.Uint64
	statsEnabled                  bool
	cpuStatsEnabled               bool
	readCalls                     atomic.Uint64
	readBytes                     atomic.Uint64
	readEAGAIN                    atomic.Uint64
	readEINTR                     atomic.Uint64
	readShort                     atomic.Uint64
	readSyscallNs                 atomic.Uint64
	readSyscallSamples            atomic.Uint64
	workerReadShortReturns        atomic.Uint64
	workerReadEAGAINReturns       atomic.Uint64
	workerReadinessDeferred       atomic.Uint64
	readSizeHistogram             [8]atomic.Uint64
	readBufferGrowCalls           atomic.Uint64
	readBufferGrowCopyBytes       atomic.Uint64
	readBufferPeekCopyCalls       atomic.Uint64
	readBufferPeekCopyBytes       atomic.Uint64
	readBufferTakeCopyCalls       atomic.Uint64
	readBufferTakeCopyBytes       atomic.Uint64
	writeCalls                    atomic.Uint64
	writeBytes                    atomic.Uint64
	writeShort                    atomic.Uint64
	writeEAGAIN                   atomic.Uint64
	writeSyscallNs                atomic.Uint64
	writeSyscallSamples           atomic.Uint64
	writeSyscallLatency           [workerLatencyBuckets]atomic.Uint64
	writeSyscallCPUNs             atomic.Uint64
	writeSyscallOffCPUNs          atomic.Uint64
	writeSyscallOffCPULatency     [workerLatencyBuckets]atomic.Uint64
	writeSyscallCPUSamples        atomic.Uint64
	writeSyscallCPUMigrations     atomic.Uint64
	writeSyscallCPULatency        [workerLatencyBuckets]atomic.Uint64
	writeSyscallBytes             atomic.Uint64
	writeSyscallShort             atomic.Uint64
	writeSyscallEAGAIN            atomic.Uint64
	directWriteCalls              atomic.Uint64
	directWriteShort              atomic.Uint64
	directWriteEAGAIN             atomic.Uint64
	epollCtlCalls                 atomic.Uint64
	epollWaitNs                   atomic.Uint64
	eventBatchNs                  atomic.Uint64
	pollerWaitNs                  atomic.Uint64
	pollerEventLoopNs             atomic.Uint64
	pollerLookupNs                atomic.Uint64
	pollerConnTurnNs              atomic.Uint64
	pollerReadPhaseNs             atomic.Uint64
	pollerReadyPhaseNs            atomic.Uint64
	pollerHandlerPhaseNs          atomic.Uint64
	pollerWritePhaseNs            atomic.Uint64
	pollerReleasePhaseNs          atomic.Uint64
	pollerSocketEvents            atomic.Uint64
	pollerWakeEvents              atomic.Uint64
	pollerStaleEvents             atomic.Uint64
	pollerConnTurns               atomic.Uint64
	pollerReadPhases              atomic.Uint64
	pollerReadyPhases             atomic.Uint64
	pollerHandlerPhases           atomic.Uint64
	pollerWritePhases             atomic.Uint64
	scheduleNs                    atomic.Uint64
	workerQueueWaitNs             atomic.Uint64
	workerRunNs                   atomic.Uint64
	workerTurns                   atomic.Uint64
	workerTiming                  workerTimingStats
	queueDirect                   atomic.Uint64
	queueOverflow                 atomic.Uint64
	wakeWrites                    atomic.Uint64
	eventfdWriteEAGAIN            atomic.Uint64
	eventfdWriteErrors            atomic.Uint64
	readyQueueEnqueues            atomic.Uint64
	readyQueueDepthMax            atomic.Uint64
	readyQueueWaitNs              atomic.Uint64
	writeBatchDurationNs          atomic.Uint64
	writeBatchDurationMaxNs       atomic.Uint64
	writeQueueDepthMax            atomic.Uint64
	writeQueueEnqueues            atomic.Uint64
	writeQueueCoalesced           atomic.Uint64
	writeQueueBatches             atomic.Uint64
	writeQueueBatchConns          atomic.Uint64
	workerSubmitBatches           atomic.Uint64
	workerSubmitBatchConns        atomic.Uint64
	writeCopyBytes                atomic.Uint64
	writeQueueWaitNs              atomic.Uint64
	eventfdWriteCalls             atomic.Uint64
	eventfdReadCalls              atomic.Uint64
	shardWaitNs                   [64]atomic.Uint64
	shardWaitMaxNs                [64]atomic.Uint64
	shardRunNs                    [64]atomic.Uint64
	shardRunMaxNs                 [64]atomic.Uint64
	shardTurns                    [64]atomic.Uint64
	shardQueueSum                 [64]atomic.Uint64
	shardQueueMax                 [64]atomic.Uint64
	shardQueueSamples             [64]atomic.Uint64
}

// workerWriteBatch collects output notifications produced while a worker
// drains a small group of connection tasks. Sealing makes late producers fall
// back to the normal dispatcher queue instead of racing the flush.
type workerWriteBatch struct {
	mu        sync.Mutex
	accepting bool
	conns     []*Conn
}

func (b *workerWriteBatch) tryAppend(c *Conn) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.accepting {
		return false
	}
	b.conns = append(b.conns, c)
	return true
}

func (b *workerWriteBatch) seal() []*Conn {
	b.mu.Lock()
	b.accepting = false
	conns := b.conns
	b.conns = nil
	b.mu.Unlock()
	return conns
}

// Conn is a socket registered in its Loop. Depending on the selected mode,
// its I/O owner is the central dispatcher, a queued worker, or a dedicated
// worker poller that owns an independent epoll instance.
type connTraceContext struct{ ctx context.Context }

type Conn struct {
	loop                         *Loop
	poller                       *workerPoller
	netConn                      net.Conn
	runtimeHandoffState          atomic.Uint32 // 0=poller, 1=runtime read, 2=return queued, 3=closed
	runtimeHandoffGeneration     atomic.Uint64
	runtimeHandoffMu             sync.Mutex
	runtimeHandoffData           []byte
	runtimeHandoffErr            error
	localAddr                    net.Addr
	remoteAddr                   net.Addr
	pollKey                      int32
	eventKey                     uint32
	fd                           int
	mu                           sync.Mutex
	cond                         *sync.Cond
	input                        byteRing
	readTarget                   atomic.Int32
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
	ownerCommands                atomic.Uint32
	ownerCommandQueued           atomic.Bool
	continuationQueued           atomic.Bool
	continuationAfterWrite       atomic.Bool
	readBudgetYielded            atomic.Bool
	writeQueuedAt                atomic.Int64
	readyQueuedAt                atomic.Int64
	registered                   bool
	closeAfterWrite              bool
	closeAfterWritePending       atomic.Bool
	pendingReady                 atomic.Bool
	readHangupPending            atomic.Bool
	closed                       atomic.Bool
	scheduled                    atomic.Bool
	workerActive                 atomic.Bool
	workerDirectWrite            atomic.Bool
	workerSubmitter              atomic.Pointer[workerWriteBatch]
	workerShard                  int
	scheduledAt                  atomic.Int64
	queueEnqueuedAt              atomic.Int64
	wake                         chan struct{}
	userData                     any
	traceContext                 atomic.Pointer[connTraceContext]
	txTimestamp                  *txTimestampState // allocated only when TX timestamp diagnostics are enabled
	onClose                      func()
}

func readSchedulerLatencyHistogram() ([]float64, []uint64) {
	samples := []rmetrics.Sample{{Name: "/sched/latencies:seconds"}}
	rmetrics.Read(samples)
	if samples[0].Value.Kind() != rmetrics.KindFloat64Histogram {
		return nil, nil
	}
	histogram := samples[0].Value.Float64Histogram()
	return append([]float64(nil), histogram.Buckets...), append([]uint64(nil), histogram.Counts...)
}

// configuredWriteBatchLimit returns the dispatcher write budget. The default
// remains 64; the environment override exists for controlled performance
// experiments and is deliberately bounded to avoid starving other work.
func configuredWriteBatchLimit() int {
	const defaultLimit = 64
	configured := os.Getenv("FRAMEWORK_EPOLL_WRITE_BATCH_LIMIT")
	if configured == "" {
		return defaultLimit
	}
	parsed, err := strconv.Atoi(configured)
	if err != nil || parsed < 1 || parsed > 4096 {
		return defaultLimit
	}
	return parsed
}

// configuredWorkerSubmitBatchSize controls how many ready connection tasks a
// worker may drain before submitting its accumulated response notifications.
// One preserves the original per-task submission behavior.
func configuredWorkerSubmitBatchSize() int {
	const defaultSize = 1
	configured := os.Getenv("FRAMEWORK_EPOLL_WORKER_SUBMIT_BATCH")
	if configured == "" {
		return defaultSize
	}
	parsed, err := strconv.Atoi(configured)
	if err != nil || parsed < 1 || parsed > 64 {
		return defaultSize
	}
	return parsed
}

// New creates a native event loop. A worker count of zero selects a modest
// CPU-scaled default; callers may set a limit to control active handler work.
func New(workers int) (*Loop, error) {
	return newLoop(workers, os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1")
}

func newLoop(workers int, workerPollerMode bool) (*Loop, error) {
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
	queueDepth := 16
	if configured := os.Getenv("FRAMEWORK_EPOLL_QUEUE_DEPTH"); configured != "" {
		if parsed, parseErr := strconv.Atoi(configured); parseErr == nil && parsed >= 1 && parsed <= 1024 {
			queueDepth = parsed
		}
	}
	workerQueue := make(chan *Conn, workers*queueDepth)
	loop := &Loop{
		epfd: fd, wakefd: wakefd, workers: workers, workerQueue: workerQueue,
		queueDepth: queueDepth, workerOwnedIO: os.Getenv("FRAMEWORK_EPOLL_WORKER_IO") == "1" || workerPollerMode,
		workerDirectWriteBodies: os.Getenv("FRAMEWORK_EPOLL_WORKER_WRITE_BODY") == "1",
		writeBatchLimit:         configuredWriteBatchLimit(),
		workerSubmitBatchSize:   configuredWorkerSubmitBatchSize(),
		workerPollerMode:        workerPollerMode,
		runtimeHandoff:          workerPollerMode && os.Getenv("FRAMEWORK_EPOLL_RUNTIME_HANDOFF") == "1",
		statsEnabled:            os.Getenv("FRAMEWORK_EPOLL_STATS") == "1",
		cpuStatsEnabled:         os.Getenv("FRAMEWORK_EPOLL_CPU_STATS") == "1",
		lockStatsEnabled:        os.Getenv("FRAMEWORK_EPOLL_LOCK_STATS") == "1",
		accepted:                make(chan net.Conn, workers*4), conns: make(map[int]*Conn),
		connsFast:    make([]atomic.Pointer[Conn], 1<<16),
		readyPending: make([]*Conn, 0, workers*4), readyBatch: make([]*Conn, 0, workers*4),
		stopCh: make(chan struct{}), serveDone: make(chan struct{}),
	}
	if loop.statsEnabled {
		loop.workerTiming.schedLatencyBuckets, loop.workerTiming.schedLatencyBase = readSchedulerLatencyHistogram()
	}
	return loop, nil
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
	if l.workerOwnedIO {
		l.workerQueues = make([]chan *Conn, l.workers)
		l.workerPending = make([][]*Conn, l.workers)
		l.workerPendingHead = make([]int, l.workers)
		l.workerPendingCount = make([]atomic.Int64, l.workers)
		capacity := max(1, l.queueDepth*8)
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
	if l.workerOwnedIO {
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
			limit := l.updateWorkerPollerLimit()
			sequence := l.nextWorkerPoller.Add(1) - 1
			poller := leastLoadedWorkerPoller(l.workerPollers, limit, sequence)
			select {
			case poller.accepted <- conn:
				poller.assigned.Add(1)
				poller.wake()
			case <-l.stopCh:
				_ = conn.Close()
				return
			}
			continue
		}
		select {
		case l.accepted <- conn:
			l.wakeDispatcher()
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
		if l.statsEnabled || l.lockStatsEnabled {
			batchStarted = time.Now()
		}
		wakeSeen := false
		for i := 0; i < n; i++ {
			fd := int(events[i].Fd)
			if fd == l.wakefd {
				wakeSeen = true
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
			if l.lockStatsEnabled {
				delay := uint64(time.Since(batchStarted))
				l.dispatcherSocketDelayNs.Add(delay)
				l.dispatcherSocketSamples.Add(1)
				recordLatencyBucket(&l.dispatcherSocketHistogram, delay)
				if wakeSeen {
					l.dispatcherAfterWakeDelayNs.Add(delay)
					l.dispatcherAfterWakeSamples.Add(1)
					recordLatencyBucket(&l.dispatcherAfterWakeHistogram, delay)
				} else {
					l.dispatcherBeforeWakeDelayNs.Add(delay)
					l.dispatcherBeforeWakeSamples.Add(1)
					recordLatencyBucket(&l.dispatcherBeforeWakeHistogram, delay)
				}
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
				readyDispatched, err := l.readReady(conn)
				if err != nil {
					if errors.Is(err, io.EOF) {
						conn.markReadClosed()
						conn.setReadError(io.EOF)
						l.dispatchReady(conn)
						continue
					}
					conn.setReadError(err)
					_ = conn.Close()
					continue
				}
				if !readyDispatched {
					l.dispatchReady(conn)
				}
			}
			if events[i].Events&unix.EPOLLOUT != 0 {
				writeReadyRegion := startTraceRegion("epoll.write.epollout-ready")
				if err := conn.writeReady(); err != nil {
					_ = conn.Close()
				}
				endTraceRegion(writeReadyRegion)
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
			c := &Conn{loop: l, netConn: nc, fd: fd, input: newByteRing(make([]byte, 0, defaultReadBuffer)), wake: make(chan struct{}, 1)}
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

// recordReadResult records the actual result size of one socket read syscall.
// Buckets are <=1K, <=4K, <=8K, <=16K, <=32K, <=64K, >64K, and zero.
func (l *Loop) recordReadResult(n, requested int, err error) {
	if !l.statsEnabled {
		return
	}
	if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
		l.readEAGAIN.Add(1)
	}
	if errors.Is(err, unix.EINTR) {
		l.readEINTR.Add(1)
	}
	if n == 0 {
		l.readSizeHistogram[7].Add(1)
		return
	}
	if n < requested {
		l.readShort.Add(1)
	}
	bucket := 6
	switch {
	case n <= 1<<10:
		bucket = 0
	case n <= 4<<10:
		bucket = 1
	case n <= 8<<10:
		bucket = 2
	case n <= 16<<10:
		bucket = 3
	case n <= 32<<10:
		bucket = 4
	case n <= 64<<10:
		bucket = 5
	}
	l.readSizeHistogram[bucket].Add(1)
}

func (l *Loop) readReady(c *Conn) (bool, error) {
	region := startTraceRegion("epoll.socket-read")
	defer endTraceRegion(region)
	readyDispatched := false
	needsDispatch := false
	for {
		c.mu.Lock()
		if len(c.input.data) == 0 && cap(c.spare) > 0 {
			c.input = newByteRing(c.spare)
			c.spare = nil
		}
		free := c.input.writable()
		readRegion := startTraceRegion("epoll.read-buffer.syscall")
		if l.statsEnabled {
			l.readCalls.Add(1)
		}
		var syscallStarted time.Time
		if l.statsEnabled {
			syscallStarted = time.Now()
		}
		n, err := unix.Read(c.fd, free)
		if l.statsEnabled {
			l.readSyscallNs.Add(uint64(time.Since(syscallStarted)))
			l.readSyscallSamples.Add(1)
		}
		l.recordReadResult(n, len(free), err)
		endTraceRegion(readRegion)
		if n > 0 {
			if l.statsEnabled {
				l.readBytes.Add(uint64(n))
			}
			c.input.commitWrite(n)
			if c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
		}
		c.mu.Unlock()
		if n > 0 && l.ready != nil {
			dispatchChunk := true
			if readyDispatched {
				c.mu.Lock()
				frameBufferReady := cap(c.input.data) > defaultReadBuffer
				c.mu.Unlock()
				if frameBufferReady {
					dispatchChunk = false
				}
			}
			if dispatchChunk {
				l.dispatchReady(c)
				readyDispatched = true
				needsDispatch = false
				if c.scheduled.Load() {
					return true, nil
				}
			} else {
				needsDispatch = true
			}
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				if needsDispatch && l.ready != nil && !c.scheduled.Load() {
					l.dispatchReady(c)
					if c.scheduled.Load() {
						return true, nil
					}
				}
				return readyDispatched, nil
			}
			return readyDispatched, err
		}
		if n == 0 {
			return readyDispatched, io.EOF
		}
	}
}

const workerPollerReadBudget = 256 << 10

func (l *Loop) readReadyWorkerOwned(c *Conn) error {
	region := startTraceRegion("epoll.socket-read")
	defer endTraceRegion(region)
	c.mu.Lock()
	readAny := false
	readBytes := 0
	for {
		if len(c.input.data) == 0 && cap(c.spare) > 0 {
			c.input = newByteRing(c.spare)
			c.spare = nil
		}
		free := c.input.writable()
		if c.poller != nil {
			remaining := workerPollerReadBudget - readBytes
			if remaining <= 0 {
				c.readBudgetYielded.Store(true)
				if l.statsEnabled {
					c.poller.statsReadBudgetYields.Add(1)
				}
				if readAny && c.readWaiters.Load() > 0 {
					c.cond.Broadcast()
				}
				c.mu.Unlock()
				return nil
			}
			if len(free) > remaining {
				free = free[:remaining]
			}
		}
		readRegion := startTraceRegion("epoll.read-buffer.syscall")
		if l.statsEnabled {
			l.readCalls.Add(1)
			if c.poller != nil {
				c.poller.statsReadCalls.Add(1)
			}
		}
		var syscallStarted time.Time
		if l.statsEnabled {
			syscallStarted = time.Now()
		}
		n, err := unix.Read(c.fd, free)
		if l.statsEnabled {
			l.readSyscallNs.Add(uint64(time.Since(syscallStarted)))
			l.readSyscallSamples.Add(1)
		}
		l.recordReadResult(n, len(free), err)
		endTraceRegion(readRegion)
		if n > 0 {
			readBytes += n
			if l.statsEnabled {
				l.readBytes.Add(uint64(n))
				if c.poller != nil {
					c.poller.statsReadBytes.Add(uint64(n))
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
				if l.statsEnabled {
					l.workerReadEAGAINReturns.Add(1)
					if c.poller != nil {
						c.poller.statsReadEAGAIN.Add(1)
					}
				}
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
		if c.poller != nil && readBytes >= workerPollerReadBudget {
			c.readBudgetYielded.Store(true)
			if l.statsEnabled {
				c.poller.statsReadBudgetYields.Add(1)
			}
			if readAny && c.readWaiters.Load() > 0 {
				c.cond.Broadcast()
			}
			c.mu.Unlock()
			return nil
		}
		if n < len(free) && !c.readHangupPending.Load() {
			if l.statsEnabled {
				l.workerReadShortReturns.Add(1)
			}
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
	if !l.statsEnabled && !l.lockStatsEnabled {
		return
	}
	if l.statsEnabled {
		waits := l.waitCalls.Load()
		events := l.waitEvents.Load()
		average := float64(0)
		if waits > 0 {
			average = float64(events) / float64(waits)
		}
		pollerAssigned := make([]uint64, len(l.workerPollers))
		for i, poller := range l.workerPollers {
			pollerAssigned[i] = poller.assigned.Load()
		}
		fmt.Fprintf(os.Stderr, "epoll-stats workers=%d active_workers=%d write_batch_limit=%d worker_submit_batch_size=%d worker_io=%t worker_poller=%t worker_poller_limit=%d worker_poller_assigned=%v wait_calls=%d wait_events=%d empty_waits=%d avg_batch=%.2f max_batch=%d tasks=%d coalesced_edges=%d read_calls=%d read_bytes=%d read_eagain=%d read_eintr=%d read_short=%d read_syscall_ns=%d read_syscall_samples=%d worker_read_short_returns=%d worker_read_eagain_returns=%d worker_readiness_deferred=%d read_size_le_1k=%d read_size_le_4k=%d read_size_le_8k=%d read_size_le_16k=%d read_size_le_32k=%d read_size_le_64k=%d read_size_gt_64k=%d read_size_zero=%d read_buffer_grow_calls=%d read_buffer_grow_copy_bytes=%d read_buffer_peek_copy_calls=%d read_buffer_peek_copy_bytes=%d read_buffer_take_copy_calls=%d read_buffer_take_copy_bytes=%d write_calls=%d write_bytes=%d write_short=%d write_eagain=%d write_syscall_ns=%d write_syscall_samples=%d write_syscall_bytes=%d write_syscall_short=%d write_syscall_eagain=%d direct_write_calls=%d direct_write_short=%d direct_write_eagain=%d epoll_ctl=%d epoll_wait_ns=%d event_batch_ns=%d schedule_ns=%d worker_queue_wait_ns=%d worker_run_ns=%d worker_turns=%d queue_direct=%d queue_overflow=%d wake_writes=%d write_queue_enqueues=%d write_queue_coalesced=%d write_queue_batches=%d write_queue_batch_conns=%d worker_submit_batches=%d worker_submit_batch_conns=%d write_copy_bytes=%d write_queue_wait_ns=%d eventfd_write_calls=%d eventfd_read_calls=%d eventfd_write_eagain=%d eventfd_write_errors=%d ready_queue_enqueues=%d ready_queue_depth_max=%d ready_queue_wait_ns=%d write_queue_depth_max=%d write_batch_duration_ns=%d write_batch_duration_max_ns=%d\n",
			l.workers, l.workers, l.writeBatchLimit, l.workerSubmitBatchSize, l.workerOwnedIO, l.workerPollerMode, l.workerPollerLimit.Load(), pollerAssigned, waits, events, l.emptyWaits.Load(), average, l.maxBatch.Load(), l.tasksScheduled.Load(), l.coalescedEdges.Load(),
			l.readCalls.Load(), l.readBytes.Load(), l.readEAGAIN.Load(), l.readEINTR.Load(), l.readShort.Load(), l.readSyscallNs.Load(), l.readSyscallSamples.Load(), l.workerReadShortReturns.Load(), l.workerReadEAGAINReturns.Load(), l.workerReadinessDeferred.Load(), l.readSizeHistogram[0].Load(), l.readSizeHistogram[1].Load(), l.readSizeHistogram[2].Load(), l.readSizeHistogram[3].Load(), l.readSizeHistogram[4].Load(), l.readSizeHistogram[5].Load(), l.readSizeHistogram[6].Load(), l.readSizeHistogram[7].Load(), l.readBufferGrowCalls.Load(), l.readBufferGrowCopyBytes.Load(), l.readBufferPeekCopyCalls.Load(), l.readBufferPeekCopyBytes.Load(), l.readBufferTakeCopyCalls.Load(), l.readBufferTakeCopyBytes.Load(), l.writeCalls.Load(), l.writeBytes.Load(), l.writeShort.Load(), l.writeEAGAIN.Load(), l.writeSyscallNs.Load(), l.writeSyscallSamples.Load(), l.writeSyscallBytes.Load(), l.writeSyscallShort.Load(), l.writeSyscallEAGAIN.Load(), l.directWriteCalls.Load(), l.directWriteShort.Load(), l.directWriteEAGAIN.Load(), l.epollCtlCalls.Load(),
			l.epollWaitNs.Load(), l.eventBatchNs.Load(), l.scheduleNs.Load(), l.workerQueueWaitNs.Load(), l.workerRunNs.Load(), l.workerTurns.Load(), l.queueDirect.Load(), l.queueOverflow.Load(), l.wakeWrites.Load(), l.writeQueueEnqueues.Load(), l.writeQueueCoalesced.Load(), l.writeQueueBatches.Load(), l.writeQueueBatchConns.Load(), l.workerSubmitBatches.Load(), l.workerSubmitBatchConns.Load(), l.writeCopyBytes.Load(), l.writeQueueWaitNs.Load(), l.eventfdWriteCalls.Load(), l.eventfdReadCalls.Load(), l.eventfdWriteEAGAIN.Load(), l.eventfdWriteErrors.Load(), l.readyQueueEnqueues.Load(), l.readyQueueDepthMax.Load(), l.readyQueueWaitNs.Load(), l.writeQueueDepthMax.Load(), l.writeBatchDurationNs.Load(), l.writeBatchDurationMaxNs.Load())
	}
	if l.statsEnabled {
		reportLatencyHistogram("socket_write_syscall_wall", &l.writeSyscallLatency)
		if l.cpuStatsEnabled {
			reportLatencyHistogram("socket_write_syscall_cpu", &l.writeSyscallCPULatency)
			reportLatencyHistogram("socket_write_syscall_offcpu", &l.writeSyscallOffCPULatency)
			fmt.Fprintf(os.Stderr, "epoll-write-syscall-cpu wall_samples=%d cpu_samples=%d cpu_ns=%d cpu_avg_ns=%.1f thread_migrations=%d\n", l.writeSyscallSamples.Load(), l.writeSyscallCPUSamples.Load(), l.writeSyscallCPUNs.Load(), averageNanoseconds(l.writeSyscallCPUNs.Load(), l.writeSyscallCPUSamples.Load()), l.writeSyscallCPUMigrations.Load())
		}
	}
	if l.statsEnabled && l.workerPollerMode {
		fmt.Fprintf(os.Stderr, "epoll-poller-attribution wait_ns=%d event_loop_ns=%d lookup_ns=%d conn_turn_ns=%d read_ns=%d read_phases=%d ready_ns=%d ready_phases=%d handler_ns=%d handler_phases=%d write_ns=%d write_phases=%d release_ns=%d socket_events=%d wake_events=%d stale_events=%d conn_turns=%d\n",
			l.pollerWaitNs.Load(), l.pollerEventLoopNs.Load(), l.pollerLookupNs.Load(), l.pollerConnTurnNs.Load(), l.pollerReadPhaseNs.Load(), l.pollerReadPhases.Load(), l.pollerReadyPhaseNs.Load(), l.pollerReadyPhases.Load(), l.pollerHandlerPhaseNs.Load(), l.pollerHandlerPhases.Load(), l.pollerWritePhaseNs.Load(), l.pollerWritePhases.Load(), l.pollerReleasePhaseNs.Load(), l.pollerSocketEvents.Load(), l.pollerWakeEvents.Load(), l.pollerStaleEvents.Load(), l.pollerConnTurns.Load())
		for i, poller := range l.workerPollers {
			fmt.Fprintf(os.Stderr, "epoll-poller-detail id=%d assigned=%d wait_calls=%d wait_events=%d batch_max=%d batch_size_p95_upper=%d socket_events=%d wake_events=%d stale_events=%d conn_turns=%d read_calls=%d read_bytes=%d read_eagain=%d turn_ns=%d turn_max_ns=%d turn_p50_upper_ns=%d turn_p95_upper_ns=%d turn_p99_upper_ns=%d batch_queue_p50_upper_ns=%d batch_queue_p95_upper_ns=%d batch_queue_p99_upper_ns=%d batch_p50_upper_ns=%d batch_p95_upper_ns=%d batch_p99_upper_ns=%d read_p50_upper_ns=%d read_p95_upper_ns=%d read_p99_upper_ns=%d read_max_ns=%d ready_p50_upper_ns=%d ready_p95_upper_ns=%d ready_p99_upper_ns=%d ready_max_ns=%d handler_p50_upper_ns=%d handler_p95_upper_ns=%d handler_p99_upper_ns=%d handler_max_ns=%d write_p50_upper_ns=%d write_p95_upper_ns=%d write_p99_upper_ns=%d write_max_ns=%d release_p50_upper_ns=%d release_p95_upper_ns=%d release_p99_upper_ns=%d release_max_ns=%d\n",
				i, poller.assigned.Load(), poller.statsWaitCalls.Load(), poller.statsWaitEvents.Load(), poller.statsBatchMax.Load(), latencyHistogramPercentile(&poller.statsBatchSize, .95), poller.statsSocketEvents.Load(), poller.statsWakeEvents.Load(), poller.statsStaleEvents.Load(), poller.statsConnTurns.Load(), poller.statsReadCalls.Load(), poller.statsReadBytes.Load(), poller.statsReadEAGAIN.Load(), poller.statsTurnNs.Load(), poller.statsTurnMaxNs.Load(), latencyHistogramPercentile(&poller.statsTurnLatency, .50), latencyHistogramPercentile(&poller.statsTurnLatency, .95), latencyHistogramPercentile(&poller.statsTurnLatency, .99), latencyHistogramPercentile(&poller.statsBatchQueueDelay, .50), latencyHistogramPercentile(&poller.statsBatchQueueDelay, .95), latencyHistogramPercentile(&poller.statsBatchQueueDelay, .99), latencyHistogramPercentile(&poller.statsBatchLatency, .50), latencyHistogramPercentile(&poller.statsBatchLatency, .95), latencyHistogramPercentile(&poller.statsBatchLatency, .99), latencyHistogramPercentile(&poller.statsReadLatency, .50), latencyHistogramPercentile(&poller.statsReadLatency, .95), latencyHistogramPercentile(&poller.statsReadLatency, .99), poller.statsReadMaxNs.Load(), latencyHistogramPercentile(&poller.statsReadyLatency, .50), latencyHistogramPercentile(&poller.statsReadyLatency, .95), latencyHistogramPercentile(&poller.statsReadyLatency, .99), poller.statsReadyMaxNs.Load(), latencyHistogramPercentile(&poller.statsHandlerLatency, .50), latencyHistogramPercentile(&poller.statsHandlerLatency, .95), latencyHistogramPercentile(&poller.statsHandlerLatency, .99), poller.statsHandlerMaxNs.Load(), latencyHistogramPercentile(&poller.statsWriteLatency, .50), latencyHistogramPercentile(&poller.statsWriteLatency, .95), latencyHistogramPercentile(&poller.statsWriteLatency, .99), poller.statsWriteMaxNs.Load(), latencyHistogramPercentile(&poller.statsReleaseLatency, .50), latencyHistogramPercentile(&poller.statsReleaseLatency, .95), latencyHistogramPercentile(&poller.statsReleaseLatency, .99), poller.statsReleaseMaxNs.Load())
			fmt.Fprintf(os.Stderr, "epoll-poller-fairness id=%d read_budget_yields=%d protocol_yields=%d continuation_enqueued=%d continuation_processed=%d continuation_queue_max=%d turn_cpu_samples=%d turn_cpu_ns=%d turn_cpu_avg_ns=%.1f turn_cpu_thread_migrations=%d\n", i, poller.statsReadBudgetYields.Load(), poller.statsProtocolYields.Load(), poller.statsContinuationEnqueued.Load(), poller.statsContinuationProcessed.Load(), poller.statsContinuationQueueMax.Load(), poller.statsTurnCPUSamples.Load(), poller.statsTurnCPUNs.Load(), averageNanoseconds(poller.statsTurnCPUNs.Load(), poller.statsTurnCPUSamples.Load()), poller.statsTurnCPUMigrations.Load())
			if l.cpuStatsEnabled {
				reportLatencyHistogram(fmt.Sprintf("poller_%d_turn_cpu", i), &poller.statsTurnCPULatency)
				reportLatencyHistogram(fmt.Sprintf("poller_%d_turn_offcpu", i), &poller.statsTurnOffCPULatency)
			}
		}
	}
	if l.lockStatsEnabled {
		for kind, name := range writeMuKindNames {
			samples := l.writeMuSamples[kind].Load()
			wait := l.writeMuWaitNs[kind].Load()
			held := l.writeMuHoldNs[kind].Load()
			avgWait, avgHold := averageNanoseconds(wait, samples), averageNanoseconds(held, samples)
			fmt.Fprintf(os.Stderr, "epoll-write-mutex kind=%s samples=%d wait_ns=%d wait_avg_ns=%.1f wait_max_ns=%d hold_ns=%d hold_avg_ns=%.1f hold_max_ns=%d\n", name, samples, wait, avgWait, l.writeMuWaitMaxNs[kind].Load(), held, avgHold, l.writeMuHoldMaxNs[kind].Load())
			reportLatencyHistogram("write_mu_"+name+"_wait", &l.writeMuWaitHistogram[kind])
			reportLatencyHistogram("write_mu_"+name+"_hold", &l.writeMuHoldHistogram[kind])
		}
		samples := l.dispatchWriteSamples.Load()
		total := l.dispatchWriteNs.Load()
		fmt.Fprintf(os.Stderr, "epoll-dispatch-write samples=%d total_ns=%d avg_ns=%.1f\n", samples, total, averageNanoseconds(total, samples))
		reportLatencyHistogram("dispatch_write_duration", &l.dispatchWriteHistogram)
		drainSamples := l.dispatcherDrainSamples.Load()
		drainTotal := l.dispatcherDrainNs.Load()
		fmt.Fprintf(os.Stderr, "epoll-dispatch-drain samples=%d total_ns=%d avg_ns=%.1f write_count=%d write_count_max=%d\n", drainSamples, drainTotal, averageNanoseconds(drainTotal, drainSamples), l.dispatcherDrainWriteCount.Load(), l.dispatcherDrainWriteMax.Load())
		reportLatencyHistogram("dispatch_drain_duration", &l.dispatcherDrainHistogram)
		socketSamples := l.dispatcherSocketSamples.Load()
		socketTotal := l.dispatcherSocketDelayNs.Load()
		fmt.Fprintf(os.Stderr, "epoll-dispatch-socket-event samples=%d total_delay_ns=%d avg_delay_ns=%.1f before_wake_samples=%d before_wake_avg_ns=%.1f after_wake_samples=%d after_wake_avg_ns=%.1f\n", socketSamples, socketTotal, averageNanoseconds(socketTotal, socketSamples), l.dispatcherBeforeWakeSamples.Load(), averageNanoseconds(l.dispatcherBeforeWakeDelayNs.Load(), l.dispatcherBeforeWakeSamples.Load()), l.dispatcherAfterWakeSamples.Load(), averageNanoseconds(l.dispatcherAfterWakeDelayNs.Load(), l.dispatcherAfterWakeSamples.Load()))
		reportLatencyHistogram("dispatch_socket_event_delay", &l.dispatcherSocketHistogram)
		reportLatencyHistogram("dispatch_socket_before_wake_delay", &l.dispatcherBeforeWakeHistogram)
		reportLatencyHistogram("dispatch_socket_after_wake_delay", &l.dispatcherAfterWakeHistogram)
	}
	if l.statsEnabled {
		scheduleSamples := l.workerTiming.scheduleToEnqueueSamples.Load()
		channelSamples := l.workerTiming.channelWaitSamples.Load()
		handoffSamples := l.workerTiming.handoffSamples.Load()
		depthSamples := l.workerTiming.queueDepthSamples.Load()
		depthAverage := float64(0)
		if depthSamples > 0 {
			depthAverage = float64(l.workerTiming.queueDepthSum.Load()) / float64(depthSamples)
		}
		fmt.Fprintf(os.Stderr, "epoll-worker-timing schedule_to_enqueue_ns=%d schedule_to_enqueue_samples=%d schedule_to_enqueue_avg_us=%.3f channel_wait_ns=%d channel_wait_samples=%d channel_wait_avg_us=%.2f worker_handoff_ns=%d worker_handoff_samples=%d worker_handoff_avg_us=%.3f queue_depth_sum=%d queue_depth_samples=%d queue_depth_avg=%.2f queue_depth_max=%d\n",
			l.workerTiming.scheduleToEnqueueNs.Load(), scheduleSamples, averageNanoseconds(l.workerTiming.scheduleToEnqueueNs.Load(), scheduleSamples)/1000,
			l.workerTiming.channelWaitNs.Load(), channelSamples, averageNanoseconds(l.workerTiming.channelWaitNs.Load(), channelSamples)/1000,
			l.workerTiming.handoffNs.Load(), handoffSamples, averageNanoseconds(l.workerTiming.handoffNs.Load(), handoffSamples)/1000,
			l.workerTiming.queueDepthSum.Load(), depthSamples, depthAverage, l.workerTiming.queueDepthMax.Load())
		reportLatencyHistogram("schedule_to_enqueue", &l.workerTiming.scheduleHistogram)
		reportLatencyHistogram("read_ready_wait", &l.workerTiming.queueWaitHistogram)
		reportLatencyHistogram("worker_run", &l.workerTiming.workerRunHistogram)
		reportLatencyHistogram("write_queue_wait", &l.workerTiming.writeQueueHistogram)
		reportLatencyHistogram("ready_queue_wait", &l.workerTiming.readyQueueHistogram)
		reportLatencyHistogram("write_batch_duration", &l.workerTiming.writeBatchHistogram)
		for id := 0; id < l.workers && id < len(l.workerTiming.tasksByID); id++ {
			tasks := l.workerTiming.tasksByID[id].Load()
			wait := l.workerTiming.waitByID[id].Load()
			run := l.workerTiming.runNsByID[id].Load()
			fmt.Fprintf(os.Stderr, "epoll-worker-id id=%d tasks=%d channel_wait_ns=%d channel_wait_avg_us=%.2f run_ns=%d run_avg_us=%.2f\n",
				id, tasks, wait, averageNanoseconds(wait, tasks)/1000, run, averageNanoseconds(run, tasks)/1000)
		}
		if len(l.workerTiming.schedLatencyBase) > 0 {
			buckets, counts := readSchedulerLatencyHistogram()
			if len(counts) == len(l.workerTiming.schedLatencyBase) && len(buckets) == len(l.workerTiming.schedLatencyBuckets) {
				var total uint64
				for i, count := range counts {
					if count < l.workerTiming.schedLatencyBase[i] {
						continue
					}
					delta := count - l.workerTiming.schedLatencyBase[i]
					if delta == 0 {
						continue
					}
					total += delta
					fmt.Fprintf(os.Stderr, "epoll-scheduler-latency lower_seconds=%g upper_seconds=%g count=%d\n", buckets[i], buckets[i+1], delta)
				}
				fmt.Fprintf(os.Stderr, "epoll-scheduler-latency-total samples=%d\n", total)
			}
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

// recordLatencyBucket records a duration in a fixed, allocation-free log2 histogram.
func latencyBucket(duration uint64) int {
	bucket := 0
	for duration > 1 && bucket < workerLatencyBuckets-1 {
		duration >>= 1
		bucket++
	}
	return bucket
}

func recordLatencyBucket(hist *[workerLatencyBuckets]atomic.Uint64, duration uint64) {
	hist[latencyBucket(duration)].Add(1)
}

func latencyHistogramPercentile(hist *[workerLatencyBuckets]atomic.Uint64, percentile float64) uint64 {
	var total uint64
	for i := range hist {
		total += hist[i].Load()
	}
	if total == 0 {
		return 0
	}
	target := uint64(float64(total) * percentile)
	if float64(target) < float64(total)*percentile {
		target++
	}
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for i := range hist {
		cumulative += hist[i].Load()
		if cumulative >= target {
			return uint64(1) << i
		}
	}
	return uint64(1) << (workerLatencyBuckets - 1)
}

func reportLatencyHistogram(name string, hist *[workerLatencyBuckets]atomic.Uint64) {
	fmt.Fprintf(os.Stderr, "epoll-worker-latency stage=%s samples=%d p50_upper_ns=%d p95_upper_ns=%d p99_upper_ns=%d\n",
		name, histogramCount(hist), latencyHistogramPercentile(hist, 0.50),
		latencyHistogramPercentile(hist, 0.95), latencyHistogramPercentile(hist, 0.99))
}

func histogramCount(hist *[workerLatencyBuckets]atomic.Uint64) uint64 {
	var total uint64
	for i := range hist {
		total += hist[i].Load()
	}
	return total
}

func averageNanoseconds(total, samples uint64) float64 {
	if samples == 0 {
		return 0
	}
	return float64(total) / float64(samples)
}

func (l *Loop) workerQueueDepth() uint64 {
	depth := uint64(len(l.workerQueue))
	if pending := l.pendingCount.Load(); pending > 0 {
		depth += uint64(pending)
	}
	return depth
}

func (l *Loop) markWorkerEnqueue(c *Conn) {
	if l.statsEnabled {
		c.queueEnqueuedAt.Store(time.Now().UnixNano())
	}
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
			l.coalescedEdges.Add(1)
			c.pendingReady.Store(true)
		}
		return
	}
	l.tasksScheduled.Add(1)
	if l.statsEnabled {
		c.scheduledAt.Store(time.Now().UnixNano())
	}
	traceCtx := c.currentTraceContext()
	if l.statsEnabled && !l.workerOwnedIO {
		depth := l.workerQueueDepth()
		l.workerTiming.queueDepthSum.Add(depth)
		l.workerTiming.queueDepthSamples.Add(1)
		recordAtomicMax(&l.workerTiming.queueDepthMax, depth)
	}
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
	if l.pendingCount.Load() == 0 {
		l.markWorkerEnqueue(c)
		select {
		case l.workerQueue <- c:
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
			if traceCtx != nil {
				trace.Logf(traceCtx, "epoll.queue", "jobs-enqueued conn_event=%d", c.eventKey)
			}
			return
		default:
		}
	}
	l.pendingMu.Lock()
	l.markWorkerEnqueue(c)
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
			trace.Logf(traceCtx, "epoll.queue", "jobs-enqueued conn_event=%d", c.eventKey)
		} else {
			trace.Logf(traceCtx, "epoll.queue", "overflow-enqueued conn_event=%d", c.eventKey)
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
	type workerTask struct {
		conn       *Conn
		dequeuedAt time.Time
	}
	for {
		if l.closed.Load() {
			return
		}
		var first *Conn
		var ok bool
		select {
		case <-l.stopCh:
			return
		case first, ok = <-queue:
		}
		if !ok || first == nil || l.closed.Load() {
			return
		}
		if l.workerSubmitBatchSize <= 1 {
			var dequeuedAt time.Time
			if l.statsEnabled {
				dequeuedAt = time.Now()
				if enqueuedAt := first.queueEnqueuedAt.Swap(0); enqueuedAt > 0 {
					if scheduledAt := first.scheduledAt.Load(); scheduledAt > 0 && enqueuedAt > scheduledAt {
						delta := uint64(enqueuedAt - scheduledAt)
						l.workerTiming.scheduleToEnqueueNs.Add(delta)
						l.workerTiming.scheduleHistogram[latencyBucket(delta)].Add(1)
						l.workerTiming.scheduleToEnqueueSamples.Add(1)
					}
					wait := dequeuedAt.UnixNano() - enqueuedAt
					if wait > 0 {
						l.workerTiming.channelWaitNs.Add(uint64(wait))
						l.workerTiming.channelWaitSamples.Add(1)
						if workerID >= 0 && workerID < len(l.workerTiming.waitByID) {
							l.workerTiming.waitByID[workerID].Add(uint64(wait))
						}
					}
				}
				if workerID >= 0 && workerID < len(l.workerTiming.tasksByID) {
					l.workerTiming.tasksByID[workerID].Add(1)
				}
			}
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "dequeue conn_event=%d shard=%d", first.eventKey, first.workerShard)
			}
			l.processWorkerConn(first, workerTraceCtx, workerID, dequeuedAt)
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "turn-complete conn_event=%d shard=%d", first.eventKey, first.workerShard)
			}
			if l.workerOwnedIO && l.pendingCount.Load() > 0 {
				l.promotePending()
			}
			continue
		}
		tasks := make([]workerTask, 1, l.workerSubmitBatchSize)
		tasks[0] = workerTask{conn: first, dequeuedAt: time.Now()}
		for len(tasks) < l.workerSubmitBatchSize {
			select {
			case next, open := <-queue:
				if !open {
					goto batchReady
				}
				if next != nil {
					tasks = append(tasks, workerTask{conn: next, dequeuedAt: time.Now()})
				}
			default:
				goto batchReady
			}
		}
	batchReady:
		var submitter *workerWriteBatch
		if l.workerSubmitBatchSize > 1 {
			submitter = &workerWriteBatch{accepting: true}
		}
		for _, task := range tasks {
			c := task.conn
			if submitter != nil {
				c.workerSubmitter.Store(submitter)
			}
			dequeuedAt := task.dequeuedAt
			if l.statsEnabled {
				if enqueuedAt := c.queueEnqueuedAt.Swap(0); enqueuedAt > 0 {
					if scheduledAt := c.scheduledAt.Load(); scheduledAt > 0 && enqueuedAt > scheduledAt {
						delta := uint64(enqueuedAt - scheduledAt)
						l.workerTiming.scheduleToEnqueueNs.Add(delta)
						l.workerTiming.scheduleHistogram[latencyBucket(delta)].Add(1)
						l.workerTiming.scheduleToEnqueueSamples.Add(1)
					}
					wait := dequeuedAt.UnixNano() - enqueuedAt
					if wait > 0 {
						l.workerTiming.channelWaitNs.Add(uint64(wait))
						l.workerTiming.channelWaitSamples.Add(1)
						if workerID >= 0 && workerID < len(l.workerTiming.waitByID) {
							l.workerTiming.waitByID[workerID].Add(uint64(wait))
						}
					}
				}
				if workerID >= 0 && workerID < len(l.workerTiming.tasksByID) {
					l.workerTiming.tasksByID[workerID].Add(1)
				}
			}
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "dequeue conn_event=%d shard=%d", c.eventKey, c.workerShard)
			}
			l.processWorkerConn(c, workerTraceCtx, workerID, dequeuedAt)
			if workerTraceCtx != nil {
				trace.Logf(workerTraceCtx, "epoll.worker", "turn-complete conn_event=%d shard=%d", c.eventKey, c.workerShard)
			}
			if l.workerOwnedIO && l.pendingCount.Load() > 0 {
				l.promotePending()
			}
		}
		if submitter != nil {
			conns := submitter.seal()
			for _, task := range tasks {
				task.conn.workerSubmitter.Store(nil)
			}
			l.queueWriteBatch(conns)
		}
	}
}

func (l *Loop) processWorkerConn(c *Conn, workerTraceCtx context.Context, workerID int, dequeuedAt time.Time) {
	var workerStarted time.Time
	traceCtx := c.currentTraceContext()
	shard := c.workerShard
	if traceCtx != nil {
		trace.Logf(traceCtx, "epoll.worker", "worker-dequeue worker_id=%d conn_event=%d", workerID, c.eventKey)
	}
	if l.statsEnabled {
		workerStarted = time.Now()
		if !dequeuedAt.IsZero() {
			if handoff := workerStarted.Sub(dequeuedAt); handoff > 0 {
				l.workerTiming.handoffNs.Add(uint64(handoff))
				l.workerTiming.handoffSamples.Add(1)
			}
		}
		if queuedAt := c.scheduledAt.Swap(0); queuedAt > 0 {
			queueWait := uint64(workerStarted.UnixNano() - queuedAt)
			l.workerQueueWaitNs.Add(queueWait)
			recordLatencyBucket(&l.workerTiming.queueWaitHistogram, queueWait)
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
			recordLatencyBucket(&l.workerTiming.workerRunHistogram, duration)
			if workerID >= 0 && workerID < len(l.workerTiming.runNsByID) {
				l.workerTiming.runNsByID[workerID].Add(duration)
			}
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
		trace.Logf(traceCtx, "epoll.queue", "worker-started worker_id=%d conn_event=%d", workerID, c.eventKey)
	}
	directWrite := c.workerDirectWrite.Load()
	if directWrite {
		c.workerActive.Store(true)
		defer func() {
			c.workerActive.Store(false)
			c.workerDirectWrite.Store(false)
			c.mu.Lock()
			pending := c.writeBytes > 0 && !c.writeArmed
			c.mu.Unlock()
			if pending {
				c.loop.queueWrite(c)
			}
		}()
	}
	if !c.closed.Load() {
		handlerRegion := startTraceRegion("epoll.worker-handler")
		err := l.handler(c)
		endTraceRegion(handlerRegion)
		if traceCtx != nil {
			trace.Logf(traceCtx, "epoll.queue", "worker-finished worker_id=%d conn_event=%d", workerID, c.eventKey)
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

// processWorkerOwnedConn keeps the complete nonblocking socket-I/O cycle on
// the worker that owns the connection task. Worker-owned modes use EPOLLET;
// the worker drains to EAGAIN and consumes any edge observed during the turn
// before releasing ownership, avoiding per-request EPOLL_CTL_MOD rearming.
func (l *Loop) processWorkerOwnedConn(c *Conn) {
	l.processWorkerOwnedConnMode(c, false)
}

// processWorkerPollerConn runs the complete nonblocking connection turn on
// the goroutine that owns this poller's epoll instance. This avoids a per-event
// dispatcher/worker handoff and keeps reads, protocol readiness, writes and
// lifecycle transitions serialized by one owner.
func (l *Loop) processWorkerPollerConn(c *Conn) {
	l.processWorkerOwnedConnMode(c, true)
}

// deferReadinessUntilFrameComplete skips repeated protocol callbacks while a
// known Content-Length frame is still arriving. The owner still reads every
// readiness event; it invokes the parser again as soon as the target is met or
// an error/close needs protocol handling.
func (c *Conn) deferReadinessUntilFrameComplete() bool {
	target := c.readTarget.Load()
	if target <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.input.size >= int(target) || c.readErr != nil || c.closed.Load() {
		c.readTarget.CompareAndSwap(target, 0)
		return false
	}
	return true
}

func (l *Loop) processWorkerOwnedConnMode(c *Conn, singlePoller bool) {
	if c.closed.Load() || l.closed.Load() {
		return
	}
	c.workerActive.Store(true)
	defer func() {
		var started time.Time
		if l.statsEnabled {
			started = time.Now()
		}
		c.workerActive.Store(false)
		c.mu.Lock()
		pending := c.writeBytes > 0 && !c.writeArmed
		c.mu.Unlock()
		if pending {
			c.loop.queueWrite(c)
		}
		if l.statsEnabled {
			duration := uint64(time.Since(started))
			l.pollerReleasePhaseNs.Add(duration)
			if c.poller != nil {
				recordLatencyBucket(&c.poller.statsReleaseLatency, duration)
				recordAtomicMax(&c.poller.statsReleaseMaxNs, duration)
			}
		}
	}()
	for {
		var phase time.Time
		if l.statsEnabled {
			phase = time.Now()
		}
		err := l.readReadyWorkerOwned(c)
		readBudgetYielded := c.readBudgetYielded.Swap(false)
		if l.statsEnabled {
			duration := uint64(time.Since(phase))
			l.pollerReadPhaseNs.Add(duration)
			l.pollerReadPhases.Add(1)
			if c.poller != nil {
				recordLatencyBucket(&c.poller.statsReadLatency, duration)
				recordAtomicMax(&c.poller.statsReadMaxNs, duration)
			}
		}
		if err != nil {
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
				if singlePoller && c.deferReadinessUntilFrameComplete() {
					if l.statsEnabled {
						l.workerReadinessDeferred.Add(1)
					}
					ready = false
				} else {
					if l.statsEnabled {
						phase = time.Now()
					}
					ready = l.ready(c)
					if l.statsEnabled {
						duration := uint64(time.Since(phase))
						l.pollerReadyPhaseNs.Add(duration)
						l.pollerReadyPhases.Add(1)
						if c.poller != nil {
							recordLatencyBucket(&c.poller.statsReadyLatency, duration)
							recordAtomicMax(&c.poller.statsReadyMaxNs, duration)
						}
					}
				}
			}
			if ready {
				if l.statsEnabled {
					phase = time.Now()
				}
				handlerErr := l.handler(c)
				if l.statsEnabled {
					duration := uint64(time.Since(phase))
					l.pollerHandlerPhaseNs.Add(duration)
					l.pollerHandlerPhases.Add(1)
					if c.poller != nil {
						recordLatencyBucket(&c.poller.statsHandlerLatency, duration)
						recordAtomicMax(&c.poller.statsHandlerMaxNs, duration)
					}
				}
				if errors.Is(handlerErr, ErrYield) && singlePoller && c.poller != nil {
					if l.statsEnabled {
						c.poller.statsProtocolYields.Add(1)
					}
					if c.writePending.Load() {
						c.continuationAfterWrite.Store(true)
					} else {
						c.poller.enqueueContinuation(c)
					}
					return
				}
				if handlerErr != nil && !errors.Is(handlerErr, ErrWouldBlock) {
					_ = c.Close()
					return
				}
			} else if c.ReadError() != nil && !c.closePendingOutput() {
				_ = c.Close()
				return
			} else if singlePoller && l.runtimeHandoff && c.Buffered() > 0 {
				// The HTTP readiness callback has confirmed an incomplete frame.
				// Move only the blocking wait to Runtime netpoll; the owner remains
				// responsible for ring mutation and all subsequent protocol work.
				if c.startRuntimeHandoff() {
					return
				}
			}
		}
		if readBudgetYielded && singlePoller && c.poller != nil {
			if c.writePending.Load() {
				c.continuationAfterWrite.Store(true)
			} else {
				c.poller.enqueueContinuation(c)
			}
			return
		}
		if !c.closed.Load() && c.writePending.Load() {
			if l.statsEnabled {
				phase = time.Now()
			}
			writeErr := c.writeReady()
			if l.statsEnabled {
				duration := uint64(time.Since(phase))
				l.pollerWritePhaseNs.Add(duration)
				l.pollerWritePhases.Add(1)
				if c.poller != nil {
					recordLatencyBucket(&c.poller.statsWriteLatency, duration)
					recordAtomicMax(&c.poller.statsWriteMaxNs, duration)
				}
			}
			if writeErr != nil {
				_ = c.Close()
				return
			}
			if c.poller != nil {
				c.poller.resumeContinuationAfterWrite(c)
			}
		}
		if c.closed.Load() || l.closed.Load() {
			return
		}
		if singlePoller {
			return
		}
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
	if l.closed.Load() || l.pendingCount.Load() == 0 {
		return
	}
	l.pendingMu.Lock()
	defer l.pendingMu.Unlock()
	if l.closed.Load() || l.pendingCount.Load() == 0 {
		return
	}
	if l.workerOwnedIO && len(l.workerQueues) > 0 {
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
		l.markWorkerEnqueue(c)
		select {
		case l.workerQueue <- c:
			if l.statsEnabled {
				l.queueDirect.Add(1)
			}
		default:
			return
		}
		if traceCtx := c.currentTraceContext(); traceCtx != nil {
			trace.Logf(traceCtx, "epoll.queue", "overflow-promoted conn_event=%d", c.eventKey)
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
// PeekBuffered exposes the currently buffered input without transferring
// ownership. The caller must use it only while it owns the dispatch turn.
func (c *Conn) PeekBuffered() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	oldData, size := c.input.data, c.input.size
	out := c.input.peek()
	if c.loop.statsEnabled && len(oldData) != 0 && &oldData[0] != &c.input.data[0] {
		c.loop.readBufferPeekCopyCalls.Add(1)
		c.loop.readBufferPeekCopyBytes.Add(uint64(size))
	}
	return out
}

func (c *Conn) TakeBuffered() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	wrapped := c.input.size > 0 && c.input.read+c.input.size > len(c.input.data)
	size := c.input.size
	out := c.input.take()
	c.readTarget.Store(0)
	if wrapped && c.loop.statsEnabled {
		c.loop.readBufferTakeCopyCalls.Add(1)
		c.loop.readBufferTakeCopyBytes.Add(uint64(size))
	}
	if len(c.input.data) == 0 && cap(c.spare) > 0 {
		c.input = newByteRing(c.spare)
		c.spare = nil
	}
	return out
}

// SetWorkerDirectWrite allows a worker to write a request body's response
// directly while it owns the serialized connection turn. The unsent suffix is
// returned to the dispatcher after the handler completes if the socket blocks.
func (c *Conn) SetWorkerDirectWrite(enabled bool) {
	c.workerDirectWrite.Store(enabled && c.loop.workerDirectWriteBodies)
}

// GrowInput ensures the connection's socket-read ring can accept required bytes
// without repeated power-of-two growth while receiving a known request body.
func (c *Conn) GrowInput(required int) {
	if required <= 0 {
		return
	}
	c.mu.Lock()
	oldCapacity, copied := cap(c.input.data), c.input.size
	c.input.growTo(required)
	c.readTarget.Store(int32(required))
	if c.loop.statsEnabled && cap(c.input.data) > oldCapacity {
		c.loop.readBufferGrowCalls.Add(1)
		c.loop.readBufferGrowCopyBytes.Add(uint64(copied))
	}
	c.mu.Unlock()
}

// RestoreBufferedInput transfers an incomplete request buffer back to the
// connection's read ring. The next EPOLLET read appends directly after the
// existing bytes, avoiding a copy into state.pending on every body fragment.
// If the current buffer cannot hold the known frame, it is grown once here.
func (c *Conn) RestoreBufferedInput(buf []byte, required int) bool {
	if len(buf) == 0 {
		return true
	}
	if required < len(buf) {
		required = len(buf)
	}
	c.mu.Lock()
	if c.closed.Load() || c.input.size != 0 {
		c.mu.Unlock()
		return false
	}
	oldInput, oldSpare := c.input.data, c.spare
	storage := buf
	if cap(storage) < required {
		storage = acquireByteRingStorage(required)
		copy(storage, buf)
		releaseByteRingStorage(buf)
		if c.loop.statsEnabled {
			c.loop.readBufferGrowCalls.Add(1)
			c.loop.readBufferGrowCopyBytes.Add(uint64(len(buf)))
		}
	}
	if len(storage) != cap(storage) {
		storage = storage[:cap(storage)]
	}
	c.input = byteRing{data: storage, write: len(buf) % len(storage), size: len(buf)}
	c.readTarget.Store(int32(required))
	c.spare = nil
	c.mu.Unlock()
	releaseByteRingStorage(oldInput)
	releaseByteRingStorage(oldSpare)
	return true
}

// ReuseInputBuffer transfers an empty request-frame buffer back to the
// connection's socket ring. The worker calls this only after the handler has
// finished using the request body, allowing keep-alive reads to reuse the same
// storage without copying a large body into a second buffer.
func (c *Conn) ReuseInputBuffer(buf []byte) bool {
	if len(buf) != 0 || cap(buf) < defaultReadBuffer || cap(buf) > 128<<10 {
		return false
	}
	c.mu.Lock()
	if c.closed.Load() || c.input.size != 0 {
		c.mu.Unlock()
		return false
	}
	oldInput, oldSpare := c.input.data, c.spare
	c.input = newByteRing(buf[:0])
	c.spare = nil
	c.mu.Unlock()
	releaseByteRingStorage(oldInput)
	releaseByteRingStorage(oldSpare)
	return true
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

// OwnerTurnYieldEnabled reports whether this connection is executed directly
// by a worker-poller owner and can yield buffered protocol work cooperatively.
func (c *Conn) OwnerTurnYieldEnabled() bool { return c != nil && c.poller != nil }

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
	return c.write(p, false)
}

// WriteOwned is the synchronous fast path for the HTTP adapter while it is
// executing inside the owning poller's handler callback. General callers must
// use Write, which always returns socket output to the owner queue.
func (c *Conn) WriteOwned(p []byte) (int, error) {
	n, err := c.write(p, true)
	if err == nil && c.txTimestamp != nil {
		c.MarkTxFlush()
	}
	return n, err
}

func (c *Conn) write(p []byte, ownerCallback bool) (int, error) {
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
	// Direct socket writes are restricted to the current serialized owner
	// callback. In poller mode ordinary Conn.Write calls may come from helper
	// goroutines, so only the HTTP adapter's explicit WriteOwned path can use
	// this fast path.
	directOwner := c.workerActive.Load() && ((c.poller == nil && (c.loop.workerOwnedIO || c.workerDirectWrite.Load())) || (c.poller != nil && ownerCallback))
	if directOwner && c.writeBytes == 0 &&
		len(c.writeBuf) == 0 && len(c.writeInFlight) == 0 {
		for {
			writeRegion := startTraceRegion("epoll.output.direct-write")
			if c.loop.statsEnabled {
				c.loop.directWriteCalls.Add(1)
				c.loop.writeCalls.Add(1)
			}
			var syscallStarted time.Time
			var syscallTID int
			var syscallCPUStart uint64
			var syscallCPUOK bool
			if c.loop.statsEnabled {
				syscallStarted = time.Now()
			}
			if c.loop.cpuStatsEnabled {
				syscallTID, syscallCPUStart, syscallCPUOK = threadCPUTime()
			}
			n, writeErr := unix.Write(c.fd, p)
			var syscallWall uint64
			if c.loop.statsEnabled {
				duration := uint64(time.Since(syscallStarted))
				syscallWall = duration
				c.loop.writeSyscallNs.Add(duration)
				c.loop.writeSyscallSamples.Add(1)
				c.loop.writeSyscallBytes.Add(uint64(max(n, 0)))
				recordLatencyBucket(&c.loop.writeSyscallLatency, duration)

				if n > 0 && n < len(p) {
					c.loop.writeSyscallShort.Add(1)
				}
				if errors.Is(writeErr, unix.EAGAIN) || errors.Is(writeErr, unix.EWOULDBLOCK) {
					c.loop.writeSyscallEAGAIN.Add(1)
				}
			}
			if syscallCPUOK {
				endTID, cpuEnd, ok := threadCPUTime()
				if ok && endTID == syscallTID && cpuEnd >= syscallCPUStart {
					cpu := cpuEnd - syscallCPUStart
					c.loop.writeSyscallCPUNs.Add(cpu)
					c.loop.writeSyscallCPUSamples.Add(1)
					recordLatencyBucket(&c.loop.writeSyscallCPULatency, cpu)
					if syscallWall > cpu {
						c.loop.writeSyscallOffCPUNs.Add(syscallWall - cpu)
						recordLatencyBucket(&c.loop.writeSyscallOffCPULatency, syscallWall-cpu)
					}
				} else {
					c.loop.writeSyscallCPUMigrations.Add(1)
				}
			}
			endTraceRegion(writeRegion)
			if n > 0 {
				if c.txTimestamp != nil {
					c.noteTxWrite(n)
				}
				if c.loop.statsEnabled {
					c.loop.writeBytes.Add(uint64(n))
				}
			}
			if errors.Is(writeErr, unix.EINTR) {
				continue
			}
			if writeErr == nil && n == total {
				if traceCtx != nil {
					trace.Logf(traceCtx, "epoll.output", "direct-bytes=%d", n)
				}
				return total, nil
			}
			if writeErr != nil && !errors.Is(writeErr, unix.EAGAIN) && !errors.Is(writeErr, unix.EWOULDBLOCK) {
				return n, writeErr
			}
			if writeErr != nil && c.loop.statsEnabled {
				c.loop.directWriteEAGAIN.Add(1)
				c.loop.writeEAGAIN.Add(1)
			}
			if n == 0 && writeErr == nil {
				return 0, io.ErrNoProgress
			}
			remaining := p[n:]
			if n > 0 && n < total && c.loop.statsEnabled {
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
				trace.Logf(traceCtx, "epoll.output", "direct-partial=%d/%d", n, total)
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
	c.writePending.Store(true)
	c.armWriteTimerLocked()
	// Worker-poller handlers may write directly while holding the serialized
	// connection turn. Any deferred suffix is returned to the poller when the
	// handler yields; helper goroutines use the normal owner-local queue.
	if !c.loop.workerOwnedIO || !c.workerActive.Load() {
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
		if c.fd >= 0 && c.fd < len(c.poller.connsFast) {
			eventFD = int32(c.fd)
			eventPad = c.pollKey
		} else {
			eventFD = c.pollKey
			eventPad = 0
		}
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
		if c.poller != nil {
			c.requestOwnerCommand(ownerCommandWriteTimeout)
		} else {
			go c.Close()
		}
		return
	}
	if c.writeTimer == nil {
		c.writeTimer = time.AfterFunc(delay, func() {
			c.mu.Lock()
			expired := c.writeBytes > 0 && !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline)
			c.mu.Unlock()
			if expired {
				if c.poller != nil {
					c.requestOwnerCommand(ownerCommandWriteTimeout)
				} else {
					_ = c.Close()
				}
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
						if c.loop.workerOwnedIO || !c.workerActive.Load() {
							if err := c.modifyEventsLocked(false); err != nil {
								endTraceRegion(lockHold)
								c.mu.Unlock()
								return err
							}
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
		}
		var syscallStarted time.Time
		var syscallTID int
		var syscallCPUStart uint64
		var syscallCPUOK bool
		if c.loop.statsEnabled {
			syscallStarted = time.Now()
		}
		if c.loop.cpuStatsEnabled {
			syscallTID, syscallCPUStart, syscallCPUOK = threadCPUTime()
		}
		n, err := unix.Write(c.fd, remaining)
		var syscallWall uint64
		if c.loop.statsEnabled {
			duration := uint64(time.Since(syscallStarted))
			syscallWall = duration
			c.loop.writeSyscallNs.Add(duration)
			c.loop.writeSyscallSamples.Add(1)
			c.loop.writeSyscallBytes.Add(uint64(max(n, 0)))
			recordLatencyBucket(&c.loop.writeSyscallLatency, duration)

			if n > 0 && n < len(remaining) {
				c.loop.writeSyscallShort.Add(1)
			}
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				c.loop.writeSyscallEAGAIN.Add(1)
			}
		}
		if syscallCPUOK {
			endTID, cpuEnd, ok := threadCPUTime()
			if ok && endTID == syscallTID && cpuEnd >= syscallCPUStart {
				cpu := cpuEnd - syscallCPUStart
				c.loop.writeSyscallCPUNs.Add(cpu)
				c.loop.writeSyscallCPUSamples.Add(1)
				recordLatencyBucket(&c.loop.writeSyscallCPULatency, cpu)
				if syscallWall > cpu {
					c.loop.writeSyscallOffCPUNs.Add(syscallWall - cpu)
					recordLatencyBucket(&c.loop.writeSyscallOffCPULatency, syscallWall-cpu)
				}
			} else {
				c.loop.writeSyscallCPUMigrations.Add(1)
			}
		}
		endTraceRegion(writeRegion)

		if n > 0 {
			if c.txTimestamp != nil {
				c.noteTxWrite(n)
			}
			if c.loop.statsEnabled {
				c.loop.writeBytes.Add(uint64(n))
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
					if c.loop.workerOwnedIO || !c.workerActive.Load() {
						if armErr := c.modifyEventsLocked(true); armErr != nil {
							endTraceRegion(lockHold)
							c.mu.Unlock()
							return armErr
						}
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
				if c.loop.workerOwnedIO || !c.workerActive.Load() {
					if err := c.modifyEventsLocked(false); err != nil {
						endTraceRegion(lockHold)
						c.mu.Unlock()
						return err
					}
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
	if l.statsEnabled {
		c.readyQueuedAt.Store(time.Now().UnixNano())
		l.readyQueueEnqueues.Add(1)
	}
	lockAt := l.lockWriteMu(writeMuReadyQueue)
	l.readyPending = append(l.readyPending, c)
	if l.statsEnabled {
		recordAtomicMax(&l.readyQueueDepthMax, uint64(len(l.readyPending)))
	}
	signal := !l.wakePending
	l.wakePending = true
	l.unlockWriteMu(writeMuReadyQueue, lockAt)
	if signal {
		l.wakeDispatcher()
	}
}

// queueWrite coalesces pending output notifications per connection. Normal
// writes use the existing eventfd wakeup; EPOLLOUT is reserved for sockets
// that returned EAGAIN and therefore need kernel-driven retry notification.
func (l *Loop) queueWrite(c *Conn) {
	if c == nil || c.closed.Load() {
		return
	}
	// A worker-poller connection must return deferred writes to its owning
	// event loop. The shared Dispatcher is not running in this mode.
	if c.poller != nil {
		c.poller.queueWrite(c)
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
	if submitter := c.workerSubmitter.Load(); submitter != nil && submitter.tryAppend(c) {
		return
	}
	l.enqueueWrite(c)
}

func (l *Loop) enqueueWrite(c *Conn) {
	lockAt := l.lockWriteMu(writeMuSingleWrite)
	l.writePending = append(l.writePending, c)
	if l.statsEnabled {
		recordAtomicMax(&l.writeQueueDepthMax, uint64(len(l.writePending)))
	}
	signal := !l.wakePending
	l.wakePending = true
	l.unlockWriteMu(writeMuSingleWrite, lockAt)
	if signal {
		l.wakeDispatcher()
	}
}

// queueWriteBatch publishes a group of already-deduplicated connections with
// one lock acquisition and at most one eventfd wakeup.
func (l *Loop) queueWriteBatch(conns []*Conn) {
	if len(conns) == 0 {
		return
	}
	if len(conns) == 1 {
		l.enqueueWrite(conns[0])
		return
	}
	lockAt := l.lockWriteMu(writeMuBatchWrite)
	l.writePending = append(l.writePending, conns...)
	if l.statsEnabled {
		recordAtomicMax(&l.writeQueueDepthMax, uint64(len(l.writePending)))
	}
	signal := !l.wakePending
	l.wakePending = true
	l.unlockWriteMu(writeMuBatchWrite, lockAt)
	if signal {
		l.wakeDispatcher()
	}
	if l.statsEnabled && len(conns) > 1 {
		l.workerSubmitBatches.Add(1)
		l.workerSubmitBatchConns.Add(uint64(len(conns)))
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
	for {
		_, err := unix.Write(l.wakefd, one[:])
		if err == nil {
			return
		}
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if l.statsEnabled {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				l.eventfdWriteEAGAIN.Add(1)
			} else {
				l.eventfdWriteErrors.Add(1)
			}
		}
		return
	}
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
	var drainStarted time.Time
	if l.lockStatsEnabled {
		drainStarted = time.Now()
	}
	// Swap the pending slices with the previous batch buffers instead of
	// copying every queued connection into a second slice. Producers append to
	// the now-detached pending buffers while the dispatcher drains this batch.
	lockAt := l.lockWriteMu(writeMuDrain)
	readyBatch := l.readyPending
	l.readyPending = l.readyBatch[:0]
	l.readyBatch = readyBatch
	writeBatch := l.writePending
	l.writePending = l.writeBatch[:0]
	l.writeBatch = writeBatch
	l.wakePending = false
	l.unlockWriteMu(writeMuDrain, lockAt)

	// Protocol work gets first access to each dispatcher turn. A large burst
	// of completed responses must not keep newly readable requests waiting
	// behind an unbounded socket-write batch.
	for _, c := range readyBatch {
		if l.statsEnabled {
			if queuedAt := c.readyQueuedAt.Swap(0); queuedAt != 0 {
				if waited := time.Now().UnixNano() - queuedAt; waited > 0 {
					l.readyQueueWaitNs.Add(uint64(waited))
					recordLatencyBucket(&l.workerTiming.readyQueueHistogram, uint64(waited))
				}
			}
		}
		l.dispatchReady(c)
	}

	var writeBatchStarted time.Time
	if l.statsEnabled && len(writeBatch) > 0 {
		writeBatchStarted = time.Now()
	}
	writeCount := len(writeBatch)
	if l.lockStatsEnabled {
		l.dispatcherDrainWriteCount.Add(uint64(writeCount))
		recordAtomicMax(&l.dispatcherDrainWriteMax, uint64(writeCount))
	}
	if writeCount > l.writeBatchLimit {
		writeCount = l.writeBatchLimit
	}
	if l.statsEnabled && writeCount > 0 {
		l.writeQueueBatches.Add(1)
		l.writeQueueBatchConns.Add(uint64(writeCount))
	}
	for _, c := range writeBatch[:writeCount] {
		if l.statsEnabled {
			if queuedAt := c.writeQueuedAt.Swap(0); queuedAt != 0 {
				if waited := time.Now().UnixNano() - queuedAt; waited > 0 {
					l.writeQueueWaitNs.Add(uint64(waited))
					recordLatencyBucket(&l.workerTiming.writeQueueHistogram, uint64(waited))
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
		if l.lockStatsEnabled {
			started := time.Now()
			err := c.writeReady()
			duration := uint64(time.Since(started))
			l.dispatchWriteNs.Add(duration)
			l.dispatchWriteSamples.Add(1)
			recordLatencyBucket(&l.dispatchWriteHistogram, duration)
			if err != nil {
				_ = c.Close()
			}
		} else if err := c.writeReady(); err != nil {
			_ = c.Close()
		}
	}
	// Carry an oversized write burst into a later dispatcher turn. Keep its
	// older entries ahead of writes concurrently queued by workers. The extra
	// allocation is limited to overload turns; the common path stays zero-copy.
	if l.statsEnabled && !writeBatchStarted.IsZero() {
		duration := uint64(time.Since(writeBatchStarted))
		l.writeBatchDurationNs.Add(duration)
		recordAtomicMax(&l.writeBatchDurationMaxNs, duration)
		recordLatencyBucket(&l.workerTiming.writeBatchHistogram, duration)
	}
	if writeCount < len(writeBatch) {
		lockAt := l.lockWriteMu(writeMuCarry)
		pending := make([]*Conn, 0, len(writeBatch)-writeCount+len(l.writePending))
		pending = append(pending, writeBatch[writeCount:]...)
		pending = append(pending, l.writePending...)
		l.writePending = pending
		signal := !l.wakePending
		l.wakePending = true
		l.unlockWriteMu(writeMuCarry, lockAt)
		if signal {
			l.wakeDispatcher()
		}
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
	if l.lockStatsEnabled {
		duration := uint64(time.Since(drainStarted))
		l.dispatcherDrainNs.Add(duration)
		l.dispatcherDrainSamples.Add(1)
		recordLatencyBucket(&l.dispatcherDrainHistogram, duration)
	}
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
// poller. In worker-poller mode the timer callback only publishes an owner
// command; the poller applies the timeout and closes the descriptor itself.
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
	if expired && c.poller == nil {
		if c.readErr == nil {
			c.readErr = os.ErrDeadlineExceeded
		}
		c.cond.Broadcast()
	} else if !t.IsZero() && !expired {
		delay := time.Until(t)
		c.readTimer = time.AfterFunc(delay, func() {
			c.mu.Lock()
			expired := !c.closed.Load() && !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline)
			if expired && c.poller == nil {
				if c.readErr == nil {
					c.readErr = os.ErrDeadlineExceeded
				}
				c.cond.Broadcast()
			}
			c.mu.Unlock()
			if expired {
				if c.poller != nil {
					c.requestOwnerCommand(ownerCommandReadTimeout)
				} else {
					_ = c.Close()
				}
			}
		})
	}
	c.mu.Unlock()
	if expired && c.poller != nil {
		c.requestOwnerCommand(ownerCommandReadTimeout)
	} else if expired {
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

// Close requests descriptor teardown. In worker-poller mode the request is
// executed by the owning poller; other modes retain synchronous teardown.
func (c *Conn) Close() error {
	if c.poller != nil && c.poller.running.Load() {
		c.requestOwnerCommand(ownerCommandClose)
		return nil
	}
	return c.closeNow()
}

// closeNow performs descriptor teardown. In worker-poller mode it is called
// by the owning poller command loop; shutdown may use it after the loop stops.
func (c *Conn) closeNow() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.runtimeHandoffState.Store(3)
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
		err = c.netConn.Close() // also interrupts an in-flight Runtime netpoll read
		if c.poller != nil {
			if closeErr := unix.Close(c.fd); err == nil && closeErr != nil && !errors.Is(closeErr, unix.EBADF) {
				err = closeErr
			}
		}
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
