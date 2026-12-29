//go:build linux

package epoll

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// workerPoller owns an independent epoll instance and the complete I/O
// lifecycle for its connections. It handles readiness, protocol callbacks
// and deferred writes without handing a connection to another goroutine.
type workerPoller struct {
	loop                       *Loop
	id                         int
	epfd                       int
	started                    atomic.Bool
	running                    atomic.Bool
	assigned                   atomic.Uint64
	wakefd                     int
	accepted                   chan net.Conn
	nextKey                    atomic.Uint32
	connsMu                    sync.RWMutex
	conns                      map[int32]*Conn
	connsFast                  []atomic.Pointer[Conn]
	writeMu                    sync.Mutex
	writeQueue                 []*Conn
	writeQueueLimit            int
	writeBatch                 []*Conn
	wakeQueued                 bool
	writeQueueScan             bool
	commandMu                  sync.Mutex
	commandQueue               []*Conn
	commandLimit               int
	commandBatch               []*Conn
	commandWake                bool
	commandScan                bool
	statsSocketEvents          atomic.Uint64
	statsWakeEvents            atomic.Uint64
	statsStaleEvents           atomic.Uint64
	statsConnTurns             atomic.Uint64
	statsReadCalls             atomic.Uint64
	statsReadBytes             atomic.Uint64
	statsReadEAGAIN            atomic.Uint64
	statsWaitCalls             atomic.Uint64
	statsWaitEvents            atomic.Uint64
	statsBatchMax              atomic.Uint64
	statsBatchSize             [workerLatencyBuckets]atomic.Uint64
	statsTurnNs                atomic.Uint64
	statsTurnCPUNs             atomic.Uint64
	statsTurnOffCPUNs          atomic.Uint64
	statsTurnOffCPULatency     [workerLatencyBuckets]atomic.Uint64
	statsTurnCPUSamples        atomic.Uint64
	statsTurnCPUMigrations     atomic.Uint64
	statsTurnCPULatency        [workerLatencyBuckets]atomic.Uint64
	statsTurnMaxNs             atomic.Uint64
	statsTurnLatency           [workerLatencyBuckets]atomic.Uint64
	statsReadLatency           [workerLatencyBuckets]atomic.Uint64
	statsReadyLatency          [workerLatencyBuckets]atomic.Uint64
	statsHandlerLatency        [workerLatencyBuckets]atomic.Uint64
	statsWriteLatency          [workerLatencyBuckets]atomic.Uint64
	statsReleaseLatency        [workerLatencyBuckets]atomic.Uint64
	statsReadMaxNs             atomic.Uint64
	statsReadyMaxNs            atomic.Uint64
	statsHandlerMaxNs          atomic.Uint64
	statsWriteMaxNs            atomic.Uint64
	statsReleaseMaxNs          atomic.Uint64
	continuations              []*Conn
	continuationBatch          []*Conn
	statsContinuationEnqueued  atomic.Uint64
	statsContinuationProcessed atomic.Uint64
	statsContinuationQueueMax  atomic.Uint64
	statsReadBudgetYields      atomic.Uint64
	statsProtocolYields        atomic.Uint64
	statsBatchQueueDelay       [workerLatencyBuckets]atomic.Uint64
	statsBatchLatency          [workerLatencyBuckets]atomic.Uint64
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
		accepted: make(chan net.Conn, queueSize),
		conns:    make(map[int32]*Conn), connsFast: make([]atomic.Pointer[Conn], 1<<16),
		writeQueue: make([]*Conn, 0, max(1, queueSize)), writeQueueLimit: max(1, queueSize), writeBatch: make([]*Conn, 0, max(1, queueSize)),
		commandQueue: make([]*Conn, 0, max(1, queueSize)), commandLimit: max(1, queueSize), commandBatch: make([]*Conn, 0, max(1, queueSize)),
	}, nil
}

const (
	workerPollerExpandAt = 1536
	workerPollerShrinkAt = 1024
)

func (l *Loop) updateWorkerPollerLimit() int {
	total := len(l.workerPollers)
	if total <= 2 {
		return total
	}
	l.connsMu.RLock()
	active := len(l.conns)
	l.connsMu.RUnlock()
	current := int(l.workerPollerLimit.Load())
	switch {
	case current < total && active >= workerPollerExpandAt:
		if l.workerPollerStart != nil {
			for i := current; i < total; i++ {
				l.workerPollerStart(l.workerPollers[i])
			}
		}
		l.workerPollerLimit.Store(int32(total))
		return total
	case current > 2 && active < workerPollerShrinkAt:
		l.workerPollerLimit.Store(2)
		return 2
	default:
		return current
	}
}

// leastLoadedWorkerPoller balances registered and not-yet-registered sockets.
// Counting the accepted channel is important: otherwise a busy poller can look
// artificially empty while its owner is still draining the accept backlog.
// Ties rotate so the initial population is even.
func leastLoadedWorkerPoller(pollers []*workerPoller, limit int, sequence uint64) *workerPoller {
	if limit < 1 {
		return nil
	}
	if limit > len(pollers) {
		limit = len(pollers)
	}
	start := int(sequence % uint64(limit))
	selected, minimum := -1, int(^uint(0)>>1)
	for offset := 0; offset < limit; offset++ {
		index := (start + offset) % limit
		p := pollers[index]
		p.connsMu.RLock()
		count := len(p.conns) + len(p.accepted)
		p.connsMu.RUnlock()
		if count < minimum {
			selected, minimum = index, count
		}
	}
	return pollers[selected]
}

func (l *Loop) serveWorkerPollers() error {
	pollerCount := l.workers
	if pollerCount < 1 {
		pollerCount = 1
	}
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
		poller.id = i
		pollers = append(pollers, poller)
	}
	l.workerPollers = pollers
	initialLimit := min(2, len(pollers))
	l.workerPollerLimit.Store(int32(initialLimit))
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
	l.workerPollerStart = func(p *workerPoller) {
		if !p.started.CompareAndSwap(false, true) {
			return
		}
		pollersWG.Add(1)
		go func() {
			defer pollersWG.Done()
			if err := p.run(); err != nil && !l.closed.Load() {
				select {
				case pollerErrors <- err:
				default:
				}
			}
		}()
	}
	for i := 0; i < initialLimit; i++ {
		l.workerPollerStart(pollers[i])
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
	pollersWG.Wait()
	for _, poller := range pollers {
		if !poller.started.Load() {
			_ = unix.Close(poller.wakefd)
			_ = unix.Close(poller.epfd)
		}
	}
	l.workerPollerStart = nil
	close(l.serveDone)
	l.reportStats()
	if errors.Is(serveErr, net.ErrClosed) || errors.Is(serveErr, syscall.EBADF) {
		return nil
	}
	return serveErr
}

const workerPollerEventBatch = 256

func (p *workerPoller) run() error {
	if trace.IsEnabled() {
		trace.Logf(context.Background(), "epoll.owner", "poller-start id=%d", p.id)
	}
	p.running.Store(true)
	defer p.running.Store(false)
	defer unix.Close(p.wakefd)
	defer unix.Close(p.epfd)
	events := make([]unix.EpollEvent, workerPollerEventBatch)
	for {
		if p.loop.closed.Load() {
			p.closeAllOwned()
			return nil
		}
		p.registerAccepted()
		waitTimeout := 100
		if len(p.continuations) > 0 {
			// Poll for fresh socket events between bounded continuation slices.
			waitTimeout = 0
		}
		var waitStarted time.Time
		if p.loop.statsEnabled {
			waitStarted = time.Now()
		}
		n, err := unix.EpollWait(p.epfd, events, waitTimeout)
		if p.loop.statsEnabled {
			p.loop.pollerWaitNs.Add(uint64(time.Since(waitStarted)))
		}
		p.loop.recordEpollWait(n)
		if p.loop.statsEnabled {
			p.statsWaitCalls.Add(1)
			if n > 0 {
				p.statsWaitEvents.Add(uint64(n))
				recordLatencyBucket(&p.statsBatchSize, uint64(n))
				recordAtomicMax(&p.statsBatchMax, uint64(n))
			}
		}
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if p.loop.closed.Load() || errors.Is(err, unix.EBADF) {
				p.closeAllOwned()
				return nil
			}
			return fmt.Errorf("worker epoll wait: %w", err)
		}
		var batchStarted time.Time
		if p.loop.statsEnabled {
			batchStarted = time.Now()
		}
		for i := 0; i < n; i++ {
			key := events[i].Fd
			if int(key) == p.wakefd {
				if p.loop.statsEnabled {
					p.loop.pollerWakeEvents.Add(1)
					p.statsWakeEvents.Add(1)
				}
				p.drainWake()
				p.registerAccepted()
				p.drainOwnerCommands()
				p.drainPendingWrites()
				continue
			}
			// This measures queueing within the userspace epoll batch, not the
			// time since the kernel first observed socket readiness.
			var batchQueueDelay uint64
			if p.loop.statsEnabled {
				p.loop.pollerSocketEvents.Add(1)
				p.statsSocketEvents.Add(1)
				batchQueueDelay = uint64(time.Since(batchStarted))
				recordLatencyBucket(&p.statsBatchQueueDelay, batchQueueDelay)
			}
			var lookupStarted time.Time
			if p.loop.statsEnabled {
				lookupStarted = time.Now()
			}
			var conn *Conn
			fd := int(key)
			if fd >= 0 && fd < len(p.connsFast) {
				conn = p.connsFast[fd].Load()
				if conn == nil || conn.pollKey != events[i].Pad {
					if p.loop.statsEnabled {
						p.loop.pollerStaleEvents.Add(1)
						p.loop.pollerLookupNs.Add(uint64(time.Since(lookupStarted)))
					}
					continue
				}
			} else {
				p.connsMu.RLock()
				conn = p.conns[key]
				p.connsMu.RUnlock()
			}
			if p.loop.statsEnabled {
				p.loop.pollerLookupNs.Add(uint64(time.Since(lookupStarted)))
			}
			if conn == nil || conn.closed.Load() {
				if p.loop.statsEnabled {
					p.loop.pollerStaleEvents.Add(1)
					p.statsStaleEvents.Add(1)
				}
				continue
			}
			if conn.txTimestamp != nil {
				if _, _, err := conn.drainTxTimestamps(); err != nil {
					conn.setReadError(err)
					_ = conn.Close()
					continue
				}
			}
			if events[i].Events&unix.EPOLLRDHUP != 0 {
				conn.readHangupPending.Store(true)
			}
			if conn.continuationQueued.Load() {
				continue
			}
			var turnStarted time.Time
			var turnTID int
			var turnCPUStart uint64
			var turnCPUOK bool
			if p.loop.statsEnabled {
				turnStarted = time.Now()
			}
			if p.loop.cpuStatsEnabled {
				turnTID, turnCPUStart, turnCPUOK = threadCPUTime()
			}
			turnRegion := startTraceRegion("epoll.owner.turn")
			p.loop.processWorkerPollerConn(conn)
			endTraceRegion(turnRegion)
			if p.loop.statsEnabled {
				duration := uint64(time.Since(turnStarted))
				if turnCPUOK {
					endTID, cpuEnd, ok := threadCPUTime()
					if ok && endTID == turnTID && cpuEnd >= turnCPUStart {
						cpu := cpuEnd - turnCPUStart
						p.statsTurnCPUNs.Add(cpu)
						p.statsTurnCPUSamples.Add(1)
						recordLatencyBucket(&p.statsTurnCPULatency, cpu)
						if duration > cpu {
							offCPU := duration - cpu
							p.statsTurnOffCPUNs.Add(offCPU)
							recordLatencyBucket(&p.statsTurnOffCPULatency, offCPU)
						}
					} else {
						p.statsTurnCPUMigrations.Add(1)
					}
				}
				p.loop.pollerConnTurnNs.Add(duration)
				p.loop.pollerConnTurns.Add(1)
				p.statsConnTurns.Add(1)
				p.statsTurnNs.Add(duration)
				recordAtomicMax(&p.statsTurnMaxNs, duration)
				recordLatencyBucket(&p.statsTurnLatency, duration)
			}
		}
		if p.loop.statsEnabled {
			batchDuration := uint64(time.Since(batchStarted))
			p.loop.pollerEventLoopNs.Add(batchDuration)
			recordLatencyBucket(&p.statsBatchLatency, batchDuration)
		}
		p.drainContinuations(32)
	}
}

// enqueueContinuation is owner-only. A continuation is a connection whose
// protocol state already contains complete work, so it must not wait for a new
// EPOLLET edge. The bounded drain below interleaves it with fresh epoll events.
func (p *workerPoller) enqueueContinuation(conn *Conn) {
	if conn == nil || conn.closed.Load() || !conn.continuationQueued.CompareAndSwap(false, true) {
		return
	}
	p.continuations = append(p.continuations, conn)
	if p.loop.statsEnabled {
		p.statsContinuationEnqueued.Add(1)
		recordAtomicMax(&p.statsContinuationQueueMax, uint64(len(p.continuations)))
	}
}

func (p *workerPoller) drainContinuations(limit int) {
	if limit < 1 || len(p.continuations) == 0 {
		return
	}
	batch := p.continuations
	p.continuations = p.continuationBatch[:0]
	p.continuationBatch = batch
	count := min(limit, len(batch))
	// Carry unprocessed entries into the next slice before running callbacks;
	// callbacks may enqueue themselves again, so the two backing arrays must
	// not alias while a continuation is being processed.
	p.continuations = append(p.continuations, batch[count:]...)
	for _, conn := range batch[:count] {
		if p.loop.statsEnabled {
			p.statsContinuationProcessed.Add(1)
		}
		conn.continuationQueued.Store(false)
		if !conn.closed.Load() && !p.loop.closed.Load() {
			p.loop.processWorkerPollerConn(conn)
		}
	}
	for i := range batch {
		batch[i] = nil
	}
	p.continuationBatch = batch[:0]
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
			var dupErr error
			controlErr := raw.Control(func(value uintptr) {
				fd, dupErr = unix.Dup(int(value))
			})
			if controlErr != nil || dupErr != nil || fd < 0 {
				if fd >= 0 {
					_ = unix.Close(fd)
				}
				_ = nc.Close()
				continue
			}
			unix.CloseOnExec(fd)
			var txTimestamp *txTimestampState
			if txTimestampDiagnosticEnabled() {
				if err := enableTxSoftwareTimestamp(fd); err != nil {
					// Diagnostics must never reject an otherwise valid accepted socket.
					log.Printf("[TX_TIMESTAMP] enable failed: %v", err)
				} else {
					txTimestamp = &txTimestampState{}
				}
			}
			if err := unix.SetNonblock(fd, true); err != nil {
				_ = unix.Close(fd)
				_ = nc.Close()
				continue
			}
			localAddr, remoteAddr := nc.LocalAddr(), nc.RemoteAddr()
			// The duplicate is now the sole socket descriptor owned by this
			// poller. Closing the original net.Conn unregisters its FD from the
			// Go runtime netpoller; pollKey prevents stale events from matching a
			// later connection when the numeric socket FD is reused.
			key := int32(p.nextKey.Add(1) | (1 << 31))
			conn := &Conn{loop: p.loop, poller: p, localAddr: localAddr, remoteAddr: remoteAddr, pollKey: key, fd: fd, input: newByteRing(make([]byte, 0, defaultReadBuffer)), wake: make(chan struct{}, 1), txTimestamp: txTimestamp}
			if p.loop.runtimeHandoff {
				conn.netConn = nc
			}
			conn.cond = sync.NewCond(&conn.mu)
			eventFD, eventPad := key, int32(0)
			if fd >= 0 && fd < len(p.connsFast) {
				eventFD, eventPad = int32(fd), key
			}
			event := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLRDHUP | unix.EPOLLET, Fd: eventFD, Pad: eventPad}
			if err := unix.EpollCtl(p.epfd, unix.EPOLL_CTL_ADD, fd, event); err != nil {
				_ = unix.Close(fd)
				_ = nc.Close()
				continue
			}
			conn.registered = true
			p.loop.connsMu.Lock()
			p.connsMu.Lock()
			p.loop.conns[fd] = conn
			p.conns[key] = conn
			if fd >= 0 && fd < len(p.connsFast) {
				p.connsFast[fd].Store(conn)
			}
			p.connsMu.Unlock()
			p.loop.connsMu.Unlock()
			if !p.loop.runtimeHandoff {
				_ = nc.Close()
			}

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

const (
	ownerCommandClose uint32 = 1 << iota
	ownerCommandReadTimeout
	ownerCommandWriteTimeout
	ownerCommandRuntimeRead
)

// requestOwnerCommand coalesces lifecycle operations per connection. The
// bounded queue is only the fast path; overflow is recovered by scanning the
// owning poller's connection registry, so close/deadline commands are never
// dropped and never migrate to a global dispatcher.
func (c *Conn) requestOwnerCommand(command uint32) {
	if c == nil || c.poller == nil || c.closed.Load() {
		return
	}
	c.ownerCommands.Or(command)
	p := c.poller
	if !c.ownerCommandQueued.CompareAndSwap(false, true) {
		return
	}
	p.commandMu.Lock()
	if p.commandLimit < 1 {
		p.commandLimit = max(1, cap(p.commandQueue))
	}
	if len(p.commandQueue) < p.commandLimit {
		p.commandQueue = append(p.commandQueue, c)
	} else {
		p.commandScan = true
	}
	wake := !p.commandWake
	p.commandWake = true
	p.commandMu.Unlock()
	if wake {
		p.wake()
	}
}

func (p *workerPoller) drainOwnerCommands() {
	p.commandMu.Lock()
	batch := p.commandQueue
	p.commandQueue = p.commandBatch[:0]
	p.commandBatch = batch
	scan := p.commandScan
	p.commandScan = false
	p.commandWake = false
	p.commandMu.Unlock()
	for _, conn := range batch {
		conn.ownerCommandQueued.Store(false)
	}
	if scan {
		p.connsMu.RLock()
		for _, conn := range p.conns {
			if conn.ownerCommandQueued.CompareAndSwap(true, false) {
				batch = append(batch, conn)
			}
		}
		p.connsMu.RUnlock()
	}
	for _, conn := range batch {
		commands := conn.ownerCommands.Swap(0)
		if commands == 0 || conn.closed.Load() {
			continue
		}
		if commands&ownerCommandReadTimeout != 0 {
			conn.mu.Lock()
			if !conn.readDeadline.IsZero() && !time.Now().Before(conn.readDeadline) {
				if conn.readErr == nil {
					conn.readErr = os.ErrDeadlineExceeded
				}
				conn.cond.Broadcast()
			} else {
				commands &^= ownerCommandReadTimeout
			}
			conn.mu.Unlock()
		}
		if commands&ownerCommandWriteTimeout != 0 {
			conn.mu.Lock()
			if conn.writeBytes == 0 || conn.writeDeadline.IsZero() || time.Now().Before(conn.writeDeadline) {
				commands &^= ownerCommandWriteTimeout
			}
			conn.mu.Unlock()
		}
		if commands&(ownerCommandClose|ownerCommandReadTimeout|ownerCommandWriteTimeout) != 0 {
			_ = conn.closeNow()
			continue
		}
		if commands&ownerCommandRuntimeRead != 0 {
			conn.completeRuntimeHandoff()
		}
	}
	for i := range batch {
		batch[i] = nil
	}
	p.commandBatch = batch[:0]
}

func (p *workerPoller) closeAllOwned() {
	p.connsMu.RLock()
	all := make([]*Conn, 0, len(p.conns))
	for _, conn := range p.conns {
		all = append(all, conn)
	}
	p.connsMu.RUnlock()
	for _, conn := range all {
		_ = conn.closeNow()
	}
}

// queueWrite hands deferred output back to the poller that owns this socket.
// One eventfd notification covers the whole pending batch.
func (p *workerPoller) queueWrite(conn *Conn) {
	if conn == nil || conn.closed.Load() || !conn.writeQueued.CompareAndSwap(false, true) {
		return
	}
	p.writeMu.Lock()
	if p.writeQueueLimit < 1 {
		p.writeQueueLimit = max(1, cap(p.writeQueue))
	}
	// The primary owner-local queue has a hard capacity. A full queue does
	// not drop work: the connection remains marked queued and the poller
	// performs one registry scan on the next wake to collect overflow entries.
	if len(p.writeQueue) < p.writeQueueLimit {
		p.writeQueue = append(p.writeQueue, conn)
	} else {
		p.writeQueueScan = true
	}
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
	scanOverflow := p.writeQueueScan
	p.writeQueueScan = false
	p.wakeQueued = false
	p.writeMu.Unlock()
	// Clear the queued bit before the overflow scan. A concurrent publisher
	// can then either append a fresh queue entry or be discovered by the scan.
	for _, conn := range batch {
		conn.writeQueued.Store(false)
	}
	if scanOverflow {
		p.connsMu.RLock()
		for _, conn := range p.conns {
			if conn.writeQueued.CompareAndSwap(true, false) {
				batch = append(batch, conn)
			}
		}
		p.connsMu.RUnlock()
	}
	for _, conn := range batch {
		if conn.closed.Load() || (!conn.writePending.Load() && !conn.closeAfterWritePending.Load()) {
			continue
		}
		if err := conn.writeReady(); err != nil {
			_ = conn.Close()
			continue
		}
		p.resumeContinuationAfterWrite(conn)
	}
	for i := range batch {
		batch[i] = nil
	}
	p.writeBatch = batch[:0]
}

func (p *workerPoller) resumeContinuationAfterWrite(conn *Conn) {
	if conn != nil && !conn.writePending.Load() && conn.continuationAfterWrite.Swap(false) {
		p.enqueueContinuation(conn)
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
	if conn.fd >= 0 && conn.fd < len(p.connsFast) {
		p.connsFast[conn.fd].CompareAndSwap(conn, nil)
	}
	p.connsMu.Lock()
	if p.conns[conn.pollKey] == conn {
		delete(p.conns, conn.pollKey)
	}
	p.connsMu.Unlock()
}

// startRuntimeHandoff pauses this poller's duplicate descriptor and lets the
// Go runtime netpoller wait for the next fragment on the retained public
// net.Conn. The goroutine owns only its scratch buffer; it never touches the
// connection input ring or protocol state.
func (c *Conn) startRuntimeHandoff() bool {
	if c == nil || c.poller == nil || c.netConn == nil || c.closed.Load() {
		return false
	}
	if !c.runtimeHandoffState.CompareAndSwap(0, 1) {
		return false
	}
	if err := unix.EpollCtl(c.poller.epfd, unix.EPOLL_CTL_DEL, c.fd, nil); err != nil && !errors.Is(err, unix.ENOENT) {
		c.runtimeHandoffState.CompareAndSwap(1, 0)
		return false
	}
	c.registered = false
	generation := c.runtimeHandoffGeneration.Add(1)
	go func() {
		buffer := make([]byte, 32<<10)
		n, readErr := c.netConn.Read(buffer)
		if n > 0 {
			buffer = buffer[:n]
		} else {
			buffer = nil
		}
		c.runtimeHandoffMu.Lock()
		if c.runtimeHandoffGeneration.Load() != generation || c.closed.Load() {
			c.runtimeHandoffMu.Unlock()
			return
		}
		c.runtimeHandoffData = buffer
		c.runtimeHandoffErr = readErr
		c.runtimeHandoffMu.Unlock()
		if !c.runtimeHandoffState.CompareAndSwap(1, 2) {
			return
		}
		c.requestOwnerCommand(ownerCommandRuntimeRead)
	}()
	return true
}

// completeRuntimeHandoff runs only on the owning poller. It merges the
// scratch bytes into the existing input ring (which may already contain the
// HTTP header/body prefix), re-registers the duplicate descriptor, and then
// resumes the ordinary read/ready/handler turn. Bytes beyond the current
// request frame are deliberately retained for HTTP pipelining.
func (c *Conn) completeRuntimeHandoff() {
	if c == nil || c.closed.Load() || c.poller == nil || c.runtimeHandoffState.Load() != 2 {
		return
	}
	c.runtimeHandoffMu.Lock()
	data, readErr := c.runtimeHandoffData, c.runtimeHandoffErr
	c.runtimeHandoffData, c.runtimeHandoffErr = nil, nil
	c.runtimeHandoffMu.Unlock()
	if len(data) > 0 {
		c.mu.Lock()
		if !c.closed.Load() {
			remaining := data
			for len(remaining) > 0 {
				writable := c.input.writable()
				n := copy(writable, remaining)
				c.input.commitWrite(n)
				remaining = remaining[n:]
			}
		}
		c.mu.Unlock()
	}
	if readErr != nil {
		if errors.Is(readErr, io.EOF) {
			// net.Conn.Read may return both data and EOF. Preserve the bytes
			// first, then expose half-close to the normal owner turn.
			c.markReadClosed()
			c.setReadError(io.EOF)
		} else {
			_ = c.closeNow()
			return
		}
	}
	if c.closed.Load() {
		return
	}
	c.mu.Lock()
	shouldRegister := !c.closeAfterWrite && !c.closed.Load()
	c.mu.Unlock()
	if shouldRegister {
		eventFD, eventPad := int32(c.fd), c.pollKey
		if c.fd < 0 || c.fd >= len(c.poller.connsFast) {
			eventFD, eventPad = c.pollKey, 0
		}
		event := &unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLRDHUP | unix.EPOLLET, Fd: eventFD, Pad: eventPad}
		if err := unix.EpollCtl(c.poller.epfd, unix.EPOLL_CTL_ADD, c.fd, event); err != nil {
			_ = c.closeNow()
			return
		}
		c.registered = true
	}
	if !c.runtimeHandoffState.CompareAndSwap(2, 0) {
		_ = c.closeNow()
		return
	}
	c.loop.processWorkerPollerConn(c)
}
