//go:build linux

package epoll

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
)

// LoopGroup owns independent epoll instances behind one acceptor. Accepted
// sockets are distributed round-robin; each poller has its own dispatcher,
// eventfd, connection table and bounded worker queue.
type LoopGroup struct {
	loops   []*Loop
	next    atomic.Uint64
	started atomic.Bool
	done    chan struct{}
}

// NewGroup creates pollers independent from one another. workers is the total
// request-worker budget; pollers is capped by the worker budget so every poller
// has at least one worker.
func NewGroup(workers, pollers int) (*LoopGroup, error) {
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0) * 2
	}
	if workers < 1 {
		workers = 1
	}
	if pollers <= 0 {
		pollers = runtime.GOMAXPROCS(0)
	}
	if pollers < 1 {
		pollers = 1
	}
	if pollers > workers {
		pollers = workers
	}
	g := &LoopGroup{loops: make([]*Loop, 0, pollers), done: make(chan struct{})}
	baseWorkers, extraWorkers := workers/pollers, workers%pollers
	for i := 0; i < pollers; i++ {
		perPollerWorkers := baseWorkers
		if i < extraWorkers {
			perPollerWorkers++
		}
		loop, err := New(perPollerWorkers)
		if err != nil {
			for _, created := range g.loops {
				created.shutdown()
			}
			return nil, err
		}
		g.loops = append(g.loops, loop)
	}
	g.loops[0].acceptDistributor = g.distribute
	return g, nil
}

func (g *LoopGroup) distribute(conn net.Conn) error {
	if len(g.loops) == 0 {
		return net.ErrClosed
	}
	index := (g.next.Add(1) - 1) % uint64(len(g.loops))
	return g.loops[index].enqueueAccepted(conn)
}

// ServeWithHandlers runs one accept loop and one independent dispatcher per
// epoll instance. Only the first loop owns the listener; all others receive
// accepted sockets through their private accepted queues.
func (g *LoopGroup) ServeWithHandlers(listener net.Listener, onAccept func(*Conn) error, ready ReadyHandler, handler Handler) error {
	if len(g.loops) == 0 || g.loops[0].closed.Load() {
		return net.ErrClosed
	}
	if listener == nil || handler == nil {
		return errors.New("epoll: listener and handler are required")
	}
	if !g.started.CompareAndSwap(false, true) {
		return errors.New("epoll: loop group already serving")
	}
	defer close(g.done)

	var wg sync.WaitGroup
	errCh := make(chan error, len(g.loops)-1)
	for _, loop := range g.loops[1:] {
		wg.Add(1)
		go func(loop *Loop) {
			defer wg.Done()
			if err := loop.ServeWithHandlers(nil, onAccept, ready, handler); err != nil {
				select {
				case errCh <- err:
				default:
				}
				g.loops[0].shutdown()
			}
		}(loop)
	}

	err := g.loops[0].ServeWithHandlers(listener, onAccept, ready, handler)
	for _, loop := range g.loops[1:] {
		loop.shutdown()
	}
	wg.Wait()
	select {
	case shardErr := <-errCh:
		if err == nil {
			err = shardErr
		}
	default:
	}
	return err
}

// Shutdown closes every poller before waiting, so one busy shard cannot keep
// the remaining dispatchers and acceptor alive.
func (g *LoopGroup) Shutdown(ctx context.Context) error {
	for _, loop := range g.loops {
		loop.shutdown()
	}
	if !g.started.Load() {
		return nil
	}
	select {
	case <-g.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
