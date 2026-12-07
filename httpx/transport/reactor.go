package transport

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/cloudwego/netpoll"
	"github.com/valyala/fasthttp"
)

// Reactor uses an event-driven listener and connection runtime while keeping
// fasthttp as the sole HTTP protocol engine. Each accepted connection is handed
// to fasthttp through its public ServeConn API.
//
// Streaming request bodies deliberately use Standard: the event runtime reads
// ahead into per-connection buffers, which is not the desired memory profile for
// long-lived or large-body streams.
type Reactor struct {
	mu   sync.Mutex
	loop netpoll.EventLoop
}

func NewReactor() *Reactor { return &Reactor{} }

func (*Reactor) Name() string { return "reactor" }

func (r *Reactor) Serve(server *fasthttp.Server, listener net.Listener) error {
	if server.StreamRequestBody {
		return server.Serve(listener)
	}

	// TLS listeners and platforms without a supported event-loop implementation
	// cannot be converted. Keep the original listener and fall back transparently.
	pollListener, err := netpoll.ConvertListener(listener)
	if err != nil || pollListener == nil {
		return server.Serve(listener)
	}

	loop, err := netpoll.NewEventLoop(func(_ context.Context, conn netpoll.Connection) error {
		// ServeConn owns and closes conn. It uses the Connection's net.Conn
		// Read/Write methods, which wait for poller input and flush output.
		_ = server.ServeConn(conn)
		return nil
	})
	if err != nil || loop == nil {
		return server.Serve(listener)
	}

	r.mu.Lock()
	r.loop = loop
	r.mu.Unlock()
	return loop.Serve(pollListener)
}

func (r *Reactor) Shutdown(ctx context.Context, server *fasthttp.Server) error {
	r.mu.Lock()
	loop := r.loop
	r.loop = nil
	r.mu.Unlock()

	var loopErr error
	if loop != nil {
		loopErr = loop.Shutdown(ctx)
	}
	serverErr := server.ShutdownWithContext(ctx)
	return errors.Join(loopErr, serverErr)
}
