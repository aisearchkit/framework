package transport

import (
	"context"
	"net"

	"github.com/valyala/fasthttp"
)

// Standard uses Go's standard network listener and fasthttp's worker pool.
// It is the portable default and is suitable for TLS and streaming workloads.
type Standard struct{}

func (Standard) Name() string { return "standard" }

func (Standard) Serve(server *fasthttp.Server, listener net.Listener) error {
	return server.Serve(listener)
}

func (Standard) Shutdown(ctx context.Context, server *fasthttp.Server) error {
	return server.ShutdownWithContext(ctx)
}
