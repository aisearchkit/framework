// Package transport provides network transports for the fasthttp HTTP engine.
//
// A transport owns connection acceptance and lifecycle only. HTTP parsing,
// request handling, keep-alive, and response serialization remain in fasthttp.
package transport

import (
	"context"
	"net"

	"github.com/valyala/fasthttp"
)

// Transport serves a fasthttp server over a network listener.
// Implementations must preserve fasthttp's net.Conn lifecycle semantics.
type Transport interface {
	// Name returns a stable, user-facing transport name.
	Name() string
	// Serve blocks until the listener stops or a permanent serving error occurs.
	Serve(server *fasthttp.Server, listener net.Listener) error
	// Shutdown gracefully stops the transport and waits for active requests.
	Shutdown(ctx context.Context, server *fasthttp.Server) error
}
