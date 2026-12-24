// Package transport provides network transports for the fasthttp HTTP engine.
//
// A transport owns connection acceptance and connection lifecycle. Standard
// delegates the complete HTTP connection loop to fasthttp. Reactor drives an
// HTTP/1.x request lifecycle from native Linux epoll events while using fasthttp's public
// Request, Response, and RequestHandler APIs for protocol and application work.
package transport

import (
	"context"
	"net"

	"github.com/valyala/fasthttp"
)

// Transport serves a fasthttp server over a network listener.
// Standard is the compatibility baseline. An alternative implementation must
// document unsupported fasthttp features and use Standard fallback whenever a
// configured feature cannot be preserved safely.
type Transport interface {
	// Name returns a stable, user-facing transport name.
	Name() string
	// Serve blocks until the listener stops or a permanent serving error occurs.
	Serve(server *fasthttp.Server, listener net.Listener) error
	// Shutdown gracefully stops the transport and waits for active requests.
	Shutdown(ctx context.Context, server *fasthttp.Server) error
}
