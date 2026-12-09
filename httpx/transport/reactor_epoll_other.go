//go:build !linux

package transport

import (
	"github.com/valyala/fasthttp"
	"net"
)

// Non-Linux platforms deliberately use fasthttp's Standard transport until a
// native kqueue backend is implemented and independently benchmarked.
func (r *Reactor) serveNative(server *fasthttp.Server, listener net.Listener) (bool, error) {
	r.mu.Lock()
	r.fallback = true
	r.mu.Unlock()
	err := server.Serve(listener)
	r.mu.Lock()
	r.fallback = false
	r.mu.Unlock()
	return true, err
}
