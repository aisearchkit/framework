package transport

import (
	"net"
	"time"
)

// reactorConn is the transport-neutral connection contract used by the HTTP
// state machine. Implementations own their buffering and readiness semantics.
type reactorConn interface {
	net.Conn
	Writer() reactorConnWriter
	SetReadTimeout(time.Duration) error
	SetWriteTimeout(time.Duration) error
}

// reactorEventConn adds the event-loop-owned input and lifecycle operations
// required by the incremental HTTP state machine. The parser never accesses a
// concrete poller connection.
type reactorEventConn interface {
	reactorConn
	TakeBuffered() []byte
	PeekBuffered() []byte
	RecycleBuffer([]byte)
	ReadError() error
	Context() any
	SetContext(any)
	SetCloseCallback(func())
}

type reactorConnWriter interface {
	WriteBinary([]byte) (int, error)
	Flush() error
}
