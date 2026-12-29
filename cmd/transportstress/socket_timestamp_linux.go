//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"runtime/trace"
	"sync/atomic"
	"syscall"
	"time"
)

// timestampConn is a diagnostic-only client connection. It uses SO_TIMESTAMPNS
// and recvmsg so we can separate kernel packet-receive time from the time the
// Go netpoller returns the bytes to net/http.
type timestampConn struct {
	net.Conn
	raw            syscall.RawConn
	kernelToUserNS atomic.Int64
}

func newTimestampConn(conn net.Conn) (*timestampConn, error) {
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return nil, syscall.EOPNOTSUPP
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return nil, err
	}
	var setupErr error
	if err := raw.Control(func(fd uintptr) {
		setupErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_TIMESTAMPNS, 1)
	}); err != nil {
		return nil, err
	}
	if setupErr != nil {
		return nil, setupErr
	}
	return &timestampConn{Conn: conn, raw: raw}, nil
}

func (c *timestampConn) Read(p []byte) (int, error) {
	var n int
	var recvErr error
	var kernelTimestamp int64
	var oob [128]byte
	err := c.raw.Read(func(fd uintptr) bool {
		var oobn int
		n, oobn, _, _, recvErr = syscall.Recvmsg(int(fd), p, oob[:], syscall.MSG_DONTWAIT)
		if recvErr == syscall.EAGAIN || recvErr == syscall.EWOULDBLOCK || recvErr == syscall.EINTR {
			n = 0
			return false
		}
		if recvErr != nil {
			return true
		}
		if oobn > 0 {
			messages, parseErr := syscall.ParseSocketControlMessage(oob[:oobn])
			if parseErr == nil {
				for _, message := range messages {
					if message.Header.Level != syscall.SOL_SOCKET || message.Header.Type != syscall.SO_TIMESTAMPNS || len(message.Data) < 16 {
						continue
					}
					sec := int64(binary.NativeEndian.Uint64(message.Data[0:8]))
					nsec := int64(binary.NativeEndian.Uint64(message.Data[8:16]))
					kernelTimestamp = sec*int64(time.Second) + nsec
				}
			}
		}
		return true
	})
	if err != nil {
		return n, err
	}
	if recvErr != nil {
		return n, recvErr
	}
	if kernelTimestamp != 0 {
		delay := time.Now().UnixNano() - kernelTimestamp
		c.kernelToUserNS.Store(delay)
		if trace.IsEnabled() {
			trace.Logf(context.Background(), "transportstress.socket-read", "kernel-rx-to-user-ns=%d", delay)
		}
	}
	if n == 0 && len(p) > 0 {
		return 0, io.EOF
	}
	return n, nil
}
