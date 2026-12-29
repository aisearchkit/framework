//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"io"
	"log"
	"net"
	"os"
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
	raw               syscall.RawConn
	kernelToUserNS    atomic.Int64
	awaitingFirstByte atomic.Bool
	logFirstByte      bool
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
	timestamped := &timestampConn{Conn: conn, raw: raw, logFirstByte: os.Getenv("FRAMEWORK_TRANSPORTSTRESS_RX_TIMESTAMP_LOG") == "1"}
	timestamped.awaitingFirstByte.Store(true)
	return timestamped, nil
}

func (c *timestampConn) Write(p []byte) (int, error) {
	c.awaitingFirstByte.Store(true)
	return c.Conn.Write(p)
}

func (c *timestampConn) Read(p []byte) (int, error) {
	var readStartNS int64
	if trace.IsEnabled() {
		readStartNS = time.Now().UnixNano()
		trace.Logf(context.Background(), "transportstress.read", "phase=read-enter local=%s remote=%s unix_ns=%d", c.LocalAddr(), c.RemoteAddr(), readStartNS)
	}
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
		userReadNS := time.Now().UnixNano()
		delay := userReadNS - kernelTimestamp
		c.kernelToUserNS.Store(delay)
		if c.awaitingFirstByte.CompareAndSwap(true, false) {
			if trace.IsEnabled() {
				trace.Logf(context.Background(), "transportstress.read", "phase=read-return local=%s remote=%s kernel_rx_unix_ns=%d read_enter_unix_ns=%d go_read_unix_ns=%d", c.LocalAddr(), c.RemoteAddr(), kernelTimestamp, readStartNS, userReadNS)
			}
			if c.logFirstByte {
				if readStartNS != 0 {
					log.Printf("[RX_TIMESTAMP] local=%s remote=%s kernel_rx_unix_ns=%d read_enter_unix_ns=%d go_read_unix_ns=%d kernel_rx_to_go_read_ns=%d", c.LocalAddr(), c.RemoteAddr(), kernelTimestamp, readStartNS, userReadNS, delay)
				} else {
					log.Printf("[RX_TIMESTAMP] local=%s remote=%s kernel_rx_unix_ns=%d go_read_unix_ns=%d kernel_rx_to_go_read_ns=%d", c.LocalAddr(), c.RemoteAddr(), kernelTimestamp, userReadNS, delay)
				}
			}
			if trace.IsEnabled() {
				trace.Logf(context.Background(), "transportstress.first-byte", "local=%s remote=%s kernel_rx_unix_ns=%d go_read_unix_ns=%d kernel_rx_to_go_read_ns=%d", c.LocalAddr(), c.RemoteAddr(), kernelTimestamp, userReadNS, delay)
			}
		}
	}
	if n == 0 && len(p) > 0 {
		return 0, io.EOF
	}
	return n, nil
}
