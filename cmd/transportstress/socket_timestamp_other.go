//go:build !linux

package main

import (
	"net"
	"sync/atomic"
	"syscall"
)

type timestampConn struct {
	net.Conn
	kernelToUserNS atomic.Int64
}

func newTimestampConn(net.Conn) (*timestampConn, error) {
	return nil, syscall.EOPNOTSUPP
}
