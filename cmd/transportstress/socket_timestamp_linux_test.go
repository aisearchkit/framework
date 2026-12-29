//go:build linux

package main

import (
	"net"
	"testing"
	"time"
)

func TestTimestampConnReportsKernelReceiveToUserspaceDelay(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverErr <- acceptErr
			return
		}
		defer conn.Close()
		time.Sleep(5 * time.Millisecond)
		_, writeErr := conn.Write([]byte("timestamp"))
		serverErr <- writeErr
	}()
	conn, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	timestamped, err := newTimestampConn(conn)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32)
	n, err := timestamped.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if string(buf[:n]) != "timestamp" {
		t.Fatalf("read %q", buf[:n])
	}
	delay := timestamped.kernelToUserNS.Load()
	if delay < 0 || delay > int64(time.Second) {
		t.Fatalf("invalid kernel receive to userspace delay: %d ns", delay)
	}
	if err := <-serverErr; err != nil {
		t.Fatal(err)
	}
}
