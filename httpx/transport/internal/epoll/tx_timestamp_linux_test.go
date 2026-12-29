//go:build linux

package epoll

import (
	"encoding/binary"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestTxSoftwareTimestampUsesTCPByteOffsetAndErrorQueueIsNotSocketError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	acceptedCh := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		acceptedCh <- conn
	}()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var server net.Conn
	select {
	case server = <-acceptedCh:
	case err := <-acceptErr:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("accept timeout")
	}
	defer server.Close()

	sc := server.(syscall.Conn)
	raw, err := sc.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	fd := -1
	var controlErr error
	if err := raw.Control(func(value uintptr) {
		fd = int(value)
		controlErr = enableTxSoftwareTimestamp(fd)
	}); err != nil {
		t.Fatal(err)
	}
	if controlErr != nil {
		t.Skipf("SO_TIMESTAMPING unavailable: %v", controlErr)
	}

	payload := []byte("framework-tx-timestamp-byte-offset")
	if n, err := unix.Write(fd, payload); err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}

	var oob [512]byte
	deadline := time.Now().Add(2 * time.Second)
	var gotID uint32
	var txTimestampNS int64
	for time.Now().Before(deadline) {
		_, oobn, _, _, err := unix.Recvmsg(fd, nil, oob[:], unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
		if err != nil {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EINTR) {
				time.Sleep(time.Millisecond)
				continue
			}
			t.Fatal(err)
		}
		messages, err := unix.ParseSocketControlMessage(oob[:oobn])
		if err != nil {
			t.Fatal(err)
		}
		for _, message := range messages {
			if message.Header.Level == unix.SOL_IP && message.Header.Type == ipRecvErr && len(message.Data) >= 16 && message.Data[4] == sockEEOriginTS {
				gotID = binary.NativeEndian.Uint32(message.Data[12:16])
			}
			if message.Header.Level == unix.SOL_SOCKET && message.Header.Type == scmTimestamping && len(message.Data) >= 16 {
				sec := int64(binary.NativeEndian.Uint64(message.Data[0:8]))
				nsec := int64(binary.NativeEndian.Uint64(message.Data[8:16]))
				txTimestampNS = sec*int64(time.Second) + nsec
			}
		}
		if gotID != 0 || len(payload) == 1 {
			break
		}
	}
	if gotID != uint32(len(payload)-1) {
		t.Fatalf("TCP OPT_ID_TCP id=%d, want inclusive byte offset %d", gotID, len(payload)-1)
	}
	clockDelta := time.Now().UnixNano() - txTimestampNS
	if txTimestampNS == 0 || clockDelta < -int64(time.Second) || clockDelta > int64(time.Second) {
		t.Fatalf("TX timestamp is not in the local realtime clock domain: timestamp=%d delta=%s", txTimestampNS, time.Duration(clockDelta))
	}

	// Generate a second timestamp and let the production owner drain path
	// consume it. The error-queue notification must not surface as SO_ERROR.
	probe := &Conn{fd: fd, txTimestamp: &txTimestampState{byteOffset: uint64(len(payload))}}
	secondPayload := []byte("second-tx-sample")
	if n, err := unix.Write(fd, secondPayload); err != nil || n != len(secondPayload) {
		t.Fatalf("second write n=%d err=%v", n, err)
	}
	probe.mu.Lock()
	probe.noteTxWrite(len(secondPayload))
	probe.mu.Unlock()
	probe.MarkTxFlush()
	deadline = time.Now().Add(2 * time.Second)
	var drained int
	var drainedID uint32
	for time.Now().Before(deadline) && drained == 0 {
		var err error
		drained, drainedID, err = probe.drainTxTimestamps()
		if err != nil {
			t.Fatalf("drain timestamp queue treated notification as socket error: %v", err)
		}
		if drained == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	wantID := uint32(len(payload) + len(secondPayload) - 1)
	if drained == 0 || drainedID != wantID {
		t.Fatalf("drained TCP OPT_ID_TCP count=%d id=%d, want id=%d", drained, drainedID, wantID)
	}
}

func TestTxFlushBoundaryWaitsForQueuedBytesToReachSocket(t *testing.T) {
	c := &Conn{txTimestamp: &txTimestampState{byteOffset: 10}, writeBytes: 50}
	c.MarkTxFlush()
	if len(c.txTimestamp.flushAt) != 0 || len(c.txTimestamp.pendingFlushOffsets) != 1 || c.txTimestamp.pendingFlushOffsets[0] != 60 {
		t.Fatalf("flush boundary recorded before queued bytes were written: flush=%v pending=%v", c.txTimestamp.flushAt, c.txTimestamp.pendingFlushOffsets)
	}
	c.mu.Lock()
	c.noteTxWrite(50)
	c.mu.Unlock()
	if len(c.txTimestamp.pendingFlushOffsets) != 0 {
		t.Fatalf("pending flush boundaries remain after write completion: %v", c.txTimestamp.pendingFlushOffsets)
	}
	if _, ok := c.txTimestamp.flushAt[59]; !ok {
		t.Fatalf("flush boundary missing inclusive TCP byte ID 59: %v", c.txTimestamp.flushAt)
	}
}
