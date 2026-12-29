//go:build linux

package epoll

import (
	"encoding/binary"
	"errors"
	"log"
	"os"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	soTimestamping       = 37
	sofTimestampingTXSW  = 1 << 1
	sofTimestampingSW    = 1 << 4
	sofTimestampingOptID = 1 << 7
	sofTimestampingTSON  = 1 << 11
	sofTimestampingIDTCP = 1 << 16
	scmTimestamping      = 37
	ipRecvErr            = 11
	ipv6RecvErr          = 25
	sockEEOriginTS       = 4
)

func txTimestampDiagnosticEnabled() bool {
	value := strings.TrimSpace(os.Getenv("FRAMEWORK_EPOLL_TX_TIMESTAMP"))
	return value == "1" || strings.EqualFold(value, "true")
}

type txTimestampState struct {
	byteOffset          uint64 // protected by Conn.mu; TCP OPT_ID_TCP stream offset
	lastFlushOffset     uint64
	pendingFlushOffsets []uint64
	flushAt             map[uint32]int64 // end-byte ID -> userspace Flush wall-clock ns
}

func enableTxSoftwareTimestamp(fd int) error {
	// OPT_ID_TCP makes ee_data the inclusive byte offset (write_seq based),
	// rather than the legacy snd_una-relative value. TSONLY keeps payload out
	// of the error queue. This is strictly opt-in diagnostic instrumentation.
	flags := sofTimestampingTXSW | sofTimestampingSW | sofTimestampingOptID | sofTimestampingTSON | sofTimestampingIDTCP
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, soTimestamping, flags)
}

// noteTxWrite is called with Conn.mu held and advances the TCP stream byte
// offset only for bytes accepted by the kernel.
func (c *Conn) noteTxWrite(n int) {
	state := c.txTimestamp
	if n <= 0 {
		return
	}
	state.byteOffset += uint64(n)
	for len(state.pendingFlushOffsets) > 0 && state.pendingFlushOffsets[0] <= state.byteOffset {
		c.recordTxFlushBoundary(state, state.pendingFlushOffsets[0])
		state.pendingFlushOffsets[0] = 0
		state.pendingFlushOffsets = state.pendingFlushOffsets[1:]
	}
	if len(state.pendingFlushOffsets) == 0 {
		state.pendingFlushOffsets = nil
	}
}

// MarkTxFlush records the userspace flush boundary by its last accepted stream
// byte. TX timestamp IDs are byte offsets, not send-call sequence numbers.
func (c *Conn) MarkTxFlush() {
	if c == nil || c.txTimestamp == nil {
		return
	}
	c.mu.Lock()
	state := c.txTimestamp
	target := state.byteOffset + uint64(max(c.writeBytes, 0))
	if target > state.lastFlushOffset {
		if target <= state.byteOffset {
			c.recordTxFlushBoundary(state, target)
		} else if len(state.pendingFlushOffsets) < 256 {
			state.pendingFlushOffsets = append(state.pendingFlushOffsets, target)
		}
	}
	c.mu.Unlock()
}

// recordTxFlushBoundary is called with Conn.mu held. target is an exclusive
// stream offset, so OPT_ID_TCP reports target-1 for its final byte.
func (c *Conn) recordTxFlushBoundary(state *txTimestampState, target uint64) {
	if target == 0 || target <= state.lastFlushOffset {
		return
	}
	if state.flushAt == nil {
		state.flushAt = make(map[uint32]int64, 16)
	}
	state.flushAt[uint32(target-1)] = time.Now().UnixNano()
	state.lastFlushOffset = target
	if len(state.flushAt) > 256 {
		// Keep diagnostic state bounded if the kernel coalesces/drops some
		// timestamp requests under sustained load.
		for id := range state.flushAt {
			delete(state.flushAt, id)
			break
		}
	}
}

// drainTxTimestamps consumes timestamp notifications before SO_ERROR is
// inspected. Linux reports TX timestamps on MSG_ERRQUEUE and also signals
// EPOLLERR for that queue; these notifications are not socket failures.
func (c *Conn) drainTxTimestamps() (int, uint32, error) {
	var oob [512]byte
	var drained int
	var lastID uint32
	for {
		_, oobn, _, _, err := unix.Recvmsg(c.fd, nil, oob[:], unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
		if err != nil {
			if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
				break
			}
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return drained, lastID, err
		}
		if oobn > 0 {
			id, timestamped, err := c.consumeTxTimestampControl(oob[:oobn])
			if err != nil {
				return drained, lastID, err
			}
			if timestamped {
				drained++
				lastID = id
			}
		}
	}
	soErr, err := unix.GetsockoptInt(c.fd, unix.SOL_SOCKET, unix.SO_ERROR)
	if err != nil {
		return drained, lastID, err
	}
	if soErr != 0 {
		return drained, lastID, syscall.Errno(soErr)
	}
	return drained, lastID, nil
}

func (c *Conn) consumeTxTimestampControl(oob []byte) (uint32, bool, error) {
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return 0, false, nil
	}
	var txNS int64
	var id uint32
	var hasID bool
	var extendedErr error
	for _, message := range messages {
		if message.Header.Level == unix.SOL_SOCKET && message.Header.Type == scmTimestamping && len(message.Data) >= 16 {
			sec := int64(binary.NativeEndian.Uint64(message.Data[0:8]))
			nsec := int64(binary.NativeEndian.Uint64(message.Data[8:16]))
			if sec != 0 || nsec != 0 {
				txNS = sec*int64(time.Second) + nsec
			}
		}
		if (message.Header.Level == unix.SOL_IP && message.Header.Type == ipRecvErr) ||
			(message.Header.Level == unix.SOL_IPV6 && message.Header.Type == ipv6RecvErr) {
			// struct sock_extended_err: ee_errno, origin, type, code, pad,
			// info, data. Timestamp ID is ee_data at byte offset 12.
			if len(message.Data) >= 16 {
				if message.Data[4] == sockEEOriginTS {
					id = binary.NativeEndian.Uint32(message.Data[12:16])
					hasID = true
				} else if errno := binary.NativeEndian.Uint32(message.Data[0:4]); errno != 0 {
					// Preserve real asynchronous network errors; only timestamp-origin
					// extended errors are diagnostic notifications.
					extendedErr = syscall.Errno(errno)
				}
			}
		}
	}
	if extendedErr != nil {
		return 0, false, extendedErr
	}
	if !hasID || txNS == 0 {
		return 0, false, nil
	}
	state := c.txTimestamp
	c.mu.Lock()
	var flushNS int64
	var matched bool
	if state != nil {
		flushNS, matched = state.flushAt[id]
		if matched {
			delete(state.flushAt, id)
		}
	}
	c.mu.Unlock()
	local, remote := "", ""
	if c.localAddr != nil {
		local = c.localAddr.String()
	}
	if c.remoteAddr != nil {
		remote = c.remoteAddr.String()
	}
	if matched {
		log.Printf("[TX_TIMESTAMP] local=%s remote=%s fd=%d id=%d flush_unix_ns=%d tx_unix_ns=%d tx_minus_flush_ns=%d", local, remote, c.fd, id, flushNS, txNS, txNS-flushNS)
	} else {
		log.Printf("[TX_TIMESTAMP] local=%s remote=%s fd=%d id=%d tx_unix_ns=%d flush_match=missing", local, remote, c.fd, id, txNS)
	}
	return id, true, nil
}
