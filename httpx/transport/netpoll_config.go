package transport

import (
	"fmt"

	"github.com/cloudwego/netpoll"
)

// ConfigureNetpollBuffers sets Netpoll's per-connection initial input buffer
// size and the minimum capacity of each LinkBuffer node.
//
// Netpoll exposes both settings process-wide. Call this once during process
// startup, before any Netpoll connections are created. It also affects other
// packages using Netpoll in the same process. A 4 KiB initial buffer with a
// 1 KiB node capacity is a useful balance for HTTP workloads: it limits idle
// connection memory while avoiding excessive fragmentation on larger reads.
func ConfigureNetpollBuffers(initialSize, nodeCapacity int) error {
	if initialSize < 1 || nodeCapacity < 1 {
		return fmt.Errorf("transport: netpoll buffer sizes must be positive")
	}
	netpoll.LinkBufferCap = nodeCapacity
	return netpoll.Configure(netpoll.Config{BufferSize: initialSize, LoadBalance: -1})
}

// ConfigureNetpollBufferSize sets both Netpoll buffer settings to size.
// Prefer ConfigureNetpollBuffers when read and write buffer sizing need to be
// tuned independently.
func ConfigureNetpollBufferSize(size int) error {
	return ConfigureNetpollBuffers(size, size)
}
