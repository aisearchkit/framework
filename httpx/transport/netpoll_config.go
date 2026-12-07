package transport

import (
	"fmt"
	"sync"

	"github.com/cloudwego/netpoll"
)

const (
	defaultReactorBufferSize = 1 << 10
	defaultReactorLinkCap    = 1 << 10
)

var netpollConfigMu sync.Mutex
var netpollConfigured bool

// configureDefaultNetpollBuffers applies the Reactor's low-idle-memory
// defaults only when the application has not supplied process-wide settings.
func configureDefaultNetpollBuffers() error {
	netpollConfigMu.Lock()
	defer netpollConfigMu.Unlock()
	if netpollConfigured {
		return nil
	}
	netpoll.LinkBufferCap = defaultReactorLinkCap
	if err := netpoll.Configure(netpoll.Config{BufferSize: defaultReactorBufferSize, LoadBalance: -1}); err != nil {
		return fmt.Errorf("transport: configure default reactor buffers: %w", err)
	}
	netpollConfigured = true
	return nil
}

// ConfigureNetpollBuffers sets Netpoll's per-connection initial input buffer
// size and the minimum capacity of each LinkBuffer node.
//
// Netpoll exposes both settings process-wide. Call this once during process
// startup, before any Netpoll connections are created. It also affects other
// packages using Netpoll in the same process. The Reactor defaults to 1 KiB
// for both settings to reduce idle-connection memory; increase them for
// workloads dominated by large reads.
func ConfigureNetpollBuffers(initialSize, nodeCapacity int) error {
	if initialSize < 1 || nodeCapacity < 1 {
		return fmt.Errorf("transport: netpoll buffer sizes must be positive")
	}
	netpollConfigMu.Lock()
	defer netpollConfigMu.Unlock()
	netpoll.LinkBufferCap = nodeCapacity
	if err := netpoll.Configure(netpoll.Config{BufferSize: initialSize, LoadBalance: -1}); err != nil {
		return err
	}
	netpollConfigured = true
	return nil
}

// ConfigureNetpollBufferSize sets both Netpoll buffer settings to size.
// Prefer ConfigureNetpollBuffers when read and write buffer sizing need to be
// tuned independently.
func ConfigureNetpollBufferSize(size int) error {
	return ConfigureNetpollBuffers(size, size)
}
