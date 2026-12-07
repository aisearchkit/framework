package transport_test

import (
	"os"
	"strconv"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/cloudwego/netpoll"
)

// Netpoll's runner and buffer settings are process-global. These test-only
// switches let isolated benchmark processes compare runner and buffer choices.
func init() {
	if raw := os.Getenv("FRAMEWORK_NETPOLL_BUFFER_SIZE"); raw != "" {
		size, err := strconv.Atoi(raw)
		if err != nil || size < 1 {
			panic("invalid FRAMEWORK_NETPOLL_BUFFER_SIZE")
		}
		nodeCapacity := size
		if rawCap := os.Getenv("FRAMEWORK_NETPOLL_LINK_BUFFER_CAP"); rawCap != "" {
			nodeCapacity, err = strconv.Atoi(rawCap)
			if err != nil || nodeCapacity < 1 {
				panic("invalid FRAMEWORK_NETPOLL_LINK_BUFFER_CAP")
			}
		}
		if err := transport.ConfigureNetpollBuffers(size, nodeCapacity); err != nil {
			panic(err)
		}
	}
	if os.Getenv("FRAMEWORK_NETPOLL_DISABLE_GOPOOL") == "1" {
		_ = netpoll.DisableGopool()
	}
}
