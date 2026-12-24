package transport

import (
	"context"
	"runtime/trace"
)

// startTraceRegion is a no-op unless a runtime trace is active. Phase tracing
// is opt-in so normal request processing pays only the IsEnabled branch.
func startTraceRegion(name string) *trace.Region {
	if !trace.IsEnabled() {
		return nil
	}
	return trace.StartRegion(context.Background(), name)
}

func endTraceRegion(region *trace.Region) {
	if region != nil {
		region.End()
	}
}
