//go:build linux

package transport

import "testing"

func TestDefaultReactorWorkersScalesWithAvailablePs(t *testing.T) {
	tests := []struct{ procs, want int }{
		{procs: 0, want: 1},
		{procs: 1, want: 3},
		{procs: 2, want: 6},
		{procs: 3, want: 9},
		{procs: 4, want: 12},
		{procs: 16, want: 48},
		{procs: 64, want: 64},
		{procs: 128, want: 64},
	}
	for _, tt := range tests {
		if got := defaultReactorWorkers(tt.procs); got != tt.want {
			t.Errorf("defaultReactorWorkers(%d) = %d, want %d", tt.procs, got, tt.want)
		}
	}
}

func TestDefaultReactorWorkersForMode(t *testing.T) {
	tests := []struct {
		procs  int
		poller bool
		want   int
	}{
		{procs: 1, want: 3},
		{procs: 4, want: 12},
		{procs: 1, poller: true, want: 1},
		{procs: 4, poller: true, want: 4},
		{procs: 128, poller: true, want: 64},
	}
	for _, tt := range tests {
		if got := defaultReactorWorkersForMode(tt.procs, tt.poller); got != tt.want {
			t.Errorf("defaultReactorWorkersForMode(%d, %t) = %d, want %d", tt.procs, tt.poller, got, tt.want)
		}
	}
}

func TestShouldPreallocateRequestBufferAfterBodyProgress(t *testing.T) {
	tests := []struct {
		name      string
		pending   int
		frame     int
		headerEnd int
		want      bool
	}{
		{name: "header-only-small-body", pending: 128, frame: 1024, headerEnd: 124, want: false},
		{name: "below-minimum-progress", pending: 124 + 4 + 4095, frame: 64 << 10, headerEnd: 124, want: false},
		{name: "minimum-progress", pending: 124 + 4 + 4096, frame: 64 << 10, headerEnd: 124, want: true},
		{name: "large-body-ratio", pending: 128 + 4 + (524222), frame: 1 << 20, headerEnd: 128, want: true},
		{name: "large-body-below-ratio", pending: 128 + 4 + (524222 - 1), frame: 1 << 20, headerEnd: 128, want: false},
		{name: "over-limit", pending: 1 << 20, frame: (1 << 20) + 1, headerEnd: 128, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldPreallocateRequestBuffer(tt.pending, tt.frame, tt.headerEnd, 1<<20); got != tt.want {
				t.Fatalf("shouldPreallocateRequestBuffer(%d, %d, %d) = %t, want %t", tt.pending, tt.frame, tt.headerEnd, got, tt.want)
			}
		})
	}
}

func TestMaxRequestFrameBufferSizeIsBoundedByPool(t *testing.T) {
	if got := maxRequestFrameBufferSize(4 << 20); got != 2<<20 {
		t.Fatalf("maxRequestFrameBufferSize(4 MiB) = %d, want 2 MiB pool limit", got)
	}
	maxInt := int(^uint(0) >> 1)
	if got := maxRequestFrameBufferSize(maxInt); got != 2<<20 {
		t.Fatalf("maxRequestFrameBufferSize(maxInt) = %d, want 2 MiB pool limit", got)
	}
}
