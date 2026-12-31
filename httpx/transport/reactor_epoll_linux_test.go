//go:build linux

package transport

import "testing"

func TestDefaultReactorWorkersScalesWithAvailablePs(t *testing.T) {
	tests := []struct{ procs, want int }{
		{procs: 0, want: 1},
		{procs: 1, want: 8},
		{procs: 2, want: 16},
		{procs: 3, want: 24},
		{procs: 4, want: 32},
		{procs: 7, want: 56},
		{procs: 8, want: 64},
		{procs: 16, want: 64},
		{procs: 64, want: 64},
		{procs: 128, want: 64},
	}
	for _, tt := range tests {
		if got := defaultReactorWorkers(tt.procs); got != tt.want {
			t.Errorf("defaultReactorWorkers(%d) = %d, want %d", tt.procs, got, tt.want)
		}
	}
}
