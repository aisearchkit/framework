//go:build linux

package transport

import "testing"

func TestDefaultReactorWorkersUsesBoundedConcurrencyPool(t *testing.T) {
	tests := []struct{ procs, want int }{
		{procs: 0, want: 40},
		{procs: 1, want: 40},
		{procs: 2, want: 40},
		{procs: 3, want: 40},
		{procs: 4, want: 38},
		{procs: 10, want: 38},
		{procs: 11, want: 64},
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
