//go:build linux

package transport

import "testing"

func TestDefaultReactorWorkersReservesDispatcherP(t *testing.T) {
	tests := []struct{ procs, want int }{
		{procs: 0, want: 1},
		{procs: 1, want: 1},
		{procs: 2, want: 1},
		{procs: 3, want: 2},
		{procs: 4, want: 3},
		{procs: 16, want: 15},
	}
	for _, tt := range tests {
		if got := defaultReactorWorkers(tt.procs); got != tt.want {
			t.Errorf("defaultReactorWorkers(%d) = %d, want %d", tt.procs, got, tt.want)
		}
	}
}
