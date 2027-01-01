package main

import "testing"

func TestEpollWorkerModesFromEnv(t *testing.T) {
	tests := []struct {
		name       string
		workerIO   string
		workerPoll string
		wantIO     bool
		wantPoller bool
	}{
		{name: "dispatcher-owned", wantIO: false, wantPoller: false},
		{name: "worker-owned-io", workerIO: "1", wantIO: true, wantPoller: false},
		{name: "worker-poller-implies-worker-io", workerPoll: "1", wantIO: true, wantPoller: true},
		{name: "both-flags", workerIO: "1", workerPoll: "1", wantIO: true, wantPoller: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("FRAMEWORK_EPOLL_WORKER_IO", tt.workerIO)
			t.Setenv("FRAMEWORK_EPOLL_WORKER_POLLER", tt.workerPoll)
			gotIO, gotPoller := epollWorkerModesFromEnv()
			if gotIO != tt.wantIO || gotPoller != tt.wantPoller {
				t.Fatalf("epollWorkerModesFromEnv() = (%t, %t), want (%t, %t)", gotIO, gotPoller, tt.wantIO, tt.wantPoller)
			}
		})
	}
}
