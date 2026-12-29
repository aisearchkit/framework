package main

import (
	"testing"
	"time"
)

func TestSchedulerLoadStops(t *testing.T) {
	before := schedulerLoadSink.Load()
	stop := startSchedulerLoad(2)
	time.Sleep(10 * time.Millisecond)
	stop()
	if after := schedulerLoadSink.Load(); after == before {
		t.Fatal("scheduler load workers did not execute")
	}
}
