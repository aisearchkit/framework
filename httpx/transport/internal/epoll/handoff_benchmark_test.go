//go:build linux

package epoll

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

type handoffToken struct{ value uint64 }

// BenchmarkWorkerHandoff isolates queue mechanics from socket and HTTP work.
// Both variants have equal total capacity and consumer count. Per-worker FIFO
// assigns tasks round-robin and intentionally trades work-conserving dequeue
// for reduced contention on a shared channel.
func BenchmarkWorkerHandoff(b *testing.B) {
	for _, producers := range []int{1, 4, 8} {
		for _, workers := range []int{4, 8} {
			for _, mode := range []string{"shared-fifo", "per-worker-fifo"} {
				b.Run(mode+"/producers="+strconv.Itoa(producers)+"/workers="+strconv.Itoa(workers), func(b *testing.B) {
					const totalCapacity = 1024
					queues := make([]chan handoffToken, 1)
					if mode == "shared-fifo" {
						queues[0] = make(chan handoffToken, totalCapacity)
					} else {
						queues = make([]chan handoffToken, workers)
						for i := range queues {
							queues[i] = make(chan handoffToken, totalCapacity/workers)
						}
					}
					var next, consumed atomic.Uint64
					var workersWG sync.WaitGroup
					for worker := 0; worker < workers; worker++ {
						queue := queues[0]
						if mode == "per-worker-fifo" {
							queue = queues[worker]
						}
						workersWG.Add(1)
						go func() {
							defer workersWG.Done()
							for range queue {
								consumed.Add(1)
							}
						}()
					}
					b.ReportAllocs()
					b.ResetTimer()
					var producersWG sync.WaitGroup
					for p := 0; p < producers; p++ {
						producersWG.Add(1)
						go func() {
							defer producersWG.Done()
							for {
								id := next.Add(1)
								if id > uint64(b.N) {
									return
								}
								queue := queues[0]
								if mode == "per-worker-fifo" {
									queue = queues[(id-1)%uint64(workers)]
								}
								queue <- handoffToken{value: id}
							}
						}()
					}
					producersWG.Wait()
					b.StopTimer()
					for _, queue := range queues {
						close(queue)
					}
					workersWG.Wait()
					if got := consumed.Load(); got != uint64(b.N) {
						b.Fatalf("consumed=%d want=%d", got, b.N)
					}
					b.ReportMetric(float64(runtime.GOMAXPROCS(0)), "gomaxprocs")
				})
			}
		}
	}
}
