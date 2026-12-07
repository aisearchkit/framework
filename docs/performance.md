# Performance methodology

Run benchmarks on an otherwise idle machine and record Go version, CPU, OS, and benchmark command. Use `go test -bench=. -benchmem ./...`, repeat runs, and compare medians. For load tests, report concurrency, payload size, keep-alive behavior, TLS termination, p50/p95/p99 latency, throughput, allocations, and heap growth.

The HTTP microbenchmarks separate a bare fasthttp handler from framework route dispatch. They are not end-to-end throughput claims: they do not include socket I/O, TLS, middleware stacks, JSON encoding, or real client concurrency. Optimization decisions must be validated against representative applications, not only these microbenchmarks.


## Initial microbenchmark snapshot

One initial development run on an AMD EPYC 9254 host with Go 1.26.11 and fasthttp 1.81.0 produced these approximate medians (`go test -run '^$' -bench='Benchmark(BareFasthttp|FrameworkNoContent|Handler)$' -benchmem -count=3 ./httpx`):

| Case | Time/op | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: |
| Bare fasthttp no-op | 10.3 ns | 0 | 0 |
| Framework static route, 204 response | 61.4 ns | 0 | 0 |
| Framework static route, small text response | 193.7 ns | 341 | 3 |

This is an in-process dispatch microbenchmark, not an HTTP throughput claim. Re-run on the target deployment hardware before using these numbers for capacity planning.
