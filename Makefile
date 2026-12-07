.PHONY: fmt test race vet bench bench-http bench-http-parallel bench-http-upload bench-http-profile bench-http-lifecycle tidy build

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './.git/*')

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

bench:
	go test -run '^$$' -bench=. -benchmem ./...

bench-http:
	go test ./httpx/transport -run '^$$' -bench '^BenchmarkHTTPTransport$$' -benchtime=2s -benchmem -count=5

bench-http-parallel:
	go test ./httpx/transport -run '^$$' -bench '^BenchmarkHTTPTransportParallel$$' -benchtime=3s -benchmem -count=5 -cpu=1,2,4

bench-http-upload:
	go test ./httpx/transport -run '^$$' -bench '^BenchmarkHTTPUpload$$' -benchtime=2s -benchmem -count=5

bench-http-profile:
	go test ./httpx/transport -run '^$$' -bench '^BenchmarkHTTPTransport/reactor/framework_static_204$$' -benchtime=8s -cpuprofile=/tmp/framework-reactor-cpu.pprof -blockprofile=/tmp/framework-reactor-block.pprof -mutexprofile=/tmp/framework-reactor-mutex.pprof
	go test ./httpx/transport -run '^$$' -bench '^BenchmarkHTTPTransport/standard/framework_static_204$$' -benchtime=8s -cpuprofile=/tmp/framework-standard-cpu.pprof -blockprofile=/tmp/framework-standard-block.pprof -mutexprofile=/tmp/framework-standard-mutex.pprof

bench-http-lifecycle:
	./scripts/transport-stress.sh

tidy:
	go mod tidy

build:
	go build ./...
