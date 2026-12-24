.PHONY: fmt fmt-check test race vet bench bench-http bench-http-parallel bench-http-upload bench-http-profile bench-http-lifecycle bench-router tidy build check

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './.git/*')

fmt-check:
	@files="$$(gofmt -l $$(find . -name '*.go' -not -path './.git/*'))"; \
	if [ -n "$$files" ]; then echo "Go files need gofmt:"; echo "$$files"; exit 1; fi

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

bench:
	go test -run '^$$' -bench=. -benchmem ./...

bench-router:
	go test ./httpx -run '^$$' -bench '^BenchmarkHandler' -cpu=2 -benchtime=2s -benchmem -count=5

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

check: fmt-check
	go test ./...
	go test -race ./...
	go vet ./...
	go build ./...
	go mod verify
