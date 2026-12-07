.PHONY: fmt test race vet bench tidy build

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

tidy:
	go mod tidy

build:
	go build ./...
