GO      ?= go
BIN     ?= bin
ENGINE  ?= 127.0.0.1:9130

.PHONY: all build test lint fuzz bench cover loadgen clean

all: lint test build

build: ## build all commands into bin/
	$(GO) build -trimpath -o $(BIN)/ ./cmd/...

test: ## unit + integration tests with the race detector
	$(GO) test -race -count=1 ./...

lint: ## go vet + gofmt
	$(GO) vet ./...
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

fuzz: ## fuzz the wire decoder and frame reader
	$(GO) test -run=NONE -fuzz=FuzzDecode -fuzztime=30s ./internal/wire

bench: ## codec, reader and histogram micro-benchmarks
	$(GO) test -run=NONE -bench=. -benchmem ./internal/wire ./internal/hist

cover: ## total statement coverage
	$(GO) test -coverprofile=cover.out ./... && $(GO) tool cover -func=cover.out | tail -1

loadgen: build ## 10 s throughput/latency run against $(ENGINE)
	$(BIN)/flint-loadgen --engine $(ENGINE) --duration 10s

clean:
	rm -rf $(BIN) cover.out
