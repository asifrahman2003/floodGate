# File: Makefile
# Author: Asifur Rahman
# Purpose: Common tasks: build, run, test, lint and benchmarks.

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)
BIN     := bin/floodgate
CONFIG  ?= config/propsight-dev.yaml

.PHONY: build run test cover lint bench bench-stores bench-load clean

build:
	go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/floodgate

run: build
	./$(BIN) -config $(CONFIG)

test:
	go test -race ./...

cover:
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

lint:
	go vet ./...
	golangci-lint run

# Every benchmark result in bench/results (about 40 minutes in all).
bench: bench-stores bench-load

# M2: store throughput against cores, with the chart and method (about 8 min).
bench-stores:
	bench/stores.sh

# M5: k6 load tests through the gateway (about 30 min; needs k6, jq and
# redis-server). Close other apps first: everything runs on this machine.
bench-load:
	bench/load.sh

clean:
	rm -rf bin coverage.out
