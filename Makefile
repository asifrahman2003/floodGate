# File: Makefile
# Author: Asifur Rahman
# Purpose: Common tasks: build, run, test, lint and benchmarks.

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)
BIN     := bin/floodgate
CONFIG  ?= config/propsight-dev.yaml

.PHONY: build run test cover lint bench bench-stores clean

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

# Every benchmark result in bench/results. M5 adds the k6 load tests here.
bench: bench-stores

# M2: store throughput against cores, with the chart and method (about 8 min).
bench-stores:
	bench/stores.sh

clean:
	rm -rf bin coverage.out
