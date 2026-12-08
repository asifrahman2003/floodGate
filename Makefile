# File: Makefile
# Author: Asifur Rahman
# Purpose: Common tasks: build, run, test, lint and benchmarks.

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)
BIN     := bin/floodgate

.PHONY: build run test cover lint bench clean

build:
	go build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/floodgate

run: build
	./$(BIN)

test:
	go test -race ./...

cover:
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

lint:
	go vet ./...
	golangci-lint run

# Micro-benchmarks for now; M5 adds the k6 load tests here.
bench:
	go test -run '^$$' -bench . -benchmem ./...

clean:
	rm -rf bin coverage.out
