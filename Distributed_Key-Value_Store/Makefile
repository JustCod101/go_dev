# Makefile for Distributed Key-Value Store

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod

# Binary names
SERVER_BINARY=bin/server
CLIENT_BINARY=bin/client

# Build targets
.PHONY: all build clean test deps server client run-server run-client help

all: deps build test

# Install dependencies
deps:
	$(GOMOD) download
	$(GOMOD) tidy

# Build all binaries
build: server client

# Build server
server:
	mkdir -p bin
	$(GOBUILD) -o $(SERVER_BINARY) ./cmd/server

# Build client
client:
	mkdir -p bin
	$(GOBUILD) -o $(CLIENT_BINARY) ./cmd/client

# Run tests
test:
	$(GOTEST) -v ./test/...
	$(GOTEST) -v ./internal/...
	$(GOTEST) -v ./pkg/...

# Run integration tests
test-integration:
	$(GOTEST) -v ./test/

# Run unit tests
test-unit:
	$(GOTEST) -v ./internal/...
	$(GOTEST) -v ./pkg/...

# Run benchmarks
benchmark:
	$(GOTEST) -bench=. -benchmem ./test/

# Clean build artifacts
clean:
	$(GOCLEAN)
	rm -rf bin/

# Run server with default configuration
run-server: server
	./$(SERVER_BINARY) --node-id=node1 --address=localhost:8001 --http-port=9001

# Run client
run-client: client
	./$(CLIENT_BINARY) --server=localhost:9001

# Run multiple servers for testing
run-cluster: server
	./$(SERVER_BINARY) --node-id=node1 --address=localhost:8001 --http-port=9001 &
	sleep 2
	./$(SERVER_BINARY) --node-id=node2 --address=localhost:8002 --http-port=9002 --seed=localhost:8001 &
	sleep 2
	./$(SERVER_BINARY) --node-id=node3 --address=localhost:8003 --http-port=9003 --seed=localhost:8001 &

# Stop all running servers
stop-cluster:
	pkill -f "bin/server" || true

# Format code
fmt:
	$(GOCMD) fmt ./...

# Lint code (requires golangci-lint)
lint:
	golangci-lint run

# Vet code
vet:
	$(GOCMD) vet ./...

# Check code quality
check: fmt vet lint

# Install development tools
install-tools:
	$(GOGET) github.com/golangci/golangci-lint/cmd/golangci-lint@latest

# Generate documentation
docs:
	$(GOCMD) doc -all ./...

# Show help
help:
	@echo "Available targets:"
	@echo "  all           - Install deps, build, and test"
	@echo "  deps          - Install dependencies"
	@echo "  build         - Build all binaries"
	@echo "  server        - Build server binary"
	@echo "  client        - Build client binary"
	@echo "  test          - Run all tests"
	@echo "  test-unit     - Run unit tests"
	@echo "  test-integration - Run integration tests"
	@echo "  benchmark     - Run benchmarks"
	@echo "  run-server    - Run server with default config"
	@echo "  run-client    - Run client"
	@echo "  run-cluster   - Run 3-node cluster for testing"
	@echo "  stop-cluster  - Stop all running servers"
	@echo "  clean         - Clean build artifacts"
	@echo "  fmt           - Format code"
	@echo "  lint          - Lint code"
	@echo "  vet           - Vet code"
	@echo "  check         - Run fmt, vet, and lint"
	@echo "  install-tools - Install development tools"
	@echo "  docs          - Generate documentation"
	@echo "  help          - Show this help"