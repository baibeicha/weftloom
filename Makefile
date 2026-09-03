.PHONY: all build test lint run tidy fmt vet

VERSION := v0.3.0-dev
COMMIT := $(shell git rev-parse --short HEAD 2>nul || echo "none")
BUILD_DATE := $(shell date /t 2>nul || date 2>nul || echo "unknown")
LDFLAGS := -X github.com/baibeicha/weftloom/internal/cli.Version=$(VERSION) -X github.com/baibeicha/weftloom/internal/cli.Commit=$(COMMIT) -X github.com/baibeicha/weftloom/internal/cli.BuildDate=$(BUILD_DATE)

ifeq ($(OS),Windows_NT)
    BIN_NAME := bin/weft.exe
else
    BIN_NAME := bin/weft
endif

all: fmt vet test build

build:
	go build -ldflags "$(LDFLAGS)" -o $(BIN_NAME) ./cmd/weft

fmt:
	go fmt ./...

vet:
	go vet ./...

test:
	go test -v ./...

lint: vet

run: build
	$(BIN_NAME)

tidy:
	go mod tidy
