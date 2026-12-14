.PHONY: all build build-web build-go test test-web vet test-go clean

# Disable VCS stamping automatically when building outside a git worktree.
BUILD_FLAGS := $(shell git rev-parse --is-inside-work-tree >/dev/null 2>&1 || echo -buildvcs=false)

all: build

build-web:
	npm --prefix web run build

build-go:
	go build $(BUILD_FLAGS) -o bin/cordloom ./cmd/cordloom

build: build-web build-go

test-web:
	npm --prefix web run typecheck
	npm --prefix web test

vet:
	go vet ./...

test-go:
	go test -race -count=1 ./...

test: test-web vet test-go

clean:
	rm -f bin/cordloom
