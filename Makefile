.PHONY: all build build-web build-go test test-web vet test-go clean

# Disable VCS stamping automatically when building outside a git worktree.
BUILD_FLAGS := $(shell git rev-parse --is-inside-work-tree >/dev/null 2>&1 || echo -buildvcs=false)

# Release identity injected via -ldflags. Local builds stay "dev" unless the
# checkout sits exactly on a release tag; override with `make VERSION=vX.Y.Z`.
VERSION ?= $(shell git describe --tags --exact-match 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -X cordloom/internal/version.Version=$(VERSION) \
	-X cordloom/internal/version.Commit=$(COMMIT) \
	-X cordloom/internal/version.Date=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)

all: build

build-web:
	npm --prefix web run build

build-go:
	go build $(BUILD_FLAGS) -ldflags '$(LDFLAGS)' -o bin/cordloom ./cmd/cordloom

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
