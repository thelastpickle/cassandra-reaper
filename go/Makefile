VERSION ?= dev
# Newest honnef.co/go/tools release supporting the go.mod Go version; run via
# `go run` so it never enters go.mod.
STATICCHECK_VERSION ?= v0.8.2

.PHONY: build test lint ui image

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/reaper ./cmd/reaper

test:
	go test -race -coverprofile=coverage.out ./...
	@go tool cover -func=coverage.out | tail -1

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) ./...

ui:
	@echo "ui: not implemented yet (RGO-42)"; exit 1

image:
	@echo "image: not implemented yet (RGO-44)"; exit 1
