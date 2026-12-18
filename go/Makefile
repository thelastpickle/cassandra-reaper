VERSION ?= dev
# Newest honnef.co/go/tools release supporting the go.mod Go version; run via
# `go run` so it never enters go.mod.
STATICCHECK_VERSION ?= v0.8.2
# golang.org/x/vuln release for `make vuln`, also run via `go run`.
GOVULNCHECK_VERSION ?= v1.11.0
# Floor for coverage of hand-written code; generated code is reported, not gated.
COVER_MIN ?= 80

.PHONY: build test lint vuln ui image mgmtapi mgmtapi-check contract e2e operator-dropin

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/reaper ./cmd/reaper

test:
	go test -race -coverprofile=coverage.out ./...
	@go run ./internal/tools/covergate -profile coverage.out -owned coverage.owned.out -min $(COVER_MIN)

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) ./...
	go vet -tags contract ./contract/...
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) -tags contract ./contract/...
	go vet -tags e2e ./e2e/...
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) -tags e2e ./e2e/...

# Known vulnerabilities in the Go modules and standard library that the code actually calls
# (the Go counterpart of the Java dependency CVE bumps; the image itself is scanned by Trivy in CI).
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) -tags contract ./contract/...
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) -tags e2e ./e2e/...

# Regenerate the Management API client (needs java, curl and go; not run in CI).
mgmtapi:
	internal/management/mgmtapi/gen/generate.sh

# Regenerate and fail if the committed client differs, including new untracked files.
mgmtapi-check: mgmtapi
	git diff --exit-code -- internal/management/mgmtapi
	@test -z "$$(git ls-files --others --exclude-standard -- internal/management/mgmtapi)" || (echo "untracked generated files:"; git ls-files --others --exclude-standard -- internal/management/mgmtapi; exit 1)

# Build src/ui in a pinned node container into internal/webui/dist (needs docker).
ui:
	internal/webui/build.sh $(VERSION)

# Build the container image from the repository root, with the real UI (`ui` runs first).
IMAGE ?= cassandra-reaper:$(VERSION)-go
image: ui
	docker build -f Dockerfile -t $(IMAGE) --build-arg VERSION=$(VERSION) ..

# Contract suite (RGO-45, needs docker): builds the Go image (skip with CONTRACT_SKIP_IMAGE=1),
# runs the same requests against Java and Go Reaper (contract/compose.yaml), then the
# Go-writes/Java-reads data round trip. See contract/README.md.
CONTRACT_GO_IMAGE ?= cassandra-reaper:contract-go
contract:
ifneq ($(CONTRACT_SKIP_IMAGE),1)
	$(MAKE) image VERSION=contract IMAGE=$(CONTRACT_GO_IMAGE)
endif
	CONTRACT_GO_IMAGE=$(CONTRACT_GO_IMAGE) go test -tags contract -count=1 -timeout 20m -v ./contract/...
	contract/datacompat.sh

# End-to-end scenarios (RGO-48, needs docker): builds the Go image (skip with E2E_SKIP_IMAGE=1),
# starts three Cassandra nodes and Reaper (e2e/compose.yaml) and runs real repairs. See
# e2e/README.md.
E2E_GO_IMAGE ?= cassandra-reaper:e2e-go
e2e:
ifneq ($(E2E_SKIP_IMAGE),1)
	$(MAKE) image VERSION=e2e IMAGE=$(E2E_GO_IMAGE)
endif
	E2E_GO_IMAGE=$(E2E_GO_IMAGE) go test -tags e2e -count=1 -timeout 60m -v ./e2e/...

# k8ssandra-operator drop-in test (RGO-49, needs kind, helm, kubectl, jq and docker with about
# 8 GiB): builds the Go image (skip with OPERATOR_SKIP_IMAGE=1), creates a kind cluster with
# k8ssandra-operator and a 3-node K8ssandraCluster with the Java Reaper image, checks Java, swaps
# Java -> Go -> Java, checks Go, then deletes the cluster (KEEP=1 keeps it). See
# docs/operator-dropin.md.
OPERATOR_GO_IMAGE ?= cassandra-reaper:dropin-go
operator-dropin:
ifneq ($(OPERATOR_SKIP_IMAGE),1)
	$(MAKE) image VERSION=dropin IMAGE=$(OPERATOR_GO_IMAGE)
endif
	@trap '[ "$(KEEP)" = 1 ] || e2e/operator/down.sh' EXIT; \
	export GO_IMAGE_LOCAL=$(OPERATOR_GO_IMAGE); \
	e2e/operator/up.sh || exit 1; rc=0; \
	e2e/operator/check.sh java || rc=1; \
	e2e/operator/upgrade.sh || rc=1; \
	e2e/operator/check.sh go || rc=1; \
	exit $$rc
