VERSION ?= dev
# Newest honnef.co/go/tools release supporting the go.mod Go version; run via
# `go run` so it never enters go.mod.
STATICCHECK_VERSION ?= v0.8.2
# golangci-lint release for `make lint` (configured in .golangci.yml), also run via `go run`.
GOLANGCI_LINT_VERSION ?= v2.16.0
# gocognit release for `make complexity`, also run via `go run`.
GOCOGNIT_VERSION ?= v1.3.0
# golang.org/x/vuln release for `make vuln`, also run via `go run`.
GOVULNCHECK_VERSION ?= v1.11.0
# gremlins release for `make mutation`, installed into GOPATH/bin by the script, never in go.mod.
GREMLINS_VERSION ?= v0.10.0
# Per-package mutation floors: test efficacy and mutant coverage, in percent.
MUTATION_EFFICACY ?= 90
MUTATION_COVERAGE ?= 90
# Floor for coverage of hand-written code; generated code is reported, not gated.
COVER_MIN ?= 80
# How long `make fuzz` runs each fuzz target (a Go duration, or Nx for N executions).
FUZZTIME ?= 1m
# How many times `make race-repeat` runs each test.
RACE_COUNT ?= 5

.PHONY: build test lint vuln image image-equivalence mgmtapi mgmtapi-check e2e operator-dropin mutation mutation-header complexity fuzz race-repeat

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/reaper ./cmd/reaper

test:
	go test -race -coverprofile=coverage.out ./...
	@go run ./internal/tools/covergate -profile coverage.out -owned coverage.owned.out -min $(COVER_MIN)

# Every test RACE_COUNT times under the race detector, to catch flaky tests and rare races. The order
# is random, but Go shuffles once per test binary, so all RACE_COUNT rounds of a run use the same one
# (printed as "-test.shuffle N"; pass it back with -shuffle=N).
race-repeat:
	go test -race -count=$(RACE_COUNT) -shuffle=on -timeout 80m ./...

# The nolint directives `make lint` refuses with grep, because nolintlint lets them through and
# golangci-lint honours them:
#   - a list naming gocognit or dupl (no exemptions), all (nolintlint only checks `all` when it is
#     the first or only linter of the list, so `nolint:staticcheck,all` slips past it) or nolintlint
#     (it would silence the check of the other directives);
#   - extra slashes, as in `///nolint`, which nolintlint does not read as a directive.
# The list ends at the `//` of the reason. Only grep's exit status 1 (no match) passes.
BANNED_NOLINT = nolint:(([^/]|/[^/])*[^/[:alpha:]])?(gocognit|dupl|all|nolintlint)([^[:alpha:]]|$$)|//[ /]*/ *nolint([ :]|$$)
lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) ./...
	go vet -tags e2e ./e2e/...
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) -tags e2e ./e2e/...
	go vet -tags imageequiv ./internal/config/...
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) -tags imageequiv ./internal/config/...
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run ./...
	@grep -rniE '$(BANNED_NOLINT)' --include='*.go' .; test $$? -eq 1 || (echo 'lint: a nolint above is refused (names gocognit, dupl, all or nolintlint, or has extra slashes), or grep failed'; exit 1)

# Runs the Java image's config-writing scripts (master copies in
# internal/config/testdata/java-image) in a pinned bash:5 container for every case of
# internal/config/testdata/image, and checks that RenderImageConfig writes the same file, that
# both load to the same tree, and that the committed captures are current. Needs Docker.
image-equivalence:
	go test -tags imageequiv -count=1 -parallel 8 -timeout 15m -run ImageEquivalence ./internal/config

# The 20 most complex functions of hand-written production code, as a Markdown table (`make lint`
# fails above 30). The generated Management API client is skipped by file name: gocognit does not
# read its "Code generated" marker, as golangci-lint does.
COMPLEXITY_IGNORE = _test|mgmtapi/(gen/|api_|client[.]go|configuration[.]go|model_|response[.]go|utils[.]go)
complexity:
	@out="$$(go run github.com/uudashr/gocognit/cmd/gocognit@$(GOCOGNIT_VERSION) -top 20 -ignore '$(COMPLEXITY_IGNORE)' .)" || exit 1; \
	echo "$$out" | awk 'BEGIN { print "| Cognitive complexity | Function | Location |"; print "|---|---|---|" } \
		{ printf "| %s | `%s.%s` | %s |\n", $$1, $$2, $$3, $$4 }'

# Known vulnerabilities in the Go modules and standard library that the code actually calls
# (the Go counterpart of the Java dependency CVE bumps; the image itself is scanned by Trivy in CI).
vuln:
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ./...
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) -tags e2e ./e2e/...

# Regenerate the Management API client (needs java, curl and go; not run in CI).
mgmtapi:
	internal/management/mgmtapi/gen/generate.sh

# Regenerate and fail if the committed client differs, including new untracked files.
mgmtapi-check: mgmtapi
	git diff --exit-code -- internal/management/mgmtapi
	@test -z "$$(git ls-files --others --exclude-standard -- internal/management/mgmtapi)" || (echo "untracked generated files:"; git ls-files --others --exclude-standard -- internal/management/mgmtapi; exit 1)

# Build the container image from the repository root.
IMAGE ?= cassandra-reaper:$(VERSION)-go
image:
	docker build -f Dockerfile -t $(IMAGE) --build-arg VERSION=$(VERSION) ..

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

# Mutation testing of one package: make mutation PKG=internal/core [DIFF=<git ref>]
mutation:
	@test -n "$(PKG)" || (echo "usage: make mutation PKG=<dir> [DIFF=<git ref>]"; exit 2)
	GREMLINS_VERSION=$(GREMLINS_VERSION) MUTATION_EFFICACY=$(MUTATION_EFFICACY) MUTATION_COVERAGE=$(MUTATION_COVERAGE) ./internal/tools/quality/mutation.sh $(PKG) $(DIFF)

mutation-header:
	@echo "| Package | Efficacy % | Mutant coverage % | Killed | Lived | Not covered | Timed out |"
	@echo "|---|---|---|---|---|---|---|"

# Every fuzz target of the module (internal/tools/quality/fuzz.sh), FUZZTIME each, stopping at the
# first failure. A failing input is kept under <package>/testdata/fuzz/<target>/.
fuzz:
	FUZZTIME=$(FUZZTIME) internal/tools/quality/fuzz.sh
