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

.PHONY: build test lint vuln image image-equivalence mgmtapi mgmtapi-check e2e e2e-multi operator-dropin mutation mutation-header complexity fuzz race-repeat cassandra-up cassandra-down

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/reaper ./cmd/reaper

test:
	go test -race -coverprofile=coverage.out ./...
	@go run ./internal/tools/covergate -profile coverage.out -owned coverage.owned.out -min $(COVER_MIN)

# The Cassandra node for the storage tests (internal/testutil/cassandratest): one Cassandra 4.1
# node on 127.0.0.1:9042, then `REAPER_TEST_CASSANDRA=127.0.0.1:9042 make test`. The Docker official
# image, not the e2e Management API one: the tests only need CQL, and it starts Cassandra by itself.
# Port 9142 serves CQL over TLS (REAPER_TEST_CASSANDRA_TLS) and requires a client certificate; its
# stores are tlsstore's test ones. CI starts the same node (go.yml, go-quality.yml).
CASSANDRA_TEST_IMAGE ?= cassandra:4.1.12@sha256:14f47a2ca3accdf9732342c5da22b53ca083830fcb56b6f5a5ceaec49453b789
CASSANDRA_TEST_CONTAINER ?= reaper-test-cassandra
CASSANDRA_TEST_PORT ?= 9042
CASSANDRA_TEST_TLS_PORT ?= 9142
CASSANDRA_TEST_CQL = docker exec $(CASSANDRA_TEST_CONTAINER) cqlsh -e 'SELECT release_version FROM system.local'

# Starts the node unless it is running, then waits up to 180 s for CQL to answer.
cassandra-up:
	@if [ "$$(docker inspect -f '{{.State.Running}}' $(CASSANDRA_TEST_CONTAINER) 2>/dev/null)" != true ]; then \
		docker run -d --rm --name $(CASSANDRA_TEST_CONTAINER) -p 127.0.0.1:$(CASSANDRA_TEST_PORT):9042 -p 127.0.0.1:$(CASSANDRA_TEST_TLS_PORT):9142 \
			-v "$(CURDIR)/internal/management/tlsstore/testdata:/tls:ro" \
			-v "$(CURDIR)/internal/testutil/cassandratest/node.sh:/node.sh:ro" --entrypoint /node.sh \
			-e MAX_HEAP_SIZE=1G -e HEAP_NEWSIZE=256M \
			-e JVM_EXTRA_OPTS=-Dcassandra.skip_wait_for_gossip_to_settle=0 \
			-e CASSANDRA_DC=dc1 -e CASSANDRA_ENDPOINT_SNITCH=GossipingPropertyFileSnitch \
			$(CASSANDRA_TEST_IMAGE) >/dev/null || exit 1; \
	fi; \
	echo "waiting for CQL on 127.0.0.1:$(CASSANDRA_TEST_PORT)"; \
	deadline=$$(( $$(date +%s) + 180 )); \
	until $(CASSANDRA_TEST_CQL) >/dev/null 2>&1; do \
		if [ $$(date +%s) -ge $$deadline ]; then \
			echo "cassandra-up: no CQL after 180 s; last log lines:"; \
			docker logs --tail 50 $(CASSANDRA_TEST_CONTAINER); \
			exit 1; \
		fi; \
		sleep 3; \
	done; \
	echo "Cassandra is up: REAPER_TEST_CASSANDRA=127.0.0.1:$(CASSANDRA_TEST_PORT) REAPER_TEST_CASSANDRA_TLS=127.0.0.1:$(CASSANDRA_TEST_TLS_PORT)"

cassandra-down:
	@docker rm -f $(CASSANDRA_TEST_CONTAINER) >/dev/null 2>&1 || true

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
	E2E_GO_IMAGE=$(E2E_GO_IMAGE) go test -tags e2e -count=1 -timeout 60m -v ./e2e

# Several Reapers of that image on Cassandra storage, in each datacenterAvailability: starts four
# Cassandra nodes in two DCs (e2e/multi/compose.yaml). E2E_RUN picks modes (E2E_RUN=TestEACH).
# See e2e/multi/README.md.
E2E_RUN ?= .
e2e-multi:
ifneq ($(E2E_SKIP_IMAGE),1)
	$(MAKE) image VERSION=e2e IMAGE=$(E2E_GO_IMAGE)
endif
	E2E_GO_IMAGE=$(E2E_GO_IMAGE) go test -tags e2e -count=1 -timeout 100m -v -run '$(E2E_RUN)' ./e2e/multi

# k8ssandra-operator drop-in test (RGO-49, needs kind, helm, kubectl, jq and docker with about
# 8 GiB): builds the Go image (skip with OPERATOR_SKIP_IMAGE=1), creates a kind cluster with
# k8ssandra-operator and a 3-node K8ssandraCluster with the Java Reaper image, checks Java, swaps
# Java -> Go -> Java, checks Go, then deletes the cluster (KEEP=1 keeps it). Reaper's storage is
# local, or Cassandra with OPERATOR_STORAGE=cassandra. See docs/operator-dropin.md.
OPERATOR_STORAGE ?= local
OPERATOR_GO_IMAGE ?= cassandra-reaper:dropin-go
operator-dropin:
ifneq ($(OPERATOR_SKIP_IMAGE),1)
	$(MAKE) image VERSION=dropin IMAGE=$(OPERATOR_GO_IMAGE)
endif
	@trap '[ "$(KEEP)" = 1 ] || e2e/operator/down.sh' EXIT; \
	export GO_IMAGE_LOCAL=$(OPERATOR_GO_IMAGE) STORAGE=$(OPERATOR_STORAGE); \
	e2e/operator/up.sh || exit 1; rc=0; \
	e2e/operator/check.sh java || rc=1; \
	e2e/operator/upgrade.sh || rc=1; \
	e2e/operator/check.sh go || rc=1; \
	[ $(OPERATOR_STORAGE) != cassandra ] || e2e/operator/fresh.sh || rc=1; \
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
