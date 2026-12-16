# RGO-44 Container image and CI publishing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task, inline (see `go/docs/specs/2026-12-14-ticket-automation-design.md`). Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `go/Dockerfile` builds a small, shell-less image that drops in for the Java image
(`src/server/src/main/docker/Dockerfile`): the same user and group (1001), the same volume, the
same ports, the same `ENV` defaults for every variable Go supports, the same `cassandra-reaper`
command, and an entrypoint path the k8ssandra operator can use. `make image` builds it. CI
builds it on every push, scans it with Trivy (failing on HIGH/CRITICAL), checks that it starts
and answers `/ping`, and pushes multi-arch `<version>-go` tags only where registry secrets
exist.

**Architecture:** a multi-stage `go/Dockerfile` with the repository root as context. Following
the RGO-42 note, the UI is built **before** `docker build` (`make ui`, as CI already does) and
the stage copies the checkout, `go/internal/webui/dist/` included. A `golang` stage builds
`CGO_ENABLED=0`; the final stage is `gcr.io/distroless/static-debian12:nonroot` with the user
switched to 1001. Directories that must exist with owner 1001 are created in the build stage
and copied with `--chown`, since the final stage has no shell.

**Tech Stack:** Docker buildx, `golang:<go.mod version>` (pin the digest),
`gcr.io/distroless/static-debian12:nonroot` (pin the digest), GitHub Actions
(`docker/setup-qemu-action`, `docker/setup-buildx-action`, `docker/build-push-action`,
`aquasecurity/trivy-action`, each pinned to a released version; check the current ones).

**Spec:** `go/docs/tickets/RGO-44-container-image.md`, with its "Note from" sections (RGO-42,
RGO-43); design spec "Architecture → Image" and Goal 1.

Sources: `src/server/src/main/docker/Dockerfile` (ENV list, user, dirs, volumes, entrypoint),
`entrypoint.sh`, `.github/workflows/ci.yaml` (the Java image publish job: registry, tags,
platforms), `.github/workflows/go.yml`, `go/Makefile`, `go/internal/webui/build.sh`,
`go/internal/config/vars.go` (`IsKnownVar`, `IgnoredVars`, `ImageDefault`) and
`go/internal/config/validate.go` (`IgnoredVarWarnings` is silent when a value equals the
image default).

## Decisions (builder's calls)

1. **Operator compatibility** (read by the orchestrator on 2026-12-16 from
   `k8ssandra/k8ssandra-operator` `main`, `pkg/reaper/deployment.go`; re-check that file
   quickly in case it moved):
   - **No `command:`** on any container. The main container has no `args` (it relies on the
     image's `CMD`). The init container `reaper-schema-init` (Cassandra storage only) has
     `args: ["schema-migration"]`. So `ENTRYPOINT ["/usr/local/bin/reaper"]` plus `CMD
     ["cassandra-reaper"]` is enough, and no `entrypoint.sh` alias is needed (say so in the
     README);
   - default security context: **`runAsUser: 1000`, `runAsGroup: 1000`, `fsGroup: 1000`**,
     `runAsNonRoot: true`, **`readOnlyRootFilesystem: true`**, all capabilities dropped. So
     the image's 1001 user is overridden in operator deployments. The binary must run as any
     uid and must write only under the mounted paths;
   - mounts: emptyDirs at `/etc/cassandra-reaper/config`, `/tmp` and `/var/tmp/cassandra-reaper`;
     the storage PVC at **`/var/lib/cassandra-reaper/storage`** (memory storage). TLS stores
     go under `/etc/encryption/{mgmt,server}`;
   - env the operator sets that Go must know (check `config.IsKnownVar`; if one is unknown,
     add it as ignored with a reason and its image default in a separate commit with a test):
     `REAPER_SKIP_SCHEMA_MIGRATION`, `REAPER_HEAP_SIZE`, `REAPER_CASS_*`,
     `REAPER_HTTP_MANAGEMENT_*`, `REAPER_SERVER_TLS_*`, `REAPER_AUTO_SCHEDULING_*`,
     `REAPER_DATACENTER_AVAILABILITY`, `REAPER_ENABLE_DYNAMIC_SEED_LIST`, `REAPER_STORAGE_TYPE`;
   - probes: HTTP `GET /healthcheck` on 8081 (initial delay 45 s, period 15 s).
   Then:
   - binary at `/usr/local/bin/reaper`; `ENTRYPOINT ["/usr/local/bin/reaper"]`,
     `CMD ["cassandra-reaper"]`; `EXPOSE 8080 8081`; `USER 1001:1001` (the Java image's
     user, for plain `docker run` and existing PVCs);
   - `/var/lib/cassandra-reaper/storage`, `/etc/cassandra-reaper/config`,
     `/etc/cassandra-reaper/shiro` and `/var/tmp/cassandra-reaper` exist and belong to
     1001:1001, mode 0775 so that an fsGroup of 1000 still works on the volumes. `VOLUME
     /var/lib/cassandra-reaper`;
   - an **operator-like run** is part of the local acceptance (decision 7): `docker run
     --read-only --user 1000:1000 --tmpfs /tmp --tmpfs /var/tmp/cassandra-reaper -v
     <vol>:/var/lib/cassandra-reaper/storage`, plus the smoke checks.
2. **ENV.** Copy the Java `ENV` block, keeping only the variables `config.IsKnownVar` reports
   as known (supported, or ignored with an image default). Values are identical to Java's.
   Drop `JAVA_OPTS` and anything unknown. Add a Go test (`go/internal/config` or
   `cmd/reaper`) that parses `go/Dockerfile`'s ENV block and checks that every variable is
   known, that no variable produces an `IgnoredVarWarnings` warning, and that each supported
   variable's value equals the Go default. This is the belt-and-braces check the ticket asks
   for; it fails if the Dockerfile and the config drift.
3. **Build stages.** `ARG VERSION=dev`. Builder: `WORKDIR /src`, copy `go/go.mod` and
   `go/go.sum`, `go mod download` (cache mount), copy `go/`, then `CGO_ENABLED=0 GOOS=$TARGETOS
   GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o
   /out/reaper ./cmd/reaper`. Cross-compile with `--platform=$BUILDPLATFORM` on the builder
   for fast multi-arch builds. Check that `modernc.org/sqlite` (or whichever SQLite driver is
   used) builds with `CGO_ENABLED=0` for arm64. The directories from decision 1 are made in the
   builder (`mkdir -p` under `/out/rootfs`) and copied with `COPY --from=build --chown=1001:1001`.
   CA certificates and tzdata are in distroless static. The binary must not need anything
   else: check `ldd`-free (`file /out/reaper` says statically linked).
4. **`.dockerignore`** at the repository root (the context): exclude `.git`,
   `src/ui/node_modules`, `src/ui/bower_components`, `src/ui/build`, `**/target`, `go/bin`,
   `go/coverage*.out`. **Don't** exclude `go/internal/webui/dist/`. If the Java Dockerfiles'
   CI build uses the root context, check that this file doesn't break them: they `ADD` the
   shaded jar from `src/server/target/`, so `**/target` would break them. Exclude only
   `go/**/target` or nothing under `src/server/target`, and say which.
5. **`make image`** (replacing the placeholder): `docker build -f go/Dockerfile -t
   cassandra-reaper:$(VERSION)-go --build-arg VERSION=$(VERSION) ..` after `ui` (make it
   depend on `ui`, or document that `make ui` must run first and check that the real UI is
   embedded: decision 7).
6. **CI** (`.github/workflows/go.yml`, a new `image` job after the `go` job, or extra steps):
   - `make ui`, buildx, and build `linux/amd64` loaded into the local daemon
     (`load: true`);
   - **smoke test**: `docker run -d -e REAPER_HTTP_MANAGEMENT_ENABLE=true -e
     REAPER_AUTH_USER=admin -e REAPER_AUTH_PASSWORD=admin -e <JWT secret env>=<32+ bytes>
     -p 8080:8080 -p 8081:8081 <image>`, then wait for `curl -s -o /dev/null -w '%{http_code}'
     :8080/ping` = 204, and `/webui/index.js` 200 (the real UI is embedded). Then `docker exec
     <c> sh` must fail (no shell), and `docker inspect` must show `User` `1001:1001`. On
     failure, print `docker logs`;
   - **scan**: `aquasecurity/trivy-action` on the loaded image, `severity: HIGH,CRITICAL`,
     `exit-code: 1`, `ignore-unfixed: true`. Record the choice of `ignore-unfixed` in a
     comment;
   - **publish**: only on `push` to `master` or a `v*` tag **and** when the `DOCKERHUB_USER`
     secret is non-empty (`if: ${{ env.HAS_DOCKERHUB == 'true' }}`, with the env set from the
     secret), log in, and build and push `linux/amd64,linux/arm64` with tags
     `<registry>/cassandra-reaper:<version>-go` (and `master-go` on master). The registry and
     repository come from the Java job (`DOCKER_TAG1` and the like in
     `.github/scripts/before_deploy.sh`; read it). On `go-rewrite` pushes to the fork, publish
     must be skipped, not failed: the gate is this workflow;
   - add `go/Dockerfile` and `.dockerignore` to the workflow's `paths` filters.
7. **Local acceptance** (run it, and put the numbers in the report and in the RGO-44 PR notes
   section of `go/README.md`):
   - `make image`, then the smoke test of decision 6 locally: `/ping` 204, `/webui/index.js`
     200, `docker exec … sh` fails, the user is 1001;
   - a volume check: `docker volume create`, chown it the way a PVC made by the Java image
     would be (run the Java image `thelastpickle/cassandra-reaper:latest` once with the volume
     and `REAPER_STORAGE_TYPE=memory`, `REAPER_MEMORY_STORAGE_DIRECTORY=/var/lib/cassandra-reaper/storage`,
     so it creates its files, then stop it). Then start the Go image on the same volume and
     check that it starts, reads that `reaper.db` (RGO-12's compatibility), and answers
     `/ping`. If the Java image can't be pulled, say so and test with a fresh volume only;
   - Trivy locally (`docker run aquasec/trivy image …`) on both images. Report image sizes
     (`docker image inspect -f '{{.Size}}'`) and CVE counts by severity for Go and Java.
8. **Docs.** `go/README.md`: how to build and run the image, the ENV policy, the
   operator-compatibility findings, and the size/CVE table.

## Tasks

### Task 1: operator check
- [ ] Re-check decision 1's findings against the operator file, plus the known-variable check.
  Commit any config change.

### Task 2: Dockerfile, .dockerignore, make image
- [ ] Decision 2's test first (it fails without the Dockerfile). Then decisions 1–5. Build
  locally. Commit.

### Task 3: local acceptance
- [ ] Decision 7. Fix what fails. Commit any fixes.

### Task 4: CI
- [ ] Decision 6. Push only happens later, from the orchestrator, so check the YAML with
  `actionlint` if available (`docker run rhysd/actionlint`), and dry-run the smoke-test script
  locally (put the script in `go/internal/tools/imagecheck/smoke.sh` or similar and call it
  from both CI and the docs). Commit.

### Task 5: docs and gate
- [ ] Decision 8. `make lint test build` in `go/`, then self-review against the ticket's
  acceptance criteria: starts with HTTP management and auth env, `/ping` 204, runs as 1001
  with no shell, scan clean. Report, including the image size and CVE table.

## Review Focus
1. Existing PVCs created by the Java image keep working (uid/gid 1001, the same path).
2. Publishing is skipped, not failed, without secrets.
3. The ENV block matches Java and the Go defaults (tested).
4. The real UI is embedded, not the placeholder.
