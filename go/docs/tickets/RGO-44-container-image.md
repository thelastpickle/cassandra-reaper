# RGO-44: Container image and CI publishing

**Estimate:** 1d · **Depends on:** RGO-43 · **Spec:** Architecture → Image; Goal 1 (drop-in)

## Scope
`go/Dockerfile`, multi-stage:
1. A `node` stage builds the UI (`make ui`).
2. A `golang` stage builds `CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=$VERSION"`.
3. Final stage: `gcr.io/distroless/static-debian12:nonroot`, or `scratch` + CA certs + tzdata.
   - **User and group 1001**, to match the Java image (`adduser -u 1001`). Volume permissions on
     `/var/lib/cassandra-reaper` must keep working with existing PVCs.
   - Create `/var/lib/cassandra-reaper/storage` owned by 1001. `VOLUME /var/lib/cassandra-reaper`.
     Keep `/etc/cassandra-reaper/config` and `/etc/cassandra-reaper/shiro` as empty dirs too, in
     case the operator mounts there; check the operator's pod spec.
   - `ENV` defaults equal to the Java Dockerfile's for every supported variable. They are also
     Go-side defaults (RGO-02), so this is belt-and-braces, and it keeps `docker inspect` familiar.
   - `ENTRYPOINT ["/usr/local/bin/reaper"]`, `CMD ["cassandra-reaper"]`. Install the binary at a path
     the operator doesn't override. If the operator sets `command:` to
     `/usr/local/bin/entrypoint.sh`, also install the binary under that name. Check the operator's
     reaper deployment template; this decides drop-in viability.
   - `EXPOSE 8080 8081`.
4. CI: build multi-arch (amd64, arm64) with buildx, run `trivy` (or `grype`) and fail on
   high or critical findings, and push to the same registry as the Java image under a distinct
   tag (`<version>-go`) until the switch.
5. Report the image size and CVE count next to the Java image's, in the PR.

## Acceptance criteria
- `docker run <image>` with `REAPER_HTTP_MANAGEMENT_ENABLE=true` and auth env set starts, and
  `curl :8080/ping` returns 204.
- The image runs as 1001 with no shell.
- The scan is clean.

## Note from RGO-42
- `make ui` (`go/internal/webui/build.sh`) runs `docker run` itself (pinned
  `node:16-bullseye@sha256:cd59a612…`), so it can't run inside a Dockerfile `node` stage as is.
  Either run `make ui` before `docker build` (CI already does, in `go.yml`) and `COPY` the
  checkout with the built `go/internal/webui/dist/`, or give the node stage the script's steps
  directly: on a copy of `src/ui`, the navbar replacement (`##VERSION##`, `##GIT-SHA##`,
  `##BUILD-DATE##` from `app/navbar.template.jsx` into `app/jsx/navbar.jsx`), `npm install`,
  `npm run bower -- --allow-root`, `npm run minimize`, then copy `src/ui/build/` over
  `go/internal/webui/dist/` before `go build`. Node must be ≤ 16 (webpack 4, OpenSSL 1.1).
- `go build` alone embeds only the placeholder `index.html`/`login.html`; check the image
  serves the real UI (`/webui/index.js` 200).
- `.dockerignore`: don't exclude `go/internal/webui/dist/`; do exclude `src/ui/node_modules`,
  `src/ui/bower_components`, `src/ui/build`.
