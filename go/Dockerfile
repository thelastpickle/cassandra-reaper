# syntax=docker/dockerfile:1
# Copyright 2026 The Last Pickle Ltd
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Go Reaper image, a drop-in for the Java Reaper image (same variables, ports, user and volumes).
#
# Build from the repository root (the web UI is committed source under go/internal/webui/ui,
# so there is no UI build step):
#
#   make -C go image                     # or:
#   docker build -f go/Dockerfile --build-arg VERSION=x.y.z -t cassandra-reaper:x.y.z-go .

# Builder: runs on the build platform and cross-compiles, so multi-arch builds need no QEMU.
# golang:1.26-bookworm, multi-arch index digest.
FROM --platform=$BUILDPLATFORM golang:1.26-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go/go.mod go/go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY go/ ./
# modernc.org/sqlite is pure Go, so CGO_ENABLED=0 gives a static binary on every arch.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/reaper ./cmd/reaper
# RUN in the final stage would need QEMU for a foreign arch: make the directories here, owned by
# 1001:1001 (COPY --chown). The leaves are group-writable, so an fsGroup (the operator's is
# 1000) works too; the COPY targets themselves get 0755, as Java's mkdir gives them. The
# Docker-mode config template goes where the Java image ADDs it (config.ImageTemplatePath),
# world-readable; a file mounted there replaces it, as in Java.
RUN mkdir -p /out/rootfs/var/lib/cassandra-reaper/storage \
             /out/rootfs/etc/cassandra-reaper/config \
             /out/rootfs/etc/cassandra-reaper/shiro \
             /out/rootfs/var/tmp/cassandra-reaper \
 && chmod 0775 /out/rootfs/var/lib/cassandra-reaper/storage \
               /out/rootfs/etc/cassandra-reaper/config \
               /out/rootfs/etc/cassandra-reaper/shiro \
 && install -m 0644 internal/config/image/cassandra-reaper.yml /out/rootfs/etc/cassandra-reaper/cassandra-reaper.yml

# Red Hat UBI 10 micro (multi-arch): no package manager, and no CA certificates, which come from
# the builder at the path RHEL uses. Tracks the latest tag on purpose.
FROM registry.access.redhat.com/ubi10/ubi-micro:latest
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/pki/tls/certs/ca-bundle.crt

# The Java image's ENV block, minus JAVA_OPTS. Every value equals the Go default
# (internal/config/dockerfile_test.go checks it), so this only keeps `docker inspect` familiar.
# Variables Go ignores (REAPER_JMX_*, REAPER_METRICS_*, ...) are kept at their image defaults,
# which Go accepts without a warning.
ENV REAPER_SEGMENT_COUNT_PER_NODE=64 \
    REAPER_REPAIR_PARALELLISM=DATACENTER_AWARE \
    REAPER_REPAIR_INTENSITY=0.9 \
    REAPER_MAX_PENDING_COMPACTIONS=20 \
    REAPER_SCHEDULE_DAYS_BETWEEN=7 \
    REAPER_REPAIR_RUN_THREADS=15 \
    REAPER_HANGING_REPAIR_TIMEOUT_MINS=30 \
    REAPER_STORAGE_TYPE=memory \
    REAPER_ENABLE_CROSS_ORIGIN=true \
    REAPER_INCREMENTAL_REPAIR=false \
    REAPER_SUBRANGE_INCREMENTAL=false \
    REAPER_BLACKLIST_TWCS=false \
    REAPER_ENABLE_DYNAMIC_SEED_LIST=true \
    REAPER_REPAIR_MANAGER_SCHEDULING_INTERVAL_SECONDS=30 \
    REAPER_JMX_CONNECTION_TIMEOUT_IN_SECONDS=20 \
    REAPER_USE_ADDRESS_TRANSLATOR=false \
    REAPER_DATACENTER_AVAILABILITY=ALL \
    REAPER_AUTO_SCHEDULING_ENABLED=false \
    REAPER_AUTO_SCHEDULING_INITIAL_DELAY_PERIOD=PT15S \
    REAPER_AUTO_SCHEDULING_PERIOD_BETWEEN_POLLS=PT10M \
    REAPER_AUTO_SCHEDULING_TIME_BEFORE_FIRST_SCHEDULE=PT5M \
    REAPER_AUTO_SCHEDULING_SCHEDULE_SPREAD_PERIOD=PT6H \
    REAPER_AUTO_SCHEDULING_ADAPTIVE=true \
    REAPER_AUTO_SCHEDULING_INCREMENTAL=false \
    REAPER_AUTO_SCHEDULING_PERCENT_UNREPAIRED_THRESHOLD=10 \
    REAPER_AUTO_SCHEDULING_EXCLUDED_CLUSTERS="[]" \
    REAPER_AUTO_SCHEDULING_EXCLUDED_KEYSPACES="[]" \
    REAPER_JMX_PORTS="{}" \
    REAPER_JMX_AUTH_USERNAME="" \
    REAPER_JMX_AUTH_PASSWORD="" \
    REAPER_JMX_CREDENTIALS="" \
    REAPER_LOGGING_ROOT_LEVEL=INFO \
    REAPER_LOGGING_LOGGERS="{}" \
    REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT='"%-6level [%d] [%t] %logger{5} - %msg %n"' \
    REAPER_LOGGING_APPENDERS_CONSOLE_THRESHOLD=INFO \
    REAPER_SERVER_APP_PORT=8080 \
    REAPER_SERVER_APP_BIND_HOST="0.0.0.0" \
    REAPER_SERVER_ADMIN_PORT=8081 \
    REAPER_SERVER_ADMIN_BIND_HOST="0.0.0.0" \
    REAPER_CASS_ACTIVATE_QUERY_LOGGER=false \
    REAPER_CASS_CLUSTER_NAME="clustername" \
    REAPER_CASS_CONTACT_POINTS="" \
    REAPER_CASS_KEYSPACE="reaper_db" \
    REAPER_CASS_LOCAL_DC="" \
    REAPER_CASS_AUTH_ENABLED="false" \
    REAPER_CASS_AUTH_USERNAME="cassandra" \
    REAPER_CASS_AUTH_PASSWORD="cassandra" \
    REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED="false" \
    REAPER_CASS_SCHEMA_AGREEMENT_INTERVAL="2000" \
    REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT="10" \
    REAPER_CASS_REQUEST_TIMEOUT="10s" \
    REAPER_DB_URL="" \
    REAPER_DB_USERNAME="" \
    REAPER_DB_PASSWORD="" \
    REAPER_METRICS_ENABLED=false \
    REAPER_METRICS_FREQUENCY="1 minute" \
    REAPER_METRICS_REPORTERS="[]" \
    REAPER_AUTH_ENABLED="true" \
    REAPER_AUTH_USER="" \
    REAPER_AUTH_PASSWORD="" \
    REAPER_READ_USER="" \
    REAPER_READ_USER_PASSWORD="" \
    REAPER_MAX_PARALLEL_REPAIRS=2 \
    REAPER_MGMT_API_METRICS_PORT=9000 \
    REAPER_HTTP_MANAGEMENT_PORT=8080 \
    REAPER_HTTP_MANAGEMENT_ENABLE="false" \
    REAPER_HTTP_MANAGEMENT_KEYSTORE_PATH="" \
    REAPER_HTTP_MANAGEMENT_TRUSTSTORE_PATH="" \
    REAPER_HTTP_MANAGEMENT_TRUSTSTORES_DIR="" \
    REAPER_MGMT_API_METRICS_TLS="false" \
    REAPER_TMP_DIRECTORY="/var/tmp/cassandra-reaper" \
    REAPER_MEMORY_STORAGE_DIRECTORY="/var/lib/cassandra-reaper/storage" \
    REAPER_PURGE_RECORDS_AFTER_IN_DAYS=30

# One COPY per tree: a COPY --chown of the whole rootfs would also re-own /etc, /var, /var/lib
# and /var/tmp.
COPY --from=build --chown=1001:1001 /out/rootfs/var/lib/cassandra-reaper /var/lib/cassandra-reaper
COPY --from=build --chown=1001:1001 /out/rootfs/etc/cassandra-reaper /etc/cassandra-reaper
COPY --from=build --chown=1001:1001 /out/rootfs/var/tmp/cassandra-reaper /var/tmp/cassandra-reaper
COPY --from=build /out/reaper /usr/local/bin/reaper

VOLUME /var/lib/cassandra-reaper

EXPOSE 8080 8081

# The Java image's user and group (adduser -u 1001), so existing volumes keep working. The
# binary runs as any uid (the k8ssandra operator runs it as 1000:1000 with a read-only root).
USER 1001:1001

# The k8ssandra operator sets no command, only args (schema-migration for its init container),
# so no entrypoint.sh alias is needed.
ENTRYPOINT ["/usr/local/bin/reaper"]
CMD ["cassandra-reaper"]
