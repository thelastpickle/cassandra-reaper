#!/usr/bin/env bash
# Creates the kind cluster, installs cert-manager and k8ssandra-operator (Helm), loads the Go
# image, and deploys the K8ssandraCluster with the Java Reaper image. Waits for the Cassandra
# datacenter Ready and the Reaper pod Ready. Idempotent: an existing cluster is reused, if its
# Reaper has the same storage.
#
# Environment: STORAGE=local|cassandra (default local), GO_IMAGE_LOCAL (default cassandra-reaper:dropin-go, built with
# `make -C go image VERSION=dropin IMAGE=cassandra-reaper:dropin-go`).
source "$(dirname "$0")/lib.sh"

T0=$SECONDS
step() { log "== $* (t+$((SECONDS - T0))s)"; }

for tool in kind helm kubectl docker jq curl; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done
docker image inspect "$GO_IMAGE_LOCAL" >/dev/null 2>&1 || die "Go image $GO_IMAGE_LOCAL not found: build it first"
log "Docker: $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes of memory')"

step "kind cluster $KIND_CLUSTER"
if ! kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER"; then
  kind create cluster --name "$KIND_CLUSTER" --config "$HERE/kind.yaml" --wait 120s
fi

step "load the Go image as $GO_IMAGE_REF"
docker tag "$GO_IMAGE_LOCAL" "$GO_IMAGE_REF"
kind load docker-image --name "$KIND_CLUSTER" "$GO_IMAGE_REF"

step "cert-manager $CERT_MANAGER_VERSION"
kubectl --context "$CTX" apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml" >/dev/null
for d in cert-manager cert-manager-cainjector cert-manager-webhook; do
  kubectl --context "$CTX" -n cert-manager rollout status "deployment/$d" --timeout 300s
done

step "k8ssandra-operator chart $OPERATOR_CHART_VERSION"
helm repo add k8ssandra https://helm.k8ssandra.io/stable >/dev/null 2>&1 || true
helm repo update k8ssandra >/dev/null
helm upgrade --install k8ssandra-operator k8ssandra/k8ssandra-operator --kube-context "$CTX" \
  --version "$OPERATOR_CHART_VERSION" -n "$NS" --create-namespace --wait --timeout 10m

step "K8ssandraCluster $KC (Java Reaper, $STORAGE storage)"
had=$(k get k8ssandracluster "$KC" --ignore-not-found -o jsonpath='{.spec.reaper.storageType}')
[[ -z "$had" || "$had" == "$STORAGE" ]] || die "the kind cluster has a Reaper on $had storage: run down.sh first"
# Retried: the operator's webhooks can refuse the first apply while their certificates settle.
wait_until 300 "K8ssandraCluster applied" apply_manifest
wait_until 300 "CassandraDatacenter $DC created" k get cassandradatacenter "$DC"
k wait "cassandradatacenter/$DC" --for=condition=Ready --timeout=1800s
step "Cassandra datacenter Ready"
set_image java
step "Reaper pod Ready ($(reaper_image))"
wait_until 600 "Reaper resource Ready" reaper_cr_ready
step "up.sh done"
