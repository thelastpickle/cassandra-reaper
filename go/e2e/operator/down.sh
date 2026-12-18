#!/usr/bin/env bash
# Deletes the kind cluster of the drop-in test (and with it everything the scripts deployed).
source "$(dirname "$0")/lib.sh"
if kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER"; then
  kind delete cluster --name "$KIND_CLUSTER"
else
  log "no kind cluster $KIND_CLUSTER"
fi
