#!/usr/bin/env bash
# Delete the kind cluster. The image bundle and the repo are left alone, so a
# rebuild after this is fast and offline.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

if ! kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER_NAME"; then
  ok "no cluster '$KIND_CLUSTER_NAME' to delete"; exit 0
fi

if [ "${FORCE:-0}" != "1" ]; then
  printf 'Delete kind cluster %s and everything in it? [y/N] ' "$KIND_CLUSTER_NAME"
  read -r reply
  case "$reply" in [yY]*) ;; *) echo "aborted"; exit 0;; esac
fi

say "deleting cluster $KIND_CLUSTER_NAME"
kind delete cluster --name "$KIND_CLUSTER_NAME"
ok "gone. Rebuild with scripts/01-cluster.sh (images are still in the bundle)."
