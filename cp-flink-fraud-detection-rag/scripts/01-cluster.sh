#!/usr/bin/env bash
# Phase 1 -- create the kind cluster.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cmd kind kubectl docker

if kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER_NAME"; then
  ok "kind cluster '$KIND_CLUSTER_NAME' already exists (delete with scripts/99-teardown.sh)"
else
  say "creating kind cluster '$KIND_CLUSTER_NAME' on $KIND_NODE_IMAGE"
  kind create cluster \
    --name "$KIND_CLUSTER_NAME" \
    --image "$KIND_NODE_IMAGE" \
    --config "$LAB_ROOT/kind/cluster.yaml" \
    --wait 180s
fi

k cluster-info
k get nodes -o wide

say "namespaces"
for ns in "$NS_CONFLUENT" "$NS_FLINK" "$NS_GATEWAY" "$NS_MONGO"; do
  k create namespace "$ns" --dry-run=client -o yaml | k apply -f - >/dev/null
  ok "namespace/$ns"
done

# kind's default StorageClass is rancher local-path, which is already the
# default -- assert it rather than assume, because every Confluent StatefulSet
# PVC binds through it and a missing default SC fails with a confusing
# "pod has unbound immediate PersistentVolumeClaims" much later.
say "storage"
sc=$(k get sc -o jsonpath='{range .items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")]}{.metadata.name}{"\n"}{end}')
[ -n "$sc" ] || die "no default StorageClass in the cluster"
ok "default StorageClass: $sc"

echo
printf '%scluster ready%s -- next: scripts/02-operators.sh\n' "$c_green$c_bold" "$c_reset"
