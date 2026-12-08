#!/usr/bin/env bash
# Phase 2 -- cert-manager, Confluent for Kubernetes, Confluent Flink Kubernetes Operator.
#
# Order matters: the Flink operator's admission webhook needs cert-manager's
# CRDs to exist before its chart renders, so cert-manager goes first and we wait.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cmd helm kubectl
require_cluster

say "helm repos"
helm repo add jetstack https://charts.jetstack.io >/dev/null 2>&1 || true
helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1 || true
helm repo update >/dev/null
ok "repos updated"

H="helm --kube-context $KCTX"

say "cert-manager $CERT_MANAGER_VERSION"
$H upgrade --install cert-manager jetstack/cert-manager \
  --namespace cert-manager --create-namespace \
  --version "$CERT_MANAGER_VERSION" \
  --set crds.enabled=true \
  --wait --timeout 10m

say "Confluent for Kubernetes (chart $CFK_CHART_VERSION)"
# enableCMFDay2Ops lets CFK manage CMF resources (FlinkEnvironment, ComputePool,
# catalogs) as Kubernetes CRs instead of only through the CMF REST API.
$H upgrade --install confluent-operator confluentinc/confluent-for-kubernetes \
  --namespace "$NS_CONFLUENT" \
  --version "$CFK_CHART_VERSION" \
  --set enableCMFDay2Ops=true \
  --set enableFlinkSQL=true \
  --set namespaced=false \
  --wait --timeout 10m

say "Confluent Flink Kubernetes Operator (chart $FLINK_OPERATOR_CHART_VERSION)"
# Watches both namespaces: CP lives in 'confluent', Flink job pods in 'flink'.
$H upgrade --install cp-flink-kubernetes-operator confluentinc/flink-kubernetes-operator \
  --namespace "$NS_CONFLUENT" \
  --version "$FLINK_OPERATOR_CHART_VERSION" \
  --set "watchNamespaces={$NS_CONFLUENT,$NS_FLINK}" \
  `# chart default requests 3Gi/2 CPU; it uses ~0.8Gi. Requests are what the` \
  `# scheduler reserves, so the default alone blocked a pipeline stage.` \
  --set operatorPod.resources.requests.memory="$OPERATOR_MEM_REQ" \
  --set operatorPod.resources.requests.cpu=250m \
  --set operatorPod.resources.limits.memory=2Gi \
  --set operatorPod.resources.limits.cpu=2 \
  --wait --timeout 10m

say "status"
k -n cert-manager get pods
k -n "$NS_CONFLUENT" get pods
k get crd -o name | grep -E 'confluent|flink' | sed 's|customresourcedefinition.apiextensions.k8s.io/|  crd: |'

echo
printf '%soperators ready%s -- next: scripts/03-platform.sh\n' "$c_green$c_bold" "$c_reset"
