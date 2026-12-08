#!/usr/bin/env bash
# Build the offline image bundle -- run ONCE, on good network.
#
# Why this exists: a cold `03-platform.sh` on this machine spent ~7 minutes
# pulling cp-server alone, and the full lab is ~4 GB of images. Thirty people
# pulling that simultaneously over conference WiFi does not finish, and the
# workshop dies in the first twenty minutes.
#
# The output is a single tar per image under bundle/. Ship the directory (USB,
# shared drive, internal artifact store) and attendees run 91-load-images.sh,
# which imports straight into the kind node's containerd -- no registry, no
# network, no Docker Hub rate limits.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cmd docker

BUNDLE_DIR="${BUNDLE_DIR:-$LAB_ROOT/bundle}"
mkdir -p "$BUNDLE_DIR"

# Keep this list in sync with versions.env. Images pulled by Helm charts
# (operators, cert-manager, CMF) are included because attendees are offline.
images=(
  "$KIND_NODE_IMAGE"
  "$CP_SERVER_IMAGE"
  "$CP_SR_IMAGE"
  "$CFK_INIT_CONTAINER"
  "$FLINK_SQL_IMAGE"
  "$FLINK_BASE_IMAGE"
  "$MONGO_IMAGE"
  "$AGENTGATEWAY_IMAGE"
  "confluentinc/confluent-operator:${CFK_CHART_VERSION}"   # CFK image tag = chart version, not app version
  "confluentinc/cp-flink-kubernetes-operator:1.16.1-cp1"
  "confluentinc/cp-cmf:${CMF_CHART_VERSION}"
  "quay.io/jetstack/cert-manager-controller:${CERT_MANAGER_VERSION}"
  "quay.io/jetstack/cert-manager-webhook:${CERT_MANAGER_VERSION}"
  "quay.io/jetstack/cert-manager-cainjector:${CERT_MANAGER_VERSION}"
)
# The kind node image already contains kindnetd, local-path-provisioner, coredns,
# etcd and the kube-* control plane. In-cluster Ollama is optional:
[ "${OLLAMA_MODE:-host}" = cluster ] && images+=("$OLLAMA_IMAGE")

# The lab is built and demoed on arm64 Macs, but a workshop room is mixed. Set
# BUNDLE_PLATFORM=linux/amd64 to build a bundle for Intel machines.
PLATFORM="${BUNDLE_PLATFORM:-linux/$(docker info --format '{{.Architecture}}' | sed 's/aarch64/arm64/;s/x86_64/amd64/')}"
say "bundling for platform: $PLATFORM"

manifest="$BUNDLE_DIR/manifest.txt"
: > "$manifest"
failed=()

for img in "${images[@]}"; do
  tar="$BUNDLE_DIR/$(echo "$img" | tr '/:' '__').tar"
  if [ -s "$tar" ]; then ok "cached $(basename "$tar")"; echo "$img" >> "$manifest"; continue; fi
  say "pull $img"
  if ! docker pull --platform "$PLATFORM" "$img" >/dev/null 2>&1; then
    warn "could not pull $img -- skipping"; failed+=("$img"); continue
  fi
  docker save "$img" -o "$tar"
  echo "$img" >> "$manifest"
  ok "saved $(basename "$tar") ($(du -h "$tar" | cut -f1))"
done

# Lab-built images (data/, agent/). They cannot be pulled, and offline attendees
# cannot rebuild them (pip + Maven need network), so they are built here for the
# bundle's PLATFORM -- cross-built via buildx when that differs from this machine.
# Attendees then run 07-data.sh / 09-pipeline.sh with SKIP_BUILD=1.
lab_images=(
  "cp-fraud-lab/claims-tools:0.1.0|data|"
  "cp-fraud-lab/claims-enricher:0.1.0|agent|enricher"
  "cp-fraud-lab/fraud-verdict-agent:0.1.0|agent|agent"
)
for spec in "${lab_images[@]}"; do
  IFS='|' read -r img ctx target <<< "$spec"
  tar="$BUNDLE_DIR/$(echo "$img" | tr '/:' '__').tar"
  say "build $img for $PLATFORM"
  if docker buildx build --platform "$PLATFORM" -q ${target:+--target "$target"} -t "$img" \
       -o "type=docker,dest=$tar" "$LAB_ROOT/$ctx" >/dev/null; then
    echo "$img" >> "$manifest"
    ok "saved $(basename "$tar") ($(du -h "$tar" | cut -f1))"
  else
    warn "could not build $img for $PLATFORM"; failed+=("$img")
  fi
done

# Ollama models, so offline attendees skip the ~2 GB download. Copies each model's
# manifest plus exactly the blobs it references; 91-load-images.sh installs them.
OLLAMA_SRC="${OLLAMA_MODELS:-$HOME/.ollama/models}"
for m in ${BUNDLE_OLLAMA_MODELS:-qwen2.5:7b qwen2.5:1.5b nomic-embed-text}; do
  name=${m%%:*}; tag=${m##*:}; [ "$name" = "$m" ] && tag=latest   # untagged -> :latest
  mf="$OLLAMA_SRC/manifests/registry.ollama.ai/library/$name/$tag"
  if [ ! -f "$mf" ]; then
    warn "Ollama model $m not found locally (ollama pull $m) -- skipping"; failed+=("ollama:$m"); continue
  fi
  dest="$BUNDLE_DIR/ollama-models"
  mkdir -p "$dest/manifests/registry.ollama.ai/library/$name" "$dest/blobs"
  cp "$mf" "$dest/manifests/registry.ollama.ai/library/$name/$tag"
  for d in $(jq -r '.config.digest, .layers[].digest' "$mf"); do
    cp -n "$OLLAMA_SRC/blobs/sha256-${d#sha256:}" "$dest/blobs/" 2>/dev/null || true
  done
  ok "Ollama model $m"
done

echo
say "bundle summary"
du -sh "$BUNDLE_DIR"
printf '  %s image archives\n' "$(wc -l < "$manifest" | tr -d ' ')"
if [ "${#failed[@]}" -gt 0 ]; then
  warn "${#failed[@]} image(s) could not be pulled:"
  printf '    %s\n' "${failed[@]}" >&2
  warn "chart-managed image tags drift between chart versions; verify with:"
  warn "  helm template <chart> --version <ver> | grep 'image:'"
fi
echo
printf 'Ship %s to attendees, who then run scripts/91-load-images.sh\n' "$BUNDLE_DIR"
