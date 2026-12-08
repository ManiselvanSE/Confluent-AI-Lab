#!/usr/bin/env bash
# Load the offline image bundle into the kind node. Run by each attendee after
# 01-cluster.sh and before 02-operators.sh.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cmd kind docker
require_cluster

BUNDLE_DIR="${BUNDLE_DIR:-$LAB_ROOT/bundle}"
[ -d "$BUNDLE_DIR" ] || die "no bundle at $BUNDLE_DIR (build it first with 90-bundle-images.sh)"

shopt -s nullglob
tars=("$BUNDLE_DIR"/*.tar)
[ "${#tars[@]}" -gt 0 ] || die "no .tar archives in $BUNDLE_DIR"

say "loading ${#tars[@]} image archive(s) into kind node '$KIND_CLUSTER_NAME'"
for tar in "${tars[@]}"; do
  # The kind node image itself is in the bundle for the host's docker, not for
  # containerd inside the node -- loading it into itself is meaningless.
  case "$(basename "$tar")" in kindest_node*) ok "skip node image $(basename "$tar")"; continue;; esac
  printf '  %s ... ' "$(basename "$tar")"
  if kind load image-archive "$tar" --name "$KIND_CLUSTER_NAME" >/dev/null 2>&1; then
    printf '%sok%s\n' "$c_green" "$c_reset"
  else
    printf '%sFAILED%s\n' "$c_red" "$c_reset"
  fi
done

say "images now present in the node"
docker exec "${KIND_CLUSTER_NAME}-control-plane" crictl images 2>/dev/null \
  | awk 'NR==1 || /confluent|flink|mongo|agentgateway|cert-manager/' | head -25

echo
printf '%simages loaded%s -- next: scripts/02-operators.sh\n' "$c_green$c_bold" "$c_reset"

# Ollama models from the bundle (90-bundle-images.sh) -- installs into the local
# Ollama model store, so 06-gateway.sh finds them without downloading.
if [ -d "$BUNDLE_DIR/ollama-models" ]; then
  dest="${OLLAMA_MODELS:-$HOME/.ollama/models}"
  say "installing bundled Ollama models into $dest"
  mkdir -p "$dest"
  cp -Rn "$BUNDLE_DIR/ollama-models/." "$dest/" 2>/dev/null || cp -R "$BUNDLE_DIR/ollama-models/." "$dest/"
  find "$BUNDLE_DIR/ollama-models/manifests" -type f | sed 's|.*/library/||; s|/|:|' | while read -r m; do ok "model $m"; done
  ok "restart Ollama to pick them up: brew services restart ollama"
fi
