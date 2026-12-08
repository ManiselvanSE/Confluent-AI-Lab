#!/usr/bin/env bash
# The governance finale: switch the agent's LLM access without restarting anything.
#
#   scripts/gateway-policy.sh revoke   # platform team revokes fraud-verdict-agent
#   scripts/gateway-policy.sh grant    # restore access
#   scripts/gateway-policy.sh status   # what the gateway currently enforces
#
# How it stays restart-free: `kubectl apply` replaces the ConfigMap, the kubelet
# swaps the mounted file, and agentgateway (which watches the file) reloads its
# `llm` policy in place. The kubelet normally takes up to ~60-90s to propagate a
# ConfigMap change; touching a pod annotation makes it resync the volume right
# away. Annotating does NOT restart the pod -- the script checks that.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

GATEWAY_URL="${GATEWAY_URL:-http://localhost:3000}"
AGENT_ID="fraud-verdict-agent"

# HTTP status of one request made as the agent. A revoked agent is refused by
# the gateway (403) before anything reaches the model, so that probe is free.
# A granted probe makes a real 1-token call (free with the default Ollama backend).
probe() {
  curl -s -o /dev/null -w '%{http_code}' --max-time 60 \
    -H 'content-type: application/json' -H "x-agent-id: $AGENT_ID" \
    "$GATEWAY_URL/v1/chat/completions" \
    -d '{"model":"fraud-model","max_tokens":1,"messages":[{"role":"user","content":"ping"}]}'
}

pod_name()     { k -n "$NS_GATEWAY" get pod -l app=agentgateway -o jsonpath='{.items[0].metadata.name}'; }
pod_restarts() { k -n "$NS_GATEWAY" get pod -l app=agentgateway -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}'; }

switch() {
  local file="$1" want="$2" label="$3"
  local pod before start code
  pod=$(pod_name); before=$(pod_restarts)

  say "$label: kubectl apply -f ${file#"$LAB_ROOT"/}"
  k apply -f "$file"
  k -n "$NS_GATEWAY" annotate pod "$pod" --overwrite lab/policy-sync="$(date +%s)" >/dev/null

  start=$(date +%s)
  until code=$(probe); [ "$code" = "$want" ]; do
    [ $(( $(date +%s) - start )) -lt 120 ] || die "gateway still answers $code after 120s (wanted $want)"
    sleep 1
  done

  [ "$(pod_name)" = "$pod" ] && [ "$(pod_restarts)" = "$before" ] \
    || die "the agentgateway pod was replaced or restarted -- the demo claim would be false"
  ok "agent now gets HTTP $code, $(( $(date +%s) - start ))s after apply (same pod $pod, restarts=$before)"
}

case "${1:-}" in
  revoke) switch "$LAB_ROOT/gateway/policy-revoked.yaml" 403 "REVOKE" ;;
  grant)  switch "$LAB_ROOT/gateway/agentgateway.yaml"   200 "GRANT"  ;;
  status)
    state=$(k -n "$NS_GATEWAY" get configmap agentgateway-config -o jsonpath='{.metadata.labels.policy-state}')
    echo "ConfigMap policy-state: ${state:-unknown}"
    echo "gateway answers the agent with HTTP $(probe)"
    ;;
  *) echo "usage: $0 revoke|grant|status" >&2; exit 2 ;;
esac
