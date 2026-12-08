#!/usr/bin/env bash
# Phase 6 -- the LLM backend + agentgateway, the governance point for stage 3.
#
#   LLM_PROVIDER=ollama   (default) local model, no key, no cost, works offline
#     OLLAMA_MODE=host      (default) Ollama on the laptop, reached via host.docker.internal
#     OLLAMA_MODE=cluster   Ollama as a pod in the cluster (Linux / shared clusters)
#     OLLAMA_MODEL=qwen2.5:7b   (full default; lite: qwen2.5:1.5b)
#   LLM_PROVIDER=anthropic  Claude; needs ANTHROPIC_API_KEY in the environment
#
# The agent is identical either way: it asks agentgateway for "fraud-model".
# Re-run with a different LLM_PROVIDER to swap the backend; stage 3 is untouched.
#
# Verifies: the agent identity gets a real model reply, other callers get 403,
# and (REHEARSE=1, default) the revoke/grant finale works with no pod restart.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
require_cmd curl jq

GATEWAY_URL="${GATEWAY_URL:-http://localhost:3000}"
REHEARSE="${REHEARSE:-1}"

# ---- 1. the backend ---------------------------------------------------------
# ollama_pull <api-base> <model> -- pull a model through the HTTP API if missing.
ollama_pull() {
  local api="$1" model="$2"
  if curl -sf "$api/api/tags" | jq -e --arg m "$model" '.models[] | select(.name == $m or .name == ($m + ":latest"))' >/dev/null; then
    ok "model $model present"
    return
  fi
  say "pulling $model (one time; offline: see README 'Running the workshop')"
  curl -sf -X POST "$api/api/pull" -d "{\"model\": \"$model\", \"stream\": false}" \
    | jq -e '.status == "success"' >/dev/null || die "ollama pull $model failed"
  ok "model $model pulled"
}

# Ollama is needed in every mode: stage 2's embeddings are always local.
if [ "$OLLAMA_MODE" = cluster ]; then
  say "Ollama in the cluster ($OLLAMA_IMAGE)"
  render "$LAB_ROOT/llm/ollama.yaml" | k apply -f -
  wait_rollout deployment/ollama "$NS_GATEWAY" 300s
  k -n "$NS_GATEWAY" port-forward svc/ollama 11435:11434 >/dev/null 2>&1 &
  pf=$!; trap 'kill $pf 2>/dev/null' EXIT; sleep 3
  OLLAMA_API=http://localhost:11435
  OLLAMA_URL="http://ollama.$NS_GATEWAY.svc.cluster.local:11434/v1"
else
  say "Ollama on this machine"
  curl -sf --max-time 5 http://localhost:11434/api/version >/dev/null || die "Ollama is not running on localhost:11434.
      macOS:  brew install ollama && brew services start ollama
      Linux:  curl -fsSL https://ollama.com/install.sh | sh
      (or run Ollama inside the cluster: OLLAMA_MODE=cluster $0)"
  ok "Ollama $(curl -s http://localhost:11434/api/version | jq -r .version) on localhost:11434"
  OLLAMA_API=http://localhost:11434
  OLLAMA_URL="http://host.docker.internal:11434/v1"
fi
ollama_pull "$OLLAMA_API" "$EMBED_MODEL"
EMBED_BASE_URL="$OLLAMA_URL"

case "$LLM_PROVIDER" in
  ollama)
    LLM_MODEL="$OLLAMA_MODEL"; LLM_API_KEY="ollama"   # Ollama ignores the key; the field must be set
    ollama_pull "$OLLAMA_API" "$OLLAMA_MODEL"
    LLM_BASE_URL="$OLLAMA_URL"
    ;;
  anthropic)
    [ -n "${ANTHROPIC_API_KEY:-}" ] || die "LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY in this shell."
    LLM_MODEL="$ANTHROPIC_MODEL"; LLM_API_KEY="$ANTHROPIC_API_KEY"
    LLM_BASE_URL="https://api.anthropic.com/v1"   # Anthropic's OpenAI-compatible endpoint
    ;;
  *) die "LLM_PROVIDER must be ollama or anthropic (got '$LLM_PROVIDER')" ;;
esac

# ---- 2. provider config for the gateway --------------------------------------
# The gateway now lives in $NS_GATEWAY (platform team), not $NS_FLINK (application
# team). Remove an older copy from $NS_FLINK: its NodePorts would block the new one.
if k -n "$NS_FLINK" get deploy agentgateway >/dev/null 2>&1; then
  warn "moving agentgateway from namespace $NS_FLINK to $NS_GATEWAY"
  k -n "$NS_FLINK" delete deploy/agentgateway svc/agentgateway svc/agentgateway-nodeport \
    configmap/agentgateway-config configmap/llm-provider secret/llm-api-key --ignore-not-found >/dev/null
  k -n "$NS_FLINK" delete deploy/ollama svc/ollama pvc/ollama-models --ignore-not-found >/dev/null 2>&1 || true
fi
say "gateway backend: $LLM_PROVIDER / $LLM_MODEL"
cm_out=$(k -n "$NS_GATEWAY" create configmap llm-provider \
    --from-literal=LLM_PROVIDER="$LLM_PROVIDER" \
    --from-literal=LLM_MODEL="$LLM_MODEL" \
    --from-literal=LLM_BASE_URL="$LLM_BASE_URL" \
    --from-literal=EMBED_MODEL="$EMBED_MODEL" \
    --from-literal=EMBED_BASE_URL="$EMBED_BASE_URL" \
    --dry-run=client -o yaml | k apply -f -)
# The key goes in via stdin: never a file in the repo, never a process argument.
secret_out=$(printf '%s' "$LLM_API_KEY" \
  | k -n "$NS_GATEWAY" create secret generic llm-api-key --from-file=LLM_API_KEY=/dev/stdin \
      --dry-run=client -o yaml | k apply -f -)
k -n "$NS_GATEWAY" delete secret llm-api-keys --ignore-not-found >/dev/null   # pre-Ollama name
echo "  $cm_out"; echo "  $secret_out"

say "agentgateway ($AGENTGATEWAY_IMAGE), GRANTED policy"
gw_out=$(k apply -f "$LAB_ROOT/gateway/agentgateway.yaml"); echo "$gw_out"
# Restart only when needed, so plain re-runs stay restart-free: provider settings
# reach the container as env vars, and the config's startup block (metrics fields)
# is read only at startup. Policy changes never need this -- they reload live.
if { [[ "$cm_out$secret_out" == *configured* ]] || [[ "$gw_out" == *"configmap/agentgateway-config configured"* ]]; } \
   && k -n "$NS_GATEWAY" get pod -l app=agentgateway -o name | grep -q .; then
  say "gateway settings changed -- restarting agentgateway"
  k -n "$NS_GATEWAY" rollout restart deployment/agentgateway
fi
wait_rollout deployment/agentgateway "$NS_GATEWAY" 180s

# ---- 3. verify -----------------------------------------------------------------
# call <x-agent-id or empty> -> "<body>\n<status>"
call() {
  local hdr=()
  [ -n "$1" ] && hdr=(-H "x-agent-id: $1")
  curl -s --max-time 180 -w '\n%{http_code}' \
    -H 'content-type: application/json' ${hdr[@]+"${hdr[@]}"} \
    "$GATEWAY_URL/v1/chat/completions" \
    -d '{"model":"fraud-model","max_tokens":20,"temperature":0,"messages":[{"role":"user","content":"Reply with exactly: gateway ok"}]}' \
    || printf '\n000'   # connection error: report status 000 instead of aborting (set -e)
}

say "waiting for $GATEWAY_URL"
deadline=$(( $(date +%s) + 60 ))
until curl -s -o /dev/null --max-time 3 "$GATEWAY_URL"; do
  [ "$(date +%s)" -lt "$deadline" ] || die "nothing answering on $GATEWAY_URL (check kind/cluster.yaml 30300 -> 3000)"
  sleep 2
done

say "test 1: the agent identity is allowed through to the model (first call loads the model)"
# Right after a gateway restart the NodePort can still route to the old,
# terminating pod for a few seconds: retry connection errors (000) briefly.
for _ in 1 2 3 4 5 6; do
  resp=$(call fraud-verdict-agent); code=${resp##*$'\n'}; body=${resp%$'\n'*}
  [ "$code" != 000 ] && break; sleep 3
done
case "$code" in
  200) ok "HTTP 200 -- $LLM_MODEL replied: $(printf '%s' "$body" | jq -r '.choices[0].message.content' 2>/dev/null | head -c 80)" ;;
  401) die "HTTP 401 from the provider: the API key was rejected." ;;
  403) die "HTTP 403: the gateway refused the agent identity -- the GRANTED policy is not in effect." ;;
  *)   die "HTTP $code: ${body:0:300}
      (Ollama host mode: can pods reach host.docker.internal:11434? try OLLAMA_MODE=cluster)" ;;
esac

say "test 2: an unidentified caller is refused"
resp=$(call ""); code=${resp##*$'\n'}
[ "$code" = 403 ] && ok "HTTP 403 -- no x-agent-id, no access" || die "expected 403, got $code"

say "test 3: stage 2's identity can embed (policy RAG)"
emb=$(curl -s --max-time 60 -H 'content-type: application/json' -H 'x-agent-id: claims-enricher' \
  "$GATEWAY_URL/v1/embeddings" -d '{"model":"embed-model","input":"hurricane roof damage"}' | jq '.data[0].embedding | length' 2>/dev/null)
[ "${emb:-0}" -gt 0 ] && ok "embed-model ($EMBED_MODEL) returned $emb dims" || die "embeddings through the gateway failed"

say "test 4: a different agent identity is refused"
resp=$(call some-other-agent); code=${resp##*$'\n'}
[ "$code" = 403 ] && ok "HTTP 403 -- wrong identity, no access" || die "expected 403, got $code"

if [ "$REHEARSE" = 1 ]; then
  say "rehearsing the finale (REHEARSE=0 to skip)"
  "$LAB_ROOT/scripts/gateway-policy.sh" revoke
  "$LAB_ROOT/scripts/gateway-policy.sh" grant
fi

cat <<EOF

${c_green}${c_bold}agentgateway ready${c_reset}  backend: $LLM_PROVIDER / $LLM_MODEL
  LLM endpoint   $GATEWAY_URL/v1/chat/completions   (in-cluster: http://agentgateway.$NS_GATEWAY.svc.cluster.local:3000)
  admin UI       http://localhost:15000/ui
  agent request  x-agent-id: fraud-verdict-agent   model: "fraud-model"
  embeddings     x-agent-id: claims-enricher       model: "embed-model" ($EMBED_MODEL)
  the finale     scripts/gateway-policy.sh revoke | grant | status
  swap backend   LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=... scripts/06-gateway.sh

next: scripts/07-data.sh
EOF
