#!/usr/bin/env bash
# LLM token consumption per workload identity, from agentgateway's metrics.
#
#   scripts/token-usage.sh
#
# The reference design shows gen_ai token metrics in Prometheus labelled by service account.
# The lab reads the same metric (agentgateway_gen_ai_client_token_usage) straight
# from the gateway's stats endpoint; the agent_identity label comes from
# config.metrics.fields in gateway/agentgateway.yaml. Point Prometheus at port
# 15020 of the agentgateway pod for dashboards.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

k -n "$NS_GATEWAY" port-forward deploy/agentgateway 15020:15020 >/dev/null 2>&1 &
pf=$!; trap 'kill $pf 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do curl -sf -o /dev/null http://localhost:15020/metrics && break; sleep 0.5; done

say "LLM tokens by identity (since the gateway started)"
curl -s http://localhost:15020/metrics \
  | grep '^agentgateway_gen_ai_client_token_usage_sum' \
  | python3 /dev/fd/3 3<<'EOF'
import re, sys, collections
tot = collections.defaultdict(float)
for line in sys.stdin:
    labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
    key = (labels.get("agent_identity", "?"), labels.get("gen_ai_request_model", "?"))
    tot[key + (labels.get("gen_ai_token_type", "?"),)] += float(line.rsplit(" ", 1)[1])
print(f"  {'identity':<22} {'model':<20} {'input':>10} {'output':>10}")
for ident, model in sorted({(i, m) for i, m, _ in tot}):
    print(f"  {ident:<22} {model:<20} {tot[(ident, model, 'input')]:>10.0f} {tot[(ident, model, 'output')]:>10.0f}")
EOF
echo
echo "  budget: 2,000,000 tokens/hour per identity (gateway/agentgateway.yaml, localRateLimit)"
