#!/usr/bin/env bash
# Follow ONE claim through every stage of the pipeline -- the "follow one message" demo.
#
#   scripts/trace-claim.sh                 # latest claim injected in a Naples spike
#   scripts/trace-claim.sh CLM-1A2B3C4D5E  # a specific claim id
#
# Reads each Kafka topic and prints that claim's record at each hop:
#   generator log -> claims -> claims-flagged -> claims-enriched -> claims-reviewed | claims-dlq
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

ID="${1:-}"
if [ -z "$ID" ]; then
  line=$(k -n "$NS_FLINK" logs deploy/claims-generator 2>/dev/null | grep INJECTED | tail -1)
  [ -n "$line" ] || die "no INJECTED claim yet -- wait for a Naples spike (every 4-5 min)"
  ID=$(echo "$line" | awk '{print $3}')
fi

find_in() { topic_find "$1" "$ID"; }
hop() { printf '\n%s%s%s  %s\n' "$c_blue$c_bold" "$1" "$c_reset" "$2"; }

say "tracing $ID"

hop "0. generator" "(kubectl -n $NS_FLINK logs deploy/claims-generator)"
k -n "$NS_FLINK" logs deploy/claims-generator 2>/dev/null | grep "$ID" | head -1 | sed 's/^/   /' \
  || echo "   (normal traffic: only spike claims are logged with their scenario)"

hop "1. claims" "<- generator (Python producer, key = city)"
r=$(find_in claims)
[ -n "$r" ] && echo "$r" | jq -c '{city, assistance_type, claim_amount, insurance_payout, is_primary_residence, property_use, assessment_source, shared_bank_account_applicants, duplicate_of_claim_id}' | sed 's/^/   /' \
  || echo "   not found"

hop "2. claims-flagged" "<- STAGE 1: Flink SQL statement detect-anomalies (ML_DETECT_ANOMALIES per city window)"
r=$(find_in claims-flagged)
[ -n "$r" ] && echo "$r" | jq -c '{city, window_claim_count, window_total, window_expected_total, window_upper_bound}' | sed 's/^/   /' \
  || echo "   not flagged: its city window was not anomalous, so the pipeline stops here (by design)"

hop "3. claims-enriched" "<- STAGE 2: FlinkApplication claims-enricher (embed via agentgateway + MongoDB \$vectorSearch)"
r=$(find_in claims-enriched)
[ -n "$r" ] && echo "$r" | jq -r '.policy_context[] | "   \(.section_id)  \(.title)  (similarity \(.score))"' \
  || echo "   not enriched yet"

hop "4. claims-reviewed / claims-dlq" "<- STAGE 3: FlinkApplication fraud-verdict-agent (Flink Agents -> agentgateway -> LLM)"
r=$(find_in claims-reviewed)
if [ -n "$r" ]; then
  echo "$r" | jq -r '"   verdict:        \(.verdict)  (confidence \(.confidence), source \(.verdict_source))",
                     "   issues_found:   \(.issues_found)",
                     "   policy_basis:   \(.policy_basis)",
                     "   summary:        \(.summary)",
                     "   decided by:     \(.agent_identity)"'
else
  r=$(find_in claims-dlq)
  [ -n "$r" ] && echo "$r" | jq -r '"   NO VERDICT -> claims-dlq  reason: \(.reason)", "   detail: \(.detail[0:160])"' \
    || echo "   no verdict yet (stage 3 takes ~1 s per claim; retry in a few seconds)"
fi
echo
