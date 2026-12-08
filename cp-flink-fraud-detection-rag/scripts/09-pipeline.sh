#!/usr/bin/env bash
# Phase 9 -- stages 2 (Retrieve) and 3 (Decide) as CMF FlinkApplications.
#
#   STAGES="enricher agent" (default)  -- or deploy just one
#   SKIP_BUILD=1                        -- reuse already-loaded images
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
require_cmd docker kind jq

STAGES="${STAGES:-enricher agent}"
APPS="http://localhost:8080/cmf/api/v1/environments/fraud-env/applications"

# stage -> image / application / output topic. (case, not declare -A: macOS bash is 3.2)
image_of() { case $1 in enricher) echo cp-fraud-lab/claims-enricher:0.1.0 ;; agent) echo cp-fraud-lab/fraud-verdict-agent:0.1.0 ;; esac; }
app_of()   { case $1 in enricher) echo claims-enricher ;; agent) echo fraud-verdict-agent ;; esac; }
topic_of() { case $1 in enricher) echo claims-enriched ;; agent) echo claims-reviewed ;; esac; }

if [[ " $STAGES " == *" agent "* ]] && ! k -n "$NS_GATEWAY" get deploy agentgateway >/dev/null 2>&1; then
  warn "agentgateway is not deployed -- stage 3 will emit LLM_ERROR verdicts until scripts/06-gateway.sh runs"
fi

if [ "${SKIP_BUILD:-0}" != 1 ]; then
  for s in $STAGES; do
    say "building $(image_of $s) (Maven runs inside Docker; first build ~3 min)"
    docker build -q --target "$s" -t "$(image_of $s)" "$LAB_ROOT/agent" >/dev/null
    kind_load "$(image_of $s)"
  done
fi

job_state() { curl -s "$APPS/$1" | jq -r '.status.jobStatus.state // .status.jobStatus // "PENDING"' 2>/dev/null; }

for s in $STAGES; do
  app=$(app_of $s)
  say "deploying FlinkApplication $app"
  # Delete first so a rebuilt image with the same tag is actually picked up.
  curl -s -X DELETE "$APPS/$app" >/dev/null
  for _ in $(seq 1 40); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$APPS/$app")" = 404 ] \
      && ! k -n "$NS_FLINK" get flinkdeployment "$app" >/dev/null 2>&1 && break
    sleep 3
  done
  resp=$(curl -s -H 'Content-Type: application/json' -X POST "$APPS" --data-binary @<(render "$LAB_ROOT/agent/apps/$app.json"))
  echo "$resp" | jq -e '.errors // empty' >/dev/null 2>&1 && die "$app rejected: $(echo "$resp" | jq -c .errors)"

  deadline=$(( $(date +%s) + 300 ))
  until [ "$(job_state "$app")" = RUNNING ]; do
    st=$(job_state "$app")
    [ "$st" = FAILED ] && die "$app FAILED -- k -n $NS_FLINK logs deploy/$app"
    [ "$(date +%s)" -lt "$deadline" ] || die "$app not RUNNING after 5 min (state: $st) -- k -n $NS_FLINK get pods"
    sleep 5
  done
  ok "$app RUNNING"
done

# New consumer groups start at LATEST, so wait for fresh records downstream.
count() {
  kafka_tool kafka-get-offsets \
    --bootstrap-server "$KAFKA_INTERNAL" --topic "$1" 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
for s in $STAGES; do
  t=$(topic_of $s); before=$(count "$t")
  say "waiting for a new record on $t (next Naples spike; spikes come every 4-5 min)"
  deadline=$(( $(date +%s) + 420 ))
  until [ "$(count "$t")" -gt "$before" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || die "no new records on $t in 7 min -- k -n $NS_FLINK logs deploy/$(app_of $s)"
    sleep 5
  done
  ok "$t: +$(( $(count "$t") - before )) new record(s)"
done

cat <<EOF

${c_green}${c_bold}pipeline running${c_reset}
  watch verdicts   scripts/watch-verdicts.sh
  the finale       scripts/gateway-policy.sh revoke   (then: grant)
EOF
