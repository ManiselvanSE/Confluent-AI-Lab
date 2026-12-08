#!/usr/bin/env bash
# End-to-end smoke test of a running lab. Run after scripts/09-pipeline.sh.
#
#   scripts/verify.sh
#
# Checks every stage and the governance features, waiting through one Naples
# spike (spikes come every 4-5 min). Exercises the revoke and restores access.
# Prints PASS/FAIL per check and exits non-zero if anything failed.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

CMF="http://localhost:8080/cmf/api/v1/environments/fraud-env"
fails=0
pass() { ok "PASS  $*"; }
fail() { warn "FAIL  $*"; fails=$((fails + 1)); }
check() { local name="$1"; shift; if "$@" >/dev/null 2>&1; then pass "$name"; else fail "$name"; fi; }

count() {
  kafka_tool kafka-get-offsets \
    --bootstrap-server "$KAFKA_INTERNAL" --topic "$1" 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
# json-registry records: the 5-byte header may contain "\n" or NUL bytes.
records() {
  kafka_tool kafka-console-consumer --bootstrap-server "$KAFKA_INTERNAL" \
    --topic "$1" --from-beginning --timeout-ms 6000 2>/dev/null | LC_ALL=C grep -a '{' | LC_ALL=C sed 's/^[^{]*//'
}

say "platform"
check "all pods Running" bash -c "! kubectl --context $KCTX get pods -A --no-headers | awk '\$4!=\"Running\" && \$4!=\"Completed\"' | grep -q ."
check "stage 1 statement RUNNING" bash -c "curl -s $CMF/statements/detect-anomalies | jq -e '.status.phase == \"RUNNING\"'"
for app in claims-enricher fraud-verdict-agent; do
  check "$app RUNNING" bash -c "curl -s $CMF/applications/$app | jq -e '.status.jobStatus.state == \"RUNNING\"'"
done
check "gateway grants the agent (200)" bash -c "$LAB_ROOT/scripts/gateway-policy.sh status | grep -q 'HTTP 200'"

say "pipeline (waiting through one Naples spike, up to 7 min)"
f0=$(count claims-flagged); e0=$(count claims-enriched); r0=$(count claims-reviewed)
deadline=$(( $(date +%s) + 420 ))
until [ "$(count claims-reviewed)" -gt "$r0" ] && [ "$(count claims-enriched)" -gt "$e0" ]; do
  [ "$(date +%s)" -lt "$deadline" ] || break
  sleep 15
done
sleep 30   # let the rest of the spike drain through stage 3
[ "$(count claims-flagged)"  -gt "$f0" ] && pass "stage 1 flagged claims (+$(( $(count claims-flagged) - f0 )))" || fail "stage 1 flagged nothing"
[ "$(count claims-enriched)" -gt "$e0" ] && pass "stage 2 enriched claims (+$(( $(count claims-enriched) - e0 )))" || fail "stage 2 produced nothing"
[ "$(count claims-reviewed)" -gt "$r0" ] && pass "stage 3 produced verdicts (+$(( $(count claims-reviewed) - r0 )))" || fail "stage 3 produced nothing"

# Only the windows flagged during THIS run (claims-flagged has one partition, so f0 is its
# start offset). Reading the whole topic made one old false positive fail every later run
# until retention removed it. Stage 1 can flag a random burst in another city now and then
# (tested 2026-12-08: Bradenton, 21 claims in one window by chance); this checks the spike.
f1=$(count claims-flagged)
flagged_cities=$(kafka_tool kafka-console-consumer --bootstrap-server "$KAFKA_INTERNAL" --topic claims-flagged \
    --partition 0 --offset "$f0" --max-messages $(( f1 - f0 )) --timeout-ms 6000 2>/dev/null \
  | LC_ALL=C grep -a '{' | LC_ALL=C sed 's/^[^{]*//' | jq -r .city | sort -u | tr '\n' ' ')
[ "$flagged_cities" = "Naples " ] && pass "only Naples flagged during this run" || fail "flagged cities during this run: $flagged_cities(expected only Naples)"
with_ctx=$(records claims-enriched | tail -20 | jq -s '[.[] | select((.policy_context | length) > 0)] | length')
[ "${with_ctx:-0}" -gt 0 ] && pass "policy context attached (RAG): $with_ctx of the last 20 claims" || fail "no policy context on enriched claims"
verdicts=$(records claims-reviewed | jq -r .verdict | sort | uniq -c | tr '\n' ' ')
echo "    verdict mix: $verdicts"
[ "$(records claims-reviewed | jq -r .verdict | sort -u | wc -l | tr -d ' ')" -ge 3 ] \
  && pass "verdicts span >= 3 of the 5 verdict outcomes" || fail "verdicts too uniform: $verdicts"
records claims-dlq | jq -r .reason | grep -q PII_BLOCKED \
  && pass "PII guard blocked a claim (claims-dlq PII_BLOCKED)" \
  || warn "SKIP  no PII claim in the spikes so far (about 2 per spike; re-run later)"

say "governance"
check "token metrics labelled by identity" bash -c "$LAB_ROOT/scripts/token-usage.sh | grep -q fraud-verdict-agent"
if "$LAB_ROOT/scripts/gateway-policy.sh" revoke >/tmp/verify-revoke.log 2>&1; then
  pass "revoke: agent gets 403, same pod, no restart ($(grep -o '[0-9]*s after apply' /tmp/verify-revoke.log))"
else
  fail "revoke (see /tmp/verify-revoke.log)"
fi
emb=$(curl -s --max-time 60 -H 'content-type: application/json' -H 'x-agent-id: claims-enricher' \
  http://localhost:3000/v1/embeddings -d '{"model":"embed-model","input":"roof"}' | jq '.data[0].embedding | length' 2>/dev/null)
[ "${emb:-0}" -gt 0 ] && pass "retrieval still allowed while the agent is revoked" || fail "retrieval blocked during revoke"
"$LAB_ROOT/scripts/gateway-policy.sh" grant >/tmp/verify-grant.log 2>&1 \
  && pass "grant: access restored" || fail "grant (see /tmp/verify-grant.log)"

echo
if [ "$fails" -eq 0 ]; then
  printf '%sverify: all checks passed%s\n' "$c_green$c_bold" "$c_reset"
else
  die "verify: $fails check(s) failed"
fi
