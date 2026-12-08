#!/usr/bin/env bash
# Phase 8 -- stage 1 (Detect): the ML_DETECT_ANOMALIES streaming statement.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

say "stage 1: submitting flink/02-detect-anomalies.sql as statement 'detect-anomalies'"
"$LAB_ROOT/scripts/cmf-sql.sh" detect-anomalies "$LAB_ROOT/flink/02-detect-anomalies.sql" \
  || die "stage 1 statement failed"

say "waiting for the first flagged claims (~200 s generator warm-up + the first Naples spike, up to ~8 min)"
count() {
  kafka_tool kafka-get-offsets \
    --bootstrap-server "$KAFKA_INTERNAL" --topic claims-flagged 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
deadline=$(( $(date +%s) + 600 ))   # 200 s warm-up + first spike within 4-5 min
until [ "$(count)" -gt 0 ]; do
  phase=$(curl -s "http://localhost:8080/cmf/api/v1/environments/fraud-env/statements/detect-anomalies" | jq -r .status.phase)
  [ "$phase" = RUNNING ] || die "statement detect-anomalies is $phase"
  [ "$(date +%s)" -lt "$deadline" ] || die "nothing flagged after 10 min -- check the generator logs for SPIKE lines"
  sleep 10
done
ok "claims-flagged: $(count) claims flagged so far"

cat <<EOF

${c_green}${c_bold}stage 1 running${c_reset}
  statement   detect-anomalies   (CMF UI: http://localhost:8080)
  watch       TOPIC=claims-flagged scripts/watch-verdicts.sh

next: scripts/09-pipeline.sh
EOF
