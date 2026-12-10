#!/usr/bin/env bash
# Phase 7 -- data: SQL catalog, the pipeline topics, the FEMA policy corpus in
# MongoDB (RAG store), and the live claims generator.
# Needs agentgateway (06): the policy corpus is embedded through it.
#   SKIP_BUILD=1  use the image from the offline bundle instead of building
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
require_cmd docker kind jq python3

IMAGE="cp-fraud-lab/claims-tools:0.1.0"

say "Flink SQL catalog (fraud-catalog / claims-db)"
k apply -f "$LAB_ROOT/platform/cmf-catalog.yaml"
for cr in flinkkafkacatalog/fraud-catalog flinkkafkadatabase/claims-db; do
  k -n "$NS_CONFLUENT" wait --for=jsonpath='{.status.cfkInternalState}'=CREATED "$cr" --timeout=180s >/dev/null \
    || die "$cr: $(k -n "$NS_CONFLUENT" get "$cr" -o jsonpath='{.status.cmfSync.errorMessage}')"
  ok "$cr CREATED"
done

say "pipeline tables (flink/01-tables.sql)"
run_sql_file tables "$LAB_ROOT/flink/01-tables.sql"
for s in claims claims-flagged claims-enriched claims-reviewed claims-dlq; do
  # Through the API server's service proxy, not localhost:8081: another program on that host
  # port (e.g. an SSH tunnel) would answer for a different Schema Registry.
  k get --raw "/api/v1/namespaces/$NS_CONFLUENT/services/schemaregistry:8081/proxy/subjects/$s-value/versions/latest" >/dev/null 2>&1 \
    || die "schema $s-value not registered"
done
ok "5 topics + schemas: claims, claims-flagged, claims-enriched, claims-reviewed, claims-dlq"

if [ "${SKIP_BUILD:-0}" = 1 ]; then
  ok "SKIP_BUILD=1: using the $IMAGE already loaded in kind (offline bundle)"
else
  say "building $IMAGE"
  docker build -q -t "$IMAGE" "$LAB_ROOT/data" >/dev/null
  kind_load "$IMAGE"
fi

k -n "$NS_GATEWAY" get deploy agentgateway >/dev/null 2>&1 || die "agentgateway not deployed -- run scripts/06-gateway.sh first (it embeds the policy corpus)"
say "seeding MongoDB FEMA policy corpus"
k -n "$NS_FLINK" delete job seed-cases seed-policies --ignore-not-found >/dev/null
k apply -f "$LAB_ROOT/data/k8s.yaml"
if ! k -n "$NS_FLINK" wait --for=condition=complete job/seed-policies --timeout=300s >/dev/null; then
  k -n "$NS_FLINK" logs job/seed-policies --tail=20 || true
  die "seed-policies job did not complete"
fi
k -n "$NS_FLINK" logs job/seed-policies | sed 's/^/    /'
ok "fema.policy_sections seeded, vector index policy_vec_idx READY"

# A changed image with the same tag is not picked up by a running pod.
k -n "$NS_FLINK" scale deployment/claims-generator --replicas=1 >/dev/null
k -n "$NS_FLINK" rollout restart deployment/claims-generator >/dev/null
wait_rollout deployment/claims-generator "$NS_FLINK" 120s

say "verifying claims are flowing"
sleep 15
end_offsets() {
  kafka_tool kafka-get-offsets \
    --bootstrap-server "$KAFKA_INTERNAL" --topic claims 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
n1=$(end_offsets); sleep 10; n2=$(end_offsets)
[ "$n2" -gt "$n1" ] || die "claims topic is not growing ($n1 -> $n2); check: k -n $NS_FLINK logs deploy/claims-generator"
ok "claims topic: $n2 records, +$((n2 - n1)) in 10s"

cat <<EOF

${c_green}${c_bold}data ready${c_reset}
  live claims      kubectl -n $NS_FLINK logs -f deploy/claims-generator   (SPIKE / INJECTED lines = ground truth)
  query in SQL     scripts/cmf-sql.sh peek "SELECT * FROM claims"
  MongoDB corpus   fema.policy_sections, index policy_vec_idx

next: scripts/08-detect.sh
EOF
