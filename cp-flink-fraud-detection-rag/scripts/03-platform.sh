#!/usr/bin/env bash
# Phase 3 -- Kafka (KRaft) + Schema Registry via CFK.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

say "applying Confluent Platform ($CP_VERSION, slim single-broker profile)"
render "$LAB_ROOT/platform/cp-core.yaml" | k apply -f -

# CFK brings these up in dependency order; waiting on each in turn gives a far
# more readable failure than one combined timeout.
wait_pods "$NS_CONFLUENT" "app=kraftcontroller" 1 600
wait_pods "$NS_CONFLUENT" "app=kafka" 1 900
wait_pods "$NS_CONFLUENT" "app=schemaregistry" 1 600

say "node ports"
k apply -f "$LAB_ROOT/platform/nodeports.yaml"

say "kafka-tools pod (Kafka CLI clients run here, not in the broker)"
render "$LAB_ROOT/platform/kafka-tools.yaml" | k apply -f -
wait_rollout deployment/kafka-tools "$NS_CONFLUENT" 180s

say "verifying Kafka from inside the cluster"
kafka_tool kafka-broker-api-versions --bootstrap-server "$KAFKA_INTERNAL" 2>/dev/null | head -2 \
  || warn "in-cluster broker check failed"

say "verifying Schema Registry"
if curl -sf --max-time 10 http://localhost:8081/subjects >/dev/null 2>&1; then
  ok "Schema Registry reachable at http://localhost:8081"
else
  warn "Schema Registry not yet answering on localhost:8081 (NodePort may still be wiring up)"
fi

echo
k -n "$NS_CONFLUENT" get pods
cat <<EOF

${c_green}${c_bold}platform ready${c_reset}
  Kafka (from the Mac)       localhost:30092
  Kafka (in cluster)         kafka.confluent.svc.cluster.local:9071
  Schema Registry (Mac)      http://localhost:8081
  Schema Registry (cluster)  http://schemaregistry.confluent.svc.cluster.local:8081

next: scripts/04-cmf.sh
EOF
