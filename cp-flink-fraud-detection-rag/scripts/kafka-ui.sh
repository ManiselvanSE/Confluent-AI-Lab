#!/usr/bin/env bash
# OPTIONAL Kafka dashboard (Kafbat Kafka UI) at http://localhost:8085
#
#   scripts/kafka-ui.sh          # deploy (first time) and open the tunnel
#   scripts/kafka-ui.sh stop     # close the tunnel (the pod keeps running)
#   scripts/kafka-ui.sh remove   # delete the dashboard from the cluster
#
# kind only maps a fixed set of host ports, so the UI is reached through a
# `kubectl port-forward` running in the background. A laptop restart closes that
# tunnel: just run this script again.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

PORT="${KAFKA_UI_PORT:-8085}"
PIDFILE="${TMPDIR:-/tmp}/cp-fraud-lab-kafka-ui.pid"

stop_tunnel() {
  if [ -f "$PIDFILE" ] && kill "$(cat "$PIDFILE")" 2>/dev/null; then ok "tunnel on :$PORT closed"; fi
  rm -f "$PIDFILE"
}

case "${1:-start}" in
  stop)   stop_tunnel; exit 0 ;;
  remove) stop_tunnel; k delete -f "$LAB_ROOT/platform/kafka-ui.yaml" --ignore-not-found; exit 0 ;;
  start)  ;;
  *) echo "usage: $0 [start|stop|remove]" >&2; exit 2 ;;
esac

say "Kafka UI (Kafbat) in namespace $NS_CONFLUENT"
k apply -f "$LAB_ROOT/platform/kafka-ui.yaml" >/dev/null
wait_rollout deployment/kafka-ui "$NS_CONFLUENT" 240s

stop_tunnel
nohup kubectl --context "$KCTX" -n "$NS_CONFLUENT" port-forward svc/kafka-ui "$PORT:8080" >/dev/null 2>&1 &
echo $! > "$PIDFILE"
for _ in $(seq 1 30); do
  curl -sf -o /dev/null "http://localhost:$PORT/actuator/health" && break; sleep 1
done
curl -sf -o /dev/null "http://localhost:$PORT/actuator/health" || die "Kafka UI not answering on localhost:$PORT"

cat <<EOF

${c_green}${c_bold}Kafka UI ready${c_reset}   http://localhost:$PORT
  Topics          claims, claims-flagged, claims-enriched, claims-reviewed, claims-dlq
  Consumers       claims-enricher, fraud-verdict-agent (lag)
  Schema Registry the topic schemas
  stop tunnel     scripts/kafka-ui.sh stop      remove: scripts/kafka-ui.sh remove
EOF
