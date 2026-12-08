#!/usr/bin/env bash
# Phase 4 -- Confluent Manager for Apache Flink + the environment and compute pool.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

say "CMF $CMF_CHART_VERSION"
helm --kube-context "$KCTX" upgrade --install cmf \
  confluentinc/confluent-manager-for-apache-flink \
  --namespace "$NS_CONFLUENT" \
  --version "$CMF_CHART_VERSION" \
  --values <(render "$LAB_ROOT/platform/cmf-values.yaml") \
  --wait --timeout 12m

wait_pods "$NS_CONFLUENT" "app.kubernetes.io/name=confluent-manager-for-apache-flink" 1 600

say "node ports"
k apply -f "$LAB_ROOT/platform/nodeports.yaml"

say "waiting for the CMF API on localhost:8080"
deadline=$(( $(date +%s) + 180 ))
until curl -sf --max-time 5 http://localhost:8080/cmf/api/v1/environments >/dev/null 2>&1; do
  [ "$(date +%s)" -lt "$deadline" ] || die "CMF API did not answer on localhost:8080"
  sleep 5
done
ok "CMF API is up"

say "environment + compute pool"
k apply -f "$LAB_ROOT/platform/cmf-resources.yaml"

# CFK reconciles these through the CMF REST API, so readiness is reported on the
# CR status rather than by a pod appearing.
for cr in flinkenvironment/fraud-env flinkcomputepool/fraud-pool; do
  say "waiting for $cr"
  deadline=$(( $(date +%s) + 300 ))
  # CFK 3.4 reports CMF-backed CRs on .status.cfkInternalState (there is no .status.phase).
  # ERROR can be transient: on a fresh install the environment is reconciled before
  # the CMFRestClass it references ("endpoint is not set"), and CFK retries. Only
  # give up at the deadline, reporting CMF's last error message.
  until state=$(k -n "$NS_CONFLUENT" get "$cr" -o jsonpath='{.status.cfkInternalState}' 2>/dev/null); [ "$state" = "CREATED" ]; do
    [ "$(date +%s)" -lt "$deadline" ] || die "$cr never reached CREATED (state ${state:-none}): $(k -n "$NS_CONFLUENT" get "$cr" -o jsonpath='{.status.cmfSync.errorMessage}')"
    sleep 5
  done
  ok "$cr CREATED"
done

say "what CMF sees"
curl -s http://localhost:8080/cmf/api/v1/environments | python3 -m json.tool 2>/dev/null | head -30

cat <<EOF

${c_green}${c_bold}CMF ready${c_reset}
  CMF REST / web UI   http://localhost:8080
  environment         fraud-env   (Flink pods land in namespace '$NS_FLINK')
  compute pool        fraud-pool  (DEDICATED, Flink $FLINK_VERSION)

next: scripts/05-mongo.sh
EOF
