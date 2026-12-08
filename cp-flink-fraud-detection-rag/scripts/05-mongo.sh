#!/usr/bin/env bash
# Phase 5 -- MongoDB Atlas Local, the vector store for stage 2 (Retrieve).
#
# Deploys the StatefulSet and then proves $vectorSearch actually works with a
# throwaway collection. A ping is not enough: mongot (the search process) comes
# up after mongod, and a ping-only check goes green while vector search would
# still fail.
#
# The real claims collection, its vector index and seed data come later (they
# depend on the reference design data model).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

MONGO_USER="${MONGO_USER:-lab}"
MONGO_PASSWORD="${MONGO_PASSWORD:-labpass}"   # local-only lab default; never exposed beyond localhost

say "credentials secret"
# create --dry-run | apply: idempotent, and updates the Secret if overridden.
# Secrets are namespaced: MongoDB reads it in $NS_MONGO; the clients (stage 2 and the
# policy seeder) read their copy in $NS_FLINK.
for ns in "$NS_MONGO" "$NS_FLINK"; do
  k -n "$ns" create secret generic mongo-credentials \
    --from-literal=username="$MONGO_USER" \
    --from-literal=password="$MONGO_PASSWORD" \
    --dry-run=client -o yaml | k apply -f -
done

# Before the lab gave MongoDB its own namespace it ran in $NS_FLINK. Remove that copy
# (its NodePort 30017 would block the new Service). 07-data.sh re-seeds the corpus.
if k -n "$NS_FLINK" get statefulset mongodb >/dev/null 2>&1; then
  warn "moving MongoDB from namespace $NS_FLINK to $NS_MONGO; re-run scripts/07-data.sh afterwards to re-seed"
  k -n "$NS_FLINK" delete statefulset mongodb --wait
  k -n "$NS_FLINK" delete service mongodb mongodb-nodeport --ignore-not-found
  k -n "$NS_FLINK" delete pvc data-mongodb-0 config-mongodb-0 --ignore-not-found --wait=false
fi

say "MongoDB Atlas Local ($MONGO_IMAGE)"
# volumeClaimTemplates are immutable. A StatefulSet from before the keyfile fix
# (no 'config' volume) cannot be upgraded in place, and its data volume is
# unusable once the pod restarts, so replace both. 07-data.sh re-seeds.
if k -n "$NS_MONGO" get statefulset mongodb >/dev/null 2>&1 \
   && ! k -n "$NS_MONGO" get statefulset mongodb -o jsonpath='{.spec.volumeClaimTemplates[*].metadata.name}' | grep -qw config; then
  warn "replacing pre-fix MongoDB StatefulSet (keyfile was not persisted); re-run scripts/07-data.sh afterwards to re-seed"
  k -n "$NS_MONGO" delete statefulset mongodb --wait
  k -n "$NS_MONGO" delete pvc data-mongodb-0 --ignore-not-found --wait
fi
# A StatefulSet without the 'mongot' volume loses its search indexes on every restart.
# volumeClaimTemplates are immutable: re-create the StatefulSet, keeping its data volumes.
if k -n "$NS_MONGO" get statefulset mongodb >/dev/null 2>&1 \
   && ! k -n "$NS_MONGO" get statefulset mongodb -o jsonpath='{.spec.volumeClaimTemplates[*].metadata.name}' | grep -qw mongot; then
  warn "adding a persistent volume for mongot's search indexes (data is kept; re-run 07-data.sh to rebuild the index)"
  k -n "$NS_MONGO" delete statefulset mongodb --wait   # PVCs are not deleted with the StatefulSet
  # The pod outlives the StatefulSet briefly; without this wait, the readiness check
  # below can pass against the old, terminating pod.
  k -n "$NS_MONGO" wait --for=delete pod/mongodb-0 --timeout=180s >/dev/null 2>&1 || true
fi
render "$LAB_ROOT/mongo/mongodb.yaml" | k apply -f -
wait_pods "$NS_MONGO" "app=mongodb" 1 600

# mongosh inside the pod, authenticated. Output is the last printed value.
msh() {
  k -n "$NS_MONGO" exec mongodb-0 -c mongodb -- \
    mongosh --quiet -u "$MONGO_USER" -p "$MONGO_PASSWORD" --authenticationDatabase admin "$@"
}

say "verifying authentication"
[ "$(msh --eval 'db.adminCommand("ping").ok')" = "1" ] \
  || die "authenticated ping failed. If the volume pre-dates the current secret, the old password is still in effect (see mongo/mongodb.yaml)."
ok "authenticated as '$MONGO_USER'"

say "smoke-testing \$vectorSearch (throwaway collection lab_smoke.vectors)"
# Index builds are asynchronous in mongot, so poll until the index is READY and
# the query returns the expected nearest neighbour.
result=$(msh --eval '
  const d = db.getSiblingDB("lab_smoke");
  d.dropDatabase();
  d.vectors.insertMany([
    { _id: "near", v: [1.0, 0.0, 0.0] },
    { _id: "mid",  v: [0.7, 0.7, 0.0] },
    { _id: "far",  v: [0.0, 0.0, 1.0] }
  ]);
  d.vectors.createSearchIndex({
    name: "v_idx", type: "vectorSearch",
    definition: { fields: [{ type: "vector", path: "v", numDimensions: 3, similarity: "cosine" }] }
  });
  let top = "", deadline = Date.now() + 120000;
  while (Date.now() < deadline) {
    const idx = d.vectors.getSearchIndexes("v_idx")[0];
    if (idx && idx.status === "READY") {
      const r = d.vectors.aggregate([{ $vectorSearch: {
        index: "v_idx", path: "v", queryVector: [0.9, 0.1, 0.0], numCandidates: 10, limit: 1 } }]).toArray();
      if (r.length) { top = r[0]._id; break; }
    }
    sleep(2000);
  }
  d.dropDatabase();
  print(top || "TIMEOUT");
' | tail -1)

case "$result" in
  near)    ok "\$vectorSearch returned the expected nearest neighbour" ;;
  TIMEOUT) die "vector index never became queryable within 120s (is mongot running? k -n $NS_MONGO logs mongodb-0)" ;;
  *)       die "unexpected \$vectorSearch result: '$result'" ;;
esac

say "verifying host access on localhost:27017"
if (exec 3<>/dev/tcp/127.0.0.1/27017) 2>/dev/null; then   # portable (no BSD/GNU nc flags)
  ok "localhost:27017 is open"
else
  warn "localhost:27017 not reachable (check kind/cluster.yaml port mapping 30017 -> 27017)"
fi

cat <<EOF

${c_green}${c_bold}MongoDB ready${c_reset}
  in-cluster   mongodb://$MONGO_USER:****@mongodb.$NS_MONGO.svc.cluster.local:27017/?directConnection=true
  from the Mac mongodb://$MONGO_USER:****@localhost:27017/?directConnection=true
  credentials  secret mongo-credentials in '$NS_MONGO' and '$NS_FLINK'

next: scripts/06-gateway.sh
EOF
