#!/usr/bin/env bash
# Query the RAG store (MongoDB fema.policy_sections) by meaning or by id.
#
#   scripts/policy-search.sh "vacation condo, we live in Ohio"   # vector search, top 4
#   scripts/policy-search.sh --id "IAPPG-LAB 4.1"                # one section by section_id
#   scripts/policy-search.sh --list                               # all sections (no vectors)
#   scripts/policy-search.sh --embed "some text"                 # print the 768-d vector (paste into Compass)
#   COLLECTION=policy_pdf_chunks scripts/policy-search.sh "..."   # search a PDF loaded by load-pdf.sh
#
# Vector search needs the query as a 768-number vector, so the text is embedded first
# with the same model the pipeline uses (agentgateway "embed-model" -> nomic-embed-text,
# as identity rag-indexer), then $vectorSearch runs inside MongoDB. This is exactly what
# stage 2 does for every flagged claim.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

# Which collection: the lab corpus by default; a collection loaded by load-pdf.sh uses the
# index "<collection>_vec_idx".
COLL="${COLLECTION:-policy_sections}"
if [ "$COLL" = policy_sections ]; then INDEX="${INDEX:-policy_vec_idx}"; else INDEX="${INDEX:-${COLL}_vec_idx}"; fi

MONGO_USER="${MONGO_USER:-lab}"
MONGO_PASSWORD="${MONGO_PASSWORD:-labpass}"
msh() {
  k -n "$NS_MONGO" exec mongodb-0 -c mongodb -- \
    mongosh --quiet -u "$MONGO_USER" -p "$MONGO_PASSWORD" --authenticationDatabase admin --eval "$1"
}

case "${1:-}" in
  ""|-h|--help) sed -n '2,13p' "$0"; exit 0 ;;
  --list)
    msh "db.getSiblingDB('fema').getCollection('$COLL').find({}, {_id:0, section_id:1, criterion:1, page:1, title:1}).sort({section_id:1}).forEach(d => print(d.section_id.padEnd(16), (d.criterion || ('page ' + d.page)).padEnd(26), d.title))"
    exit 0 ;;
  --id)
    [ -n "${2:-}" ] || die "usage: $0 --id \"IAPPG-LAB 4.1\""
    msh "const d = db.getSiblingDB('fema').getCollection('$COLL').findOne({section_id: $(jq -Rn --arg s "$2" '$s')});
         if (!d) { print('not found'); } else {
           print('_id:        ' + d._id); print('section_id: ' + d.section_id); print('criterion:  ' + (d.criterion || '-') + (d.page ? '   page: ' + d.page + '   source: ' + d.source : ''));
           print('title:      ' + d.title); print('text:       ' + d.text);
           print('embedding:  ' + d.embedding.length + ' dims, first 5 = ' + JSON.stringify(d.embedding.slice(0,5)));
         }"
    exit 0 ;;
esac

EMBED_ONLY=0; [ "$1" = "--embed" ] && { EMBED_ONLY=1; shift; }
QUERY="${1:?text required}"; TOPK="${TOPK:-4}"
# Embed through agentgateway (localhost:3000) with the same model stage 2 uses.
VEC=$(curl -s --max-time 60 -H 'content-type: application/json' -H 'x-agent-id: rag-indexer' \
  http://localhost:3000/v1/embeddings -d "$(jq -n --arg t "$QUERY" '{model:"embed-model", input:$t}')" \
  | jq -c '.data[0].embedding')
[ -n "$VEC" ] && [ "$VEC" != null ] || die "embedding failed -- is agentgateway up? (./scripts/gateway-policy.sh status)"

[ "$EMBED_ONLY" = 1 ] && { echo "$VEC"; exit 0; }
say "vector search: \"$QUERY\"  (fema.$COLL, embedding: $(echo "$VEC" | jq length) dims)"
msh "db.getSiblingDB('fema').getCollection('$COLL').aggregate([
       { \$vectorSearch: { index: '$INDEX', path: 'embedding', queryVector: $VEC, numCandidates: 50, limit: $TOPK } },
       { \$project: { _id: 0, section_id: 1, title: 1, score: { \$meta: 'vectorSearchScore' } } }
     ]).forEach(d => print('  ' + d.score.toFixed(3) + '  ' + d.section_id.padEnd(16) + d.title))"
