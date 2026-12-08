#!/usr/bin/env bash
# Run one Flink SQL statement through the CMF REST API.
#
#   scripts/cmf-sql.sh <statement-name> <file.sql | "SQL text">
#
# Replaces any existing statement of the same name. Streaming INSERTs return once
# RUNNING; SELECT / DDL return when COMPLETED/FAILED and print result rows.
#   WAIT=<n>   poll n x 3s (default 100 -- a DEDICATED pool starts a fresh Flink
#              cluster per statement, which takes 1-2 min on a laptop)
#   KEEP=1     for SELECTs: leave the statement running instead of deleting it
set -uo pipefail
CMF="${CMF_URL:-http://localhost:8080}/cmf/api/v1/environments/${CMF_ENV:-fraud-env}/statements"
NAME=${1:?usage: $0 <statement-name> <file.sql | SQL>}
SQL=${2:?usage: $0 <statement-name> <file.sql | SQL>}
[ -f "$SQL" ] && SQL=$(grep -v '^[[:space:]]*--' "$SQL")

C=(curl -s --max-time 30 -H 'Content-Type: application/json')
"${C[@]}" -X DELETE "$CMF/$NAME" >/dev/null
# Deletion is asynchronous; wait for the name to be free.
for _ in $(seq 1 20); do
  [ "$("${C[@]}" -o /dev/null -w '%{http_code}' "$CMF/$NAME")" = 404 ] && break; sleep 2
done

BODY=$(jq -n --arg n "$NAME" --arg s "$SQL" --arg p "${CMF_POOL:-fraud-pool}" '{
  apiVersion: "cmf.confluent.io/v1", kind: "Statement", metadata: {name: $n},
  spec: {statement: $s, computePoolName: $p,
         properties: {"sql.current-catalog": "fraud-catalog", "sql.current-database": "claims-db"},
         # Set per statement: CFK 3.4 does not sync the FlinkEnvironment CR'"'"'s
         # statementDefaults into CMF, and CMF rejects streaming INSERTs without
         # checkpointing. Local-disk checkpoints suffice for a single-node lab.
         flinkConfiguration: {"execution.checkpointing.interval": "10s",
                              "state.checkpoints.dir": "file:///tmp/flink-checkpoints",
                              "table.exec.source.idle-timeout": "10 s"}}}')
# The statement's FlinkDeployment can outlive the 404 by a minute while its
# pods terminate; CMF then answers "being deleted, retry once it is gone".
for _ in $(seq 1 40); do
  R=$("${C[@]}" -X POST "$CMF" -d "$BODY")
  echo "$R" | grep -q 'being deleted' || break
  sleep 3
done
if echo "$R" | jq -e '.errors // empty' >/dev/null 2>&1; then
  echo "$NAME: REJECTED $(echo "$R" | jq -c .errors)"; exit 1
fi

is_insert=0; echo "$SQL" | grep -qiE '^[[:space:]]*(insert|execute statement set)' && is_insert=1
PH=""
for _ in $(seq 1 "${WAIT:-100}"); do
  sleep 3
  R=$("${C[@]}" "$CMF/$NAME"); PH=$(echo "$R" | jq -r .status.phase)
  case $PH in
    COMPLETED|FAILED|STOPPED) break ;;
    RUNNING) [ $is_insert = 1 ] && break
             # interactive SELECT: rows are available once results arrive
             [ "$(echo "$R" | jq '.result.results.data // [] | length')" -gt 0 ] && break ;;
  esac
done
echo "$NAME: $(echo "$R" | jq -c '{phase: .status.phase, detail: .status.detail}')"

if [ $is_insert = 0 ]; then
  # DDL/SHOW results come back inline; SELECT results come from /results.
  RES=$(echo "$R" | jq -c '.result // empty')
  [ -n "$RES" ] && [ "$(echo "$RES" | jq '.results.data // [] | length')" -gt 0 ] \
    || RES=$("${C[@]}" "$CMF/$NAME/results" 2>/dev/null)
  echo "$RES" | jq -r '.results.data // empty | .[] | .row | if length == 1 then .[0] else tojson end' 2>/dev/null \
    | head -"${ROWS:-50}"
  [ "${KEEP:-0}" = 1 ] || "${C[@]}" -X DELETE "$CMF/$NAME" >/dev/null
fi
[ "$PH" != FAILED ]
