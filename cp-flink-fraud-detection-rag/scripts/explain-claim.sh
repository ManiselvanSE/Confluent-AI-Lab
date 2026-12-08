#!/usr/bin/env bash
# Glass-box view of ONE claim: every hop, including what the jobs never print --
# the RAG query, the embedding, the MongoDB chunks retrieved, the exact LLM prompt,
# the model's raw answer and the guardrail decision.
#
#   scripts/explain-claim.sh                      # latest claim injected in a Naples spike
#   scripts/explain-claim.sh SHARED_CREDENTIALS   # latest injected claim of that scenario
#   PICK=2 scripts/explain-claim.sh INELIGIBLE_ITEMS       # the one before it (3, 4, ...)
#   PICK=random scripts/explain-claim.sh INELIGIBLE_ITEMS  # any from the last two spikes
#   scripts/explain-claim.sh --list [SCENARIO]    # injected claims of the last two spikes
#   scripts/explain-claim.sh CLM-1A2B3C4D5E       # a specific claim id
#   PAUSE=1 scripts/explain-claim.sh ...          # wait for Enter between steps (live demo)
#
# Steps 1-3 and 8 READ what the pipeline wrote to Kafka. Steps 4-7 REPLAY stages 2 and 3
# for this claim with the same inputs (same gateway aliases, identities, MongoDB index,
# prompt and model settings; scripts/claim_prompt.py mirrors the Java), so you
# see the artifacts in between. The replay makes one embedding call and one LLM call.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
require_cmd jq curl python3

GATEWAY_URL="${GATEWAY_URL:-http://localhost:3000}"
MONGO_USER="${MONGO_USER:-lab}"
MONGO_PASSWORD="${MONGO_PASSWORD:-labpass}"
PY="$LAB_ROOT/scripts/claim_prompt.py"
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT

# Injected claims from the last two spikes (~10 min: still inside topic_find's tail). A spike
# under 70 s old is skipped -- its claims have no verdict yet -- and the two before it are used.
# Spike lines look like "SPIKE in Naples at 17:23:22 UTC for 12s".
recent_injected() {
  k -n "$NS_FLINK" logs deploy/claims-generator 2>/dev/null | grep -E 'SPIKE|INJECTED' \
    | awk -v now="$(date -u +%s)" '
        /SPIKE/ { split($5, h, ":"); age = ((now % 86400) - (h[1] * 3600 + h[2] * 60 + h[3]) + 86400) % 86400
                  p2 = p1; p1 = cur; cur = ""; fresh = (age < 70); next }
        { cur = cur $0 "\n" }
        END { if (fresh) printf "%s%s", p2, p1; else printf "%s%s", p1, cur }' \
    | grep "INJECTED ${1:-}" || true
}

# Claims stage 1 actually flagged, from the recent tail of claims-flagged (one partition), as
# "claim_id<TAB>narrative" lines. Spike size is random: now and then (~1 in 25) a small spike
# fails stage 1's materiality check (>= 3x the city's average) and none of its claims go on.
# Picking only flagged claims keeps the walkthrough from stopping at step 2 (not flagged).
flagged_index() {
  kafka_tool bash -c '
    t=claims-flagged; bs=$1
    lo=$(kafka-get-offsets --bootstrap-server "$bs" --topic $t --time -2 2>/dev/null | cut -d: -f3)
    e=$(kafka-get-offsets --bootstrap-server "$bs" --topic $t 2>/dev/null | cut -d: -f3)
    s=$(( e - 600 )); [ "$s" -ge "${lo:-0}" ] || s=${lo:-0}
    [ "$e" -gt "$s" ] && kafka-console-consumer --bootstrap-server "$bs" --topic $t --partition 0 \
      --offset "$s" --max-messages $(( e - s )) --timeout-ms 5000 2>/dev/null' _ "$KAFKA_INTERNAL" \
    | { LC_ALL=C grep -a '{' || true; } | LC_ALL=C sed 's/^[^{]*//' \
    | jq -R -r 'fromjson? | select(.claim_id != null) | "\(.claim_id)\t\(.claim_narrative // "")"' || true
}
narrative_of() { awk -F'\t' -v id="$1" '$1 == id { n = $2 } END { print n }' "$WORK/flagged.tsv"; }

# PICK=random avoids repeating the narrative shown last time (the scenarios have 3-5 wordings).
LAST_FILE="${TMPDIR:-/tmp}/cp-fraud-lab-explain-last"

ARG="${1:-}"
case "$ARG" in
  --list)
    say "injected claims from the last two Naples spikes${2:+ ($2)}, newest last"
    flagged_index > "$WORK/flagged.tsv"
    n=0
    while IFS= read -r l; do
      [ -n "$l" ] || continue
      n=$((n + 1)); id=$(echo "$l" | awk '{print $3}')
      if grep -q "^$id"$'\t' "$WORK/flagged.tsv"; then
        printf '%3d  %s\n       "%s"\n' "$n" "$l" "$(narrative_of "$id" | cut -c1-100)"
      else
        printf '%3d  %s   (not flagged by stage 1: small spike)\n' "$n" "$l"
      fi
    done < <(recent_injected "${2:-}")
    echo; echo "  explain one:  PAUSE=1 $0 CLM-xxxxxxxxxx"
    exit 0 ;;
  CLM-*) ID="$ARG" ;;
  *)
    # PICK=1 (default) newest, PICK=2 the one before, ...; PICK=random any of the last two spikes.
    # Only claims stage 1 flagged are candidates (see flagged_index).
    flagged_index > "$WORK/flagged.tsv"
    cut -f1 "$WORK/flagged.tsv" > "$WORK/flagged.ids"
    all=$(recent_injected "$ARG")
    lines=(); while IFS= read -r l; do [ -n "$l" ] && lines+=("$l"); done \
      < <(printf '%s\n' "$all" | { grep -F -f "$WORK/flagged.ids" || true; })   # bash 3.2: no mapfile
    if [ "${#lines[@]}" -eq 0 ]; then
      [ -n "$all" ] && die "the recent ${ARG:-injected} claims were not flagged by stage 1 (a small spike) -- wait for the next Naples spike (every 4-5 min)"
      die "no INJECTED ${ARG:-claim} in the last two spikes yet -- wait for a Naples spike (every 4-5 min)"
    fi
    pick="${PICK:-1}"
    if [ "$pick" = random ]; then
      last=$(cat "$LAST_FILE" 2>/dev/null || true)
      fresh=()
      for l in "${lines[@]}"; do
        [ "$(narrative_of "$(echo "$l" | awk '{print $3}')")" = "$last" ] || fresh+=("$l")
      done
      [ "${#fresh[@]}" -gt 0 ] || fresh=("${lines[@]}")   # every candidate reads the same: allow it
      line="${fresh[RANDOM % ${#fresh[@]}]}"
    else
      [ "$pick" -ge 1 ] && [ "$pick" -le "${#lines[@]}" ] 2>/dev/null \
        || die "PICK=$pick: only ${#lines[@]} ${ARG:-injected} claim(s) in the last two spikes (see: $0 --list $ARG)"
      line="${lines[${#lines[@]} - pick]}"
    fi
    ID=$(echo "$line" | awk '{print $3}')
    narrative_of "$ID" > "$LAST_FILE"
    ;;
esac

step() {
  if [ "${PAUSE:-0}" = 1 ] && [ -t 0 ]; then printf '\n%s[Enter]%s ' "$c_yellow" "$c_reset"; read -r _; fi
  printf '\n%s━━ %s %s%s\n%s%s%s\n' "$c_blue$c_bold" "$1" "$2" "$c_reset" "$c_yellow" "   $3" "$c_reset"
}
indent() { sed 's/^/   /'; }
wrap() { fold -s -w "${COLS:-110}" | indent; }

say "explaining $ID"

# ---------------------------------------------------------------------------------
step "0." "Ground truth (generator log)" "kubectl -n flink logs deploy/claims-generator | grep $ID"
gt=$(k -n "$NS_FLINK" logs deploy/claims-generator 2>/dev/null | grep "$ID" | head -1 || true)
if [ -n "$gt" ]; then echo "$gt" | indent; else echo "normal traffic (only spike claims are logged with a scenario)" | indent; fi

# ---------------------------------------------------------------------------------
step "1." "Topic claims  <- Python producer, key = city, JSON Schema in Schema Registry" \
  "Kafka UI: Topics > claims > Messages, search $ID"
topic_find claims "$ID" > "$WORK/claim.json"
[ -s "$WORK/claim.json" ] || die "$ID not found in the recent tail of 'claims' (older than TAIL=${TAIL:-6000} records per partition? try TAIL=20000)"
jq 'del(.submitted_at)' "$WORK/claim.json" | indent

# ---------------------------------------------------------------------------------
step "2." "Topic claims-flagged  <- STAGE 1  Flink SQL statement detect-anomalies (ML_DETECT_ANOMALIES)" \
  "CMF UI: Statements > detect-anomalies.  Kafka UI: Topics > claims-flagged"
topic_find claims-flagged "$ID" > "$WORK/flagged.json"
if [ ! -s "$WORK/flagged.json" ]; then
  echo "not flagged: its city window was not anomalous, so the pipeline stops here (by design)" | indent
  exit 0
fi
jq -r '"city window:   \(.city), \(.window_claim_count) claims in 20 s, total $\(.window_total)",
       "ARIMA forecast: $\(.window_expected_total)   upper bound (99.9%): $\(.window_upper_bound)",
       "=> \((.window_total / .window_expected_total * 10 | floor) / 10)x the forecast: every claim of this window goes to stage 2"' \
  "$WORK/flagged.json" | indent

# ---------------------------------------------------------------------------------
step "3." "Topic claims-enriched  <- STAGE 2  FlinkApplication claims-enricher (Async I/O)" \
  "what the pipeline attached: top-4 policy chunks from MongoDB (Kafka UI: Topics > claims-enriched)"
topic_find claims-enriched "$ID" > "$WORK/enriched.json"
if [ -s "$WORK/enriched.json" ]; then
  jq -r 'if (.policy_context | length) == 0 then "no policy context (lookup failed or was blocked, see step 4)"
         else .policy_context[] | "\(.score)  \(.section_id | . + " " * (16 - length))\(.title)" end' "$WORK/enriched.json" | indent
else
  echo "not enriched yet -- retry in a few seconds; replaying from the flagged record" | indent
  jq '. + {policy_context: []}' "$WORK/flagged.json" > "$WORK/enriched.json"
fi

# ---------------------------------------------------------------------------------
step "4." "Stage 2 replayed, part 1: the RAG query and its embedding" \
  "PolicyLookup.queryText() -> agentgateway /v1/embeddings  model=embed-model  x-agent-id: claims-enricher"
python3 "$PY" query "$WORK/flagged.json" > "$WORK/query.txt"
echo "query text:" | indent; wrap < "$WORK/query.txt"
code=$(curl -s -o "$WORK/embed.json" -w '%{http_code}' --max-time 60 \
  -H 'content-type: application/json' -H 'x-agent-id: claims-enricher' "$GATEWAY_URL/v1/embeddings" \
  -d "$(jq -n --rawfile t "$WORK/query.txt" '{model:"embed-model", input:$t}')")
echo | indent
if [ "$code" != 200 ]; then
  echo "agentgateway answered HTTP $code: $(cat "$WORK/embed.json")" | indent
  [ "$code" = 422 ] && echo "=> the PII guard refused to embed it; stage 2 passes the claim on with no policy context" | indent
  VEC=""
else
  VEC=$(jq -c '.data[0].embedding' "$WORK/embed.json")
  echo "HTTP 200 from nomic-embed-text via the gateway: a $(echo "$VEC" | jq length)-dimension vector" | indent
  echo "first 6 values: $(echo "$VEC" | jq -c '.[0:6] | map(. * 10000 | round / 10000)')" | indent
fi

# ---------------------------------------------------------------------------------
step "5." "Stage 2 replayed, part 2: MongoDB \$vectorSearch (chunk retrieval)" \
  "db.fema.policy_sections.aggregate([{\$vectorSearch: {index:'policy_vec_idx', path:'embedding', queryVector:[...768], numCandidates:50, limit:4}}])"
if [ -n "$VEC" ]; then
  k -n "$NS_MONGO" exec mongodb-0 -c mongodb -- mongosh --quiet -u "$MONGO_USER" -p "$MONGO_PASSWORD" \
    --authenticationDatabase admin --eval "
    db.getSiblingDB('fema').policy_sections.aggregate([
      { \$vectorSearch: { index: 'policy_vec_idx', path: 'embedding', queryVector: $VEC, numCandidates: 50, limit: 4 } },
      { \$project: { _id: 0, section_id: 1, criterion: 1, title: 1, text: 1, score: { \$meta: 'vectorSearchScore' } } }
    ]).toArray().forEach((d, i) => { print('#' + (i + 1) + '  score ' + d.score.toFixed(3) + '   ' + d.section_id + '  ' + d.title + '   [criterion: ' + d.criterion + ']');
                           print('    ' + d.text); print(''); })" | fold -s -w "${COLS:-110}" | indent
  echo "same sections as the pipeline attached in step 3:" \
       "$(jq -r '[.policy_context[].section_id] | join(", ")' "$WORK/enriched.json")" | indent
else
  echo "skipped: no embedding (step 4)" | indent
fi

# ---------------------------------------------------------------------------------
step "6." "Stage 3 replayed, part 1: policy checks in code, then the prompt" \
  "PolicyChecks.triggered() + Verdicts.userPrompt()  -- the facts are decided by code, not by the LLM"
python3 "$PY" prompt "$WORK/enriched.json" > "$WORK/prompt.json"
jq -r '"rules result: \(.rules_result)",
       "triggered checks:", (if (.checks | length) == 0 then "  none" else .checks[] | "  [\(.tier)] \(.name): \(.detail)  (\(.section))" end)' \
  "$WORK/prompt.json" | indent
echo | indent
echo "${c_bold}SYSTEM message${c_reset} (Verdicts.SYSTEM_PROMPT):" | indent
jq -r '.request.messages[0].content' "$WORK/prompt.json" | wrap
echo | indent
echo "${c_bold}USER message${c_reset} (the claim + checks + stage 1 anomaly + the retrieved MongoDB chunks):" | indent
jq -r '.request.messages[1].content' "$WORK/prompt.json" | wrap

# ---------------------------------------------------------------------------------
step "7." "Stage 3 replayed, part 2: the LLM call through agentgateway" \
  "POST /v1/chat/completions  model=fraud-model  x-agent-id: fraud-verdict-agent  temperature=0  json_object"
t0=$(python3 -c 'import time; print(time.time())')
code=$(curl -s -o "$WORK/chat.json" -w '%{http_code}' --max-time 180 \
  -H 'content-type: application/json' -H 'x-agent-id: fraud-verdict-agent' \
  "$GATEWAY_URL/v1/chat/completions" -d "$(jq -c .request "$WORK/prompt.json")")
secs=$(python3 -c "import time; print(f'{time.time() - $t0:.1f}')")
if [ "$code" = 200 ]; then
  jq -r '"HTTP 200 in '"$secs"' s   model that answered: \(.model)   tokens in/out: \(.usage.prompt_tokens)/\(.usage.completion_tokens)"' "$WORK/chat.json" | indent
  echo "raw model answer:" | indent
  jq -r '.choices[0].message.content' "$WORK/chat.json" > "$WORK/answer.txt"
  (jq . "$WORK/answer.txt" 2>/dev/null || cat "$WORK/answer.txt") | wrap
  python3 "$PY" guardrail "$WORK/enriched.json" "$WORK/answer.txt" > "$WORK/guard.json"
  echo | indent
  jq -r '"guardrail: model said \(.model), rules say \(.rules) -> final \(.final)  (verdict_source \(.source))"' "$WORK/guard.json" | indent
else
  echo "agentgateway answered HTTP $code after $secs s: $(head -c 300 "$WORK/chat.json")" | indent
  case "$code" in
    422) echo "=> PII guard: the prompt never reached the model. The pipeline routes this claim to claims-dlq as PII_BLOCKED" | indent ;;
    403) echo "=> access revoked for fraud-verdict-agent. The pipeline routes claims to claims-dlq as POLICY_DENIED" | indent ;;
    429) echo "=> token budget for this identity is spent. claims-dlq: TOKEN_BUDGET" | indent ;;
  esac
fi

# ---------------------------------------------------------------------------------
step "8." "Topic claims-reviewed / claims-dlq  <- STAGE 3  FlinkApplication fraud-verdict-agent (Flink Agents)" \
  "what the pipeline decided, live (Kafka UI: Topics > claims-reviewed)"
topic_find claims-reviewed "$ID" > "$WORK/reviewed.json"
if [ -s "$WORK/reviewed.json" ]; then
  jq -r '"verdict:        \(.verdict)   (confidence \(.confidence), source \(.verdict_source))",
         "issues_found:   \(.issues_found)",
         "policy_basis:   \(.policy_basis)",
         "summary:        \(.summary)",
         "decided by:     \(.agent_identity)   end-to-end: \(((.decided_at - '"$(jq .submitted_at "$WORK/claim.json")"') / 1000 * 10 | floor) / 10) s after submission"' \
    "$WORK/reviewed.json" | wrap
else
  topic_find claims-dlq "$ID" > "$WORK/dlq.json"
  if [ -s "$WORK/dlq.json" ]; then
    jq -r '"NO VERDICT -> claims-dlq   reason: \(.reason)", "detail: \(.detail[0:200])"' "$WORK/dlq.json" | wrap
  else
    echo "no verdict yet (stage 3 takes a few seconds per claim; retry shortly)" | indent
  fi
fi
[ -n "$gt" ] && echo "${c_bold}expected (ground truth): ${gt##*expect=}${c_reset}" | indent
echo
