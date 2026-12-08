#!/usr/bin/env bash
# Live view of stage 3 output -- the screen to keep up during the demo.
#
#   scripts/watch-verdicts.sh                     # new verdicts (claims-reviewed)
#   FROM_BEGINNING=1 scripts/watch-verdicts.sh
#   TOPIC=claims-dlq scripts/watch-verdicts.sh    # claims without a verdict (e.g. after revoke)
#   TOPIC=claims-flagged scripts/watch-verdicts.sh  # raw stage 1 output
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster

TOPIC="${TOPIC:-claims-reviewed}"
from=(); [ "${FROM_BEGINNING:-0}" = 1 ] && from=(--from-beginning)

say "watching $TOPIC (Ctrl-C to stop)"
# json-registry values: a 5-byte header (magic + schema id) precedes the JSON. The
# header can itself contain a newline byte (schema id 10 is "\n"), so do not cut by
# position: keep lines with JSON and drop everything before the first "{".
kafka_tool kafka-console-consumer \
    --bootstrap-server "$KAFKA_INTERNAL" --topic "$TOPIC" ${from[@]+"${from[@]}"} 2>/dev/null \
  | LC_ALL=C grep -a --line-buffered '{' | LC_ALL=C sed -u 's/^[^{]*//' \
  | case "$TOPIC" in
      claims-reviewed) jq --unbuffered -r '
          def color: {"APPROVE":"\u001b[32m","APPROVE_PARTIAL":"\u001b[36m","REQUEST_DOCS":"\u001b[33m",
                      "DENY_INELIGIBLE":"\u001b[35m","DENY_FRAUD":"\u001b[31m"}[.verdict] // "";
          "\(color)\(.verdict | . + (" " * (16 - length)))\u001b[0m \(.claim_id)  \(.city)  " +
          "\(.assistance_type)  $\(.claim_amount)  conf=\(.confidence)" +
          (if .verdict_source == "RULES_OVERRIDE" then "  [rules override]" else "" end) + "\n" +
          "    issues: \(.issues_found)\n    policy: \(.policy_basis)\n    \(.summary)\n"' ;;
      claims-dlq) jq --unbuffered -r '"\u001b[31m\(.reason)\u001b[0m \(.claim_id) \(.city) $\(.claim_amount)  \(.detail[0:140])"' ;;
      *) jq --unbuffered -c . ;;
    esac
