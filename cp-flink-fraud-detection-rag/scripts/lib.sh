#!/usr/bin/env bash
# Shared helpers. Sourced by every numbered script; not meant to be run alone.
set -euo pipefail

LAB_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Optional personal settings that survive re-runs and restarts (not shipped, gitignored),
# e.g.  OLLAMA_MODEL=qwen2.5:7b   or   LAB_PROFILE=full. Values already set in the
# environment win over local.env.
if [ -f "$LAB_ROOT/local.env" ]; then
  while IFS='=' read -r _k _v; do
    case "$_k" in ''|\#*) continue ;; esac
    _v="${_v%\"}"; _v="${_v#\"}"
    [ -z "${!_k:-}" ] && export "$_k=$_v"
  done < "$LAB_ROOT/local.env"
fi
# Remember whether the user chose a model, before versions.env fills in the default.
OLLAMA_MODEL_SET=0; [ -n "${OLLAMA_MODEL:-}" ] && OLLAMA_MODEL_SET=1
# shellcheck source=../versions.env
source "$LAB_ROOT/versions.env"

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"

# Docker Desktop's CLI is not always on PATH in non-login shells; kind needs it.
command -v docker >/dev/null 2>&1 || export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"
KCTX="kind-${KIND_CLUSTER_NAME}"

# ---- memory profile ------------------------------------------------------------
# full: Docker >= 18 GiB. lite: 12-18 GiB (e.g. a 16 GB Mac). Override: LAB_PROFILE=full|lite.
#
# The whole pipeline measured ~10.5 GiB of real use but ~14 GiB of *requests*, and
# Kubernetes schedules on requests. lite lowers requests to near measured use; limits
# and JVM heaps are unchanged, so nothing runs with less memory than in full. lite
# also defaults to a smaller local model (it shares the laptop's RAM with Docker).
if [ -z "${LAB_PROFILE:-}" ]; then
  _mem=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)
  if [ $(( ${_mem:-0} / 1073741824 )) -ge 18 ]; then LAB_PROFILE=full; else LAB_PROFILE=lite; fi
fi
if [ "$LAB_PROFILE" = lite ]; then
  KAFKA_MEM_REQ=1Gi;      KRAFT_MEM_REQ=512Mi;  SR_MEM_REQ=512Mi;      MONGO_MEM_REQ=640Mi
  OPERATOR_MEM_REQ=512Mi; CMF_MEM_REQ=768Mi;    CMF_COMPILER_MEM_REQ=512Mi
  AGENT_TM_MEM=1280m;     OLLAMA_MEM_REQ=2Gi;      DETECT_TM_MEM=1024m
  [ "$OLLAMA_MODEL_SET" = 1 ] || OLLAMA_MODEL="qwen2.5:1.5b"
else
  KAFKA_MEM_REQ=1536Mi;   KRAFT_MEM_REQ=768Mi;  SR_MEM_REQ=768Mi;      MONGO_MEM_REQ=1Gi
  OPERATOR_MEM_REQ=1Gi;   CMF_MEM_REQ=1Gi;      CMF_COMPILER_MEM_REQ=1Gi
  AGENT_TM_MEM=1536m;     OLLAMA_MEM_REQ=6Gi;      DETECT_TM_MEM=2048m
fi
export LAB_PROFILE OLLAMA_MODEL KAFKA_MEM_REQ KRAFT_MEM_REQ SR_MEM_REQ MONGO_MEM_REQ \
       OPERATOR_MEM_REQ CMF_MEM_REQ CMF_COMPILER_MEM_REQ AGENT_TM_MEM OLLAMA_MEM_REQ DETECT_TM_MEM CP_VERSION

# render <file> -- substitute ${UPPER_CASE} placeholders from the environment.
# Anything else ($(VAR) k8s env refs, "$VAR" in agentgateway config) is left alone.
render() { perl -pe 's/\$\{([A-Z_]+)\}/exists $ENV{$1} ? $ENV{$1} : $&/ge' "$1"; }

# Every kubectl in the lab is pinned to the lab's context. Without this a script
# run with a stale KUBECONFIG current-context will happily install Confluent
# Platform into whatever production cluster the attendee last logged into.
k() { kubectl --context "$KCTX" "$@"; }

c_reset=$'\033[0m'; c_bold=$'\033[1m'; c_red=$'\033[31m'
c_green=$'\033[32m'; c_yellow=$'\033[33m'; c_blue=$'\033[34m'

say()  { printf '%s==>%s %s\n' "$c_blue$c_bold" "$c_reset" "$*"; }
ok()   { printf '%s  ok%s %s\n' "$c_green" "$c_reset" "$*"; }
warn() { printf '%s  !!%s %s\n' "$c_yellow" "$c_reset" "$*" >&2; }
die()  { printf '%s ERR%s %s\n' "$c_red$c_bold" "$c_reset" "$*" >&2; exit 1; }

# wait_rollout <kind/name> <namespace> [timeout]
wait_rollout() {
  local target="$1" ns="$2" timeout="${3:-300s}"
  say "waiting for $target in $ns (timeout $timeout)"
  k -n "$ns" rollout status "$target" --timeout="$timeout"
}

# wait_pods <namespace> <label-selector> <expected-count> [timeout-seconds]
# kubectl wait fails outright if zero pods match yet, which is the normal state
# for the first few seconds after an operator accepts a CR. Poll instead.
wait_pods() {
  local ns="$1" sel="$2" want="$3" timeout="${4:-600}"
  local deadline=$(( $(date +%s) + timeout )) ready
  say "waiting for $want pod(s) matching '$sel' in $ns"
  while :; do
    # Use the pod-level Ready condition, not containerStatuses[*].ready: the
    # latter prints "true true" for multi-container pods (e.g. CMF), which a
    # whole-line match never counts.
    ready=$(k -n "$ns" get pods -l "$sel" \
      -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' 2>/dev/null \
      | grep -cx 'True' || true)
    if [ "${ready:-0}" -ge "$want" ]; then ok "$sel: $ready/$want ready"; return 0; fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      warn "timeout: $sel reached ${ready:-0}/$want"
      k -n "$ns" get pods -l "$sel" || true
      return 1
    fi
    sleep 5
  done
}

require_cmd() {
  for c in "$@"; do command -v "$c" >/dev/null || die "missing required command: $c"; done
}

require_cluster() {
  kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER_NAME" \
    || die "kind cluster '$KIND_CLUSTER_NAME' not found. Run scripts/01-cluster.sh first."
}

# Kafka CLI tools run in the kafka-tools pod (platform/kafka-tools.yaml), never inside the
# broker container: a client JVM there can push the broker past its memory limit.
KAFKA_INTERNAL="kafka.${NS_CONFLUENT}.svc.cluster.local:9071"
kafka_tool() { k -n "$NS_CONFLUENT" exec deploy/kafka-tools -- "$@"; }

# topic_find <topic> <claim_id> -- print the latest record of that claim in a topic (JSON).
# Reads only the recent tail of each partition (TAIL, default 6000 = roughly the last 12
# minutes of the busiest claims partition): reading the whole claims topic means hundreds
# of thousands of messages. One exec into kafka-tools.
# The start is clamped to the partition's earliest offset: below it (old segments deleted
# by retention) the console consumer silently jumps to the END and finds nothing.
# json-registry values: the 5-byte header may contain "\n" or NUL bytes.
topic_find() {
  kafka_tool bash -c '
    t=$1; tail=$2; bs=$3
    declare -A first
    while IFS=: read -r _ p off; do first[$p]=$off; done \
      < <(kafka-get-offsets --bootstrap-server "$bs" --topic "$t" --time -2 2>/dev/null)
    kafka-get-offsets --bootstrap-server "$bs" --topic "$t" 2>/dev/null | while IFS=: read -r _ p end; do
      start=$(( end - tail )); lo=${first[$p]:-0}; [ "$start" -ge "$lo" ] || start=$lo
      n=$(( end - start ))
      [ "$n" -gt 0 ] || continue
      kafka-console-consumer --bootstrap-server "$bs" --topic "$t" --partition "$p" \
        --offset "$start" --max-messages "$n" --timeout-ms 5000 2>/dev/null
    done' _ "$1" "${TAIL:-6000}" "$KAFKA_INTERNAL" \
    | { LC_ALL=C grep -a "\"$2\"" || true; } | LC_ALL=C sed 's/^[^{]*//' | tail -1
}

# kind_load <image> -- import a locally built image into the kind node.
kind_load() {
  say "loading $1 into kind"
  kind load docker-image "$1" --name "$KIND_CLUSTER_NAME" >/dev/null
  ok "$1 loaded"
}

# run_sql_file <prefix> <file> -- submit each ';'-terminated statement in turn.
run_sql_file() {
  local prefix="$1" file="$2" i=0 stmt
  while IFS= read -r -d $'\x1e' stmt; do
    i=$((i + 1))
    "$LAB_ROOT/scripts/cmf-sql.sh" "$prefix-$i" "$stmt" || die "statement $prefix-$i failed: ${stmt:0:120}"
  done < <(python3 -c '
import re, sys
sql = re.sub(r"--[^\n]*", "", open(sys.argv[1]).read())
for s in sql.split(";"):
    if s.strip():
        sys.stdout.write(s.strip() + "\x1e")
' "$file")
}
