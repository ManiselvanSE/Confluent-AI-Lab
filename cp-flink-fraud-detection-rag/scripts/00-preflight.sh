#!/usr/bin/env bash
# Phase 0 -- check the laptop can actually host the lab, before anything is installed.
#
# This exists because the failure mode it prevents is the worst one in a
# workshop: the stack comes up, runs for twenty minutes, and then the Flink
# TaskManager for stage 3 gets OOM-killed mid-run. Memory is
# the binding constraint and it is invisible until it bites.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

fail=0

say "tooling"
for c in docker kind kubectl helm jq curl python3 perl; do
  if command -v "$c" >/dev/null; then ok "$c $(command -v "$c")"
  else warn "missing: $c  (brew install $c)"; fail=1; fi
done

say "docker engine"
if ! docker info >/dev/null 2>&1; then
  warn "Docker daemon is not running. Start Docker Desktop and re-run."
  exit 1
fi
arch=$(docker info --format '{{.Architecture}}')
ncpu=$(docker info --format '{{.NCPU}}')
membytes=$(docker info --format '{{.MemTotal}}')
memgb=$(( membytes / 1024 / 1024 / 1024 ))
ok "engine ${arch}, ${ncpu} CPU, ${memgb} GiB RAM available to containers"

case "$arch" in
  aarch64|arm64) ok "arm64: every pinned image has a native arm64 variant, no emulation" ;;
  x86_64)        ok "amd64" ;;
  *)             warn "unexpected architecture '$arch'" ;;
esac

say "memory profile"
# Measured: the full pipeline uses ~10.5 GiB of real memory. Kubernetes schedules
# on requests, so the profile (scripts/lib.sh) sets requests to fit the VM:
#   full  >= 18 GiB Docker   requests ~14 GiB, model qwen2.5:7b
#   lite  12-17 GiB Docker   requests ~11.3 GiB (limits unchanged), model qwen2.5:1.5b
if   [ "$memgb" -ge 18 ]; then
  ok "${memgb} GiB -> profile FULL"
elif [ "$memgb" -ge 12 ]; then
  ok "${memgb} GiB -> profile LITE (requests trimmed to measured use; default model qwen2.5:1.5b)"
  warn "  lite is tight. For headroom: Docker Desktop > Settings > Resources > Memory -> 18 GiB+"
else
  warn "${memgb} GiB is below the 12 GiB floor; the pipeline needs ~10.5 GiB of real memory."
  warn "  Docker Desktop > Settings > Resources > Memory -> 12 GiB minimum (18+ recommended)"
  fail=1
fi
host_gb=$(( $(sysctl -n hw.memsize 2>/dev/null || awk '/MemTotal/ {print $2*1024}' /proc/meminfo) / 1073741824 ))
if [ "$LLM_PROVIDER" = ollama ] && [ "$OLLAMA_MODE" = host ] && [ "$host_gb" -lt $(( memgb + 6 )) ]; then
  warn "host has ${host_gb} GB: Docker (${memgb} GiB) + the OS + the local model (~1-3 GB) may swap."
  warn "  Options: a smaller model (OLLAMA_MODEL=qwen2.5:1.5b) or a machine with more memory."
fi

say "LLM backend: $LLM_PROVIDER"
if [ "$LLM_PROVIDER" = ollama ] && [ "$OLLAMA_MODE" = host ]; then
  if ! command -v ollama >/dev/null; then
    warn "Ollama not installed:  brew install ollama && brew services start ollama"; fail=1
  elif ! curl -sf --max-time 3 http://localhost:11434/api/version >/dev/null; then
    warn "Ollama installed but not running:  brew services start ollama"; fail=1
  else
    ok "Ollama $(curl -s http://localhost:11434/api/version | jq -r .version) running"
    if curl -s http://localhost:11434/api/tags | jq -e --arg m "$OLLAMA_MODEL" '.models[] | select(.name == $m)' >/dev/null; then
      ok "model $OLLAMA_MODEL present"
    else
      warn "model $OLLAMA_MODEL not pulled yet -- 06-gateway.sh pulls it (~1-2 GB), or: ollama pull $OLLAMA_MODEL"
    fi
  fi
elif [ "$LLM_PROVIDER" = anthropic ] && [ -z "${ANTHROPIC_API_KEY:-}" ]; then
  warn "LLM_PROVIDER=anthropic but ANTHROPIC_API_KEY is not set"; fail=1
else
  ok "$LLM_PROVIDER ($OLLAMA_MODE)"
fi

if [ "$ncpu" -lt 4 ]; then warn "only ${ncpu} CPU; Flink jobs will be very slow"; fi

say "disk"
avail=$(docker run --rm "$KIND_NODE_IMAGE" df -BG --output=avail / 2>/dev/null | tail -1 | tr -dc '0-9' || echo 0)
if [ "${avail:-0}" -gt 0 ]; then
  if [ "$avail" -ge 40 ]; then ok "${avail} GiB free in the Docker VM"
  else warn "${avail} GiB free in the Docker VM; the pinned images need ~30 GiB. Run: docker system prune -a"; fi
else
  warn "could not measure Docker VM disk (node image not pulled yet) -- skipping"
fi

say "host ports"
# The lab publishes these on all interfaces (kind/cluster.yaml). Another program listening on
# 127.0.0.1 / ::1 (an SSH tunnel, another local stack) takes precedence for "localhost", so the
# lab's scripts and your browser would silently reach THAT service instead (seen: an ssh tunnel
# on 8081 answering with another Schema Registry). Docker's own listeners, and the lab's
# kubectl port-forward for the Kafka UI, are not conflicts.
if command -v lsof >/dev/null; then
  for p in 8080:block:CMF 3000:block:agentgateway 27017:block:MongoDB 30092:block:Kafka 30093:block:Kafka \
           8081:warn:"Schema Registry" 15000:warn:"agentgateway UI" 8085:warn:"Kafka UI"; do
    port=${p%%:*}; rest=${p#*:}; level=${rest%%:*}; what=${rest#*:}
    others=$({ lsof -nP -iTCP:"$port" -sTCP:LISTEN 2>/dev/null || true; } \
      | awk 'NR > 1 && $1 !~ /^(com\.docke|docker|vpnkit|kubectl)/ {print $1 " (pid " $2 ")"}' | sort -u | tr '\n' ' ')
    if [ -z "$others" ]; then ok "port $port free for $what"
    elif [ "$level" = block ]; then
      warn "port $port ($what) is taken by: $others-- the lab's scripts would reach it instead. Stop it and re-run."; fail=1
    else
      warn "port $port ($what) is taken by: $others-- localhost:$port will reach it, not the lab's $what (the lab still works)."
    fi
  done
else
  warn "lsof not found -- skipping the host port check"
fi

say "network reachability"
for host in packages.confluent.io hub.docker.com repo1.maven.org pypi.org ollama.com; do
  if curl -sf -o /dev/null --max-time 8 "https://$host" 2>/dev/null; then ok "$host"
  else warn "cannot reach $host -- use the offline image bundle (scripts/90-bundle-images.sh)"; fi
done

echo
if [ "$fail" -eq 0 ]; then
  printf '%spreflight passed%s -- next: scripts/01-cluster.sh\n' "$c_green$c_bold" "$c_reset"
else
  die "preflight found blocking problems; fix the items above and re-run"
fi
