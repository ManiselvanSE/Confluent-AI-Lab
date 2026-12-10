# AI-Powered Fraud Detection on Confluent Platform for Apache Flink

> **Demo project: provided as-is, for evaluation and learning only.** It is not a supported
> product and not production-ready (see [Lab vs production design](#lab-vs-production-design)).
> Confluent Platform components run in trial mode under Confluent's terms; Apache Flink Agents
> is an Apache project, not a Confluent-supported product. The FEMA policy texts are lab
> paraphrases, not official FEMA text, and all claims are synthetic.

A self-contained lab that runs on a laptop. FEMA disaster-assistance claims stream through a
three-stage pipeline on **Confluent Platform for Apache Flink** on **kind**:

1. **Detect:** `ML_DETECT_ANOMALIES` in a Flink SQL statement flags cities with anomalous claim activity.
2. **Retrieve:** MongoDB RAG over Async I/O fetches the FEMA policy sections that apply.
3. **Decide:** an LLM verdict from **Apache Flink Agents**.

It ends with the governance demo: the platform team revokes the agent's LLM access with an
**agentgateway** policy change and no code deployment.

**No API key needed.** Every model runs locally in **Ollama**, so the lab works for anyone, offline,
at no cost. All testing was done this way. Claude is an *optional, untested* alternative for
anyone with their own key; nothing in the lab requires it.

> **Status (2026-12-10, v1.4):** a clean install, from teardown through `00`–`09` and
> `scripts/verify.sh`, passed all 16 checks: ~24 minutes to a running pipeline, ~30 with
> `verify.sh` (Apple Silicon, full profile: Docker 23 GiB, `qwen2.5:7b`). All three stages,
> the revoke, the PII guard, the per-identity token budget and the token metrics; 66 of 66
> decided claims matched their expected verdict. (v1.3, 2026-11-17: 16/16 on the lite
> profile with `qwen2.5:1.5b`, 28 minutes.)
>
> **Start here:** the [Quick start](#quick-start-set-up-and-run-the-end-to-end-flow) below (set up and run the
> end-to-end flow), or the step-by-step guide [`docs/DEPLOY.md`](docs/DEPLOY.md). New to Flink or AI? Read the visual guide
> [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). Explore the vector database:
> [`docs/MONGODB-PLAYGROUND.md`](docs/MONGODB-PLAYGROUND.md); add a policy document:
> [`docs/ADD-POLICY.md`](docs/ADD-POLICY.md); upload a policy PDF: [`docs/ADD-PDF.md`](docs/ADD-PDF.md). What a production build adds:
> [Lab vs production design](#lab-vs-production-design).

---

## Quick start: set up and run the end-to-end flow

About **10 minutes of installs (once)**, **~22 minutes to deploy**, **~6 minutes to verify**. The
step-by-step version with checks and fixes for each step is [`docs/DEPLOY.md`](docs/DEPLOY.md).

> **What you need:** Docker Desktop with **18+ GiB of memory (12 GiB minimum)**, about **40 GB of
> free disk**, and about **11 GB of downloads** on the first run (container images and the local AI
> models). Tested end to end on **Apple Silicon Macs**; 16 GB Macs, Intel Macs and Linux are
> expected to work but not tested end to end ([Supported environments](#supported-environments)).
> Questions or problems: [GitHub issues](https://github.com/ManiselvanSE/Confluent-AI-Lab/issues).

### 1. Install the tools (once)

- **Docker Desktop**, with *Settings → Resources → Memory* set to **12 GiB minimum, 18+ recommended**.
- Command-line tools and the local model server (macOS, [Homebrew](https://brew.sh)):
  ```bash
  brew install kind kubectl helm jq ollama
  brew services start ollama
  ollama pull qwen2.5:7b && ollama pull qwen2.5:1.5b && ollama pull nomic-embed-text
  ```
  Linux: see [Prerequisites](#prerequisites) and [Running on a VM](#running-on-a-vm).

### 2. Get the lab

```bash
git clone https://github.com/ManiselvanSE/Confluent-AI-Lab.git
cd Confluent-AI-Lab/cp-flink-fraud-detection-rag      # every command below runs from here
```

Optional, for the better 7B model when Docker has under 18 GiB: `echo 'OLLAMA_MODEL=qwen2.5:7b' > local.env`.

### 3. Deploy (~22 minutes)

```bash
./scripts/00-preflight.sh     # checks tools, Docker memory, Ollama; picks the memory profile
./scripts/01-cluster.sh       # kind cluster + namespaces
./scripts/02-operators.sh     # cert-manager, CFK, Flink operator
./scripts/03-platform.sh      # Kafka (KRaft) + Schema Registry
./scripts/04-cmf.sh           # Confluent Manager for Apache Flink + environment + compute pool
./scripts/05-mongo.sh         # MongoDB Atlas Local (vector search)
./scripts/06-gateway.sh       # agentgateway + local models
./scripts/07-data.sh          # topics + schemas, policy corpus in MongoDB, claims generator
./scripts/08-detect.sh        # stage 1: Flink SQL anomaly detection (waits for a Naples spike)
./scripts/09-pipeline.sh      # stages 2 + 3: RAG enricher and the LLM verdict agent
```

Each script checks its own result and is safe to re-run. Details and timings: [Setup](#setup).

### 4. Verify (~6 minutes)

```bash
./scripts/verify.sh           # 16 checks; waits through one Naples spike and tries the revoke
```

It must end with `verify: all checks passed`.

### 5. Run the end-to-end flow

A burst of claims (the **Naples spike**) arrives every 4–5 minutes; verdicts follow about a
minute later. Open two terminals and three browser tabs:

| Window | Command / URL |
|---|---|
| Terminal A: ground truth | `kubectl -n flink logs -f deploy/claims-generator \| grep -E 'SPIKE\|INJECTED'` (each injected claim with its expected verdict) |
| Terminal B: live verdicts | `./scripts/watch-verdicts.sh` |
| Kafka topics and messages | `./scripts/kafka-ui.sh`, then http://localhost:8085 |
| Flink jobs | http://localhost:8080 |
| AI gateway | http://localhost:15000/ui |

Then follow the flow, stage by stage:

```bash
# Stage 1 (detect): only the anomalous city's claims reach claims-flagged (Ctrl-C to stop)
TOPIC=claims-flagged ./scripts/watch-verdicts.sh

# Stages 1-3 for ONE claim: topics, RAG query + embedding, MongoDB chunks, LLM prompt,
# raw model answer, guardrail, final verdict (Enter advances a step)
PAUSE=1 ./scripts/explain-claim.sh INELIGIBLE_ITEMS
./scripts/explain-claim.sh --list INELIGIBLE_ITEMS    # pick another: pass its CLM-... id

# The same claim across the topics, compact
./scripts/trace-claim.sh

# Claims without a verdict (e.g. an SSN in the text, blocked by the gateway's PII guard)
TOPIC=claims-dlq ./scripts/watch-verdicts.sh

# Governance: tokens per workload, then revoke the agent's LLM access live, and restore it
./scripts/token-usage.sh
./scripts/gateway-policy.sh revoke     # verdicts stop; claims go to claims-dlq as POLICY_DENIED
./scripts/gateway-policy.sh grant
```

More: [Explore the running lab](#explore-the-running-lab), the vector database in
[`docs/MONGODB-PLAYGROUND.md`](docs/MONGODB-PLAYGROUND.md), adding a policy in
[`docs/ADD-POLICY.md`](docs/ADD-POLICY.md), uploading a policy PDF in [`docs/ADD-PDF.md`](docs/ADD-PDF.md).

### 6. Reset, restart, tear down

```bash
./scripts/gateway-policy.sh grant                           # make sure access is restored
kubectl -n flink rollout restart deploy/claims-generator    # fresh spike cycle (first spike ~3.5 min later)
./scripts/99-teardown.sh                                    # delete everything
```

After a laptop restart, Docker Desktop brings the cluster back by itself in a few minutes; see
[`docs/DEPLOY.md`](docs/DEPLOY.md#after-a-laptop-restart).

---

## Supported environments

| Environment | Status |
|---|---|
| **Apple Silicon Mac + Docker Desktop** (18+ GiB to Docker) | ✅ **Tested**: clean installs, 16/16 checks |
| Mac with 16 GB RAM (lite profile, Docker 12 GiB) | 🟡 **Expected to work**: tested under a 12 GiB memory cap (peak 10.8 GiB), not on a real 16 GB Mac |
| Intel Mac / x86_64 | 🟡 **Expected to work**: multi-arch images; lab images verified under emulation; use `bundle-amd64` offline |
| Linux VM (8 vCPU, 16–24 GB, Docker Engine) | 🟡 **Best effort**: components verified separately, never run end to end. See [Running on a VM](#running-on-a-vm). |

**Run the full setup and `./scripts/verify.sh` once before relying on the lab**, so machine
problems surface early.

---

## How a claim travels

```
claims ──► STAGE 1  Flink SQL statement            ──► claims-flagged
            20 s windows per city → ML_DETECT_ANOMALIES (built-in ARIMA) → "Naples is anomalous"
            → every claim in that city window goes on
claims-flagged ──► STAGE 2  FlinkApplication (Async I/O)  ──► claims-enriched
            embed claim facts + narrative (via agentgateway) → MongoDB $vectorSearch
            → attach the FEMA policy sections that apply
claims-enriched ──► STAGE 3  FlinkApplication (Flink Agents) ──► claims-reviewed  (verdicts)
            policy checks in code → LLM via agentgateway → guardrail       └─► claims-dlq
                                                                 (revoked, PII-blocked, over budget)

agentgateway (every model call): identity allowlist · PII guard · token budget · token metrics
```

| Stage | On CP | Output |
|---|---|---|
| **1. Detect** | `flink/02-detect-anomalies.sql`: **built-in** `ML_DETECT_ANOMALIES` over per-city window totals. No model server, no code. | Claims of anomalous city windows |
| **2. Retrieve** | `PolicyLookup`: Async I/O. Embeds through the gateway (non-blocking HTTP), then MongoDB `$vectorSearch` | Claim + FEMA policy sections |
| **3. Decide** | `FraudVerdictAgent`: Flink Agents. Code checks the reference design's nine criteria; the LLM judges the narrative and explains; a guardrail keeps the verdict consistent | Verdict: `APPROVE` · `APPROVE_PARTIAL` · `REQUEST_DOCS` · `DENY_INELIGIBLE` · `DENY_FRAUD` + issues, policy basis, summary |
| **4. Govern** | agentgateway policy: one `kubectl apply` | 403s; verdicts stop and `claims-reviewed` goes quiet |

### Design decisions, each one measured

1. **`ML_DETECT_ANOMALIES` is native to CP Flink**, not Cloud-only. The reference design planned a
   hand-written z-score because "ARIMA is not feasible in streaming". On CP Flink 2.3 it
   runs in SQL.
2. **Stage 1's settings come from experiments.**
   - **Problem:** auto-ARIMA re-picked its order from past spikes and stopped flagging by the
     third spike. Every past spike also stays in the training history and inflates the band:
     it crept from $127k to $697k over 9 spikes.
   - **Fix:** a fixed AR(1), a **training history (11 windows) shorter than the spike spacing
     (4–5 min)**, spikes aligned inside one window, and a 3× materiality check.
   - **Result:** 4 of 4 fresh spikes flagged, 0 false positives across 12 cities.
   - Note: ARIMA(0,0,0) crashes the function, so AR(1) is the simplest working order.
3. **Stage 2 must be Async I/O, not the MongoDB SQL connector.** CMF's artifact store accepts
   only `s3://`/`gs://`/`abfs://`, so a connector jar would need MinIO plus compile workers.
4. **The agent is provider-neutral; the gateway decides.**
   - The agent asks agentgateway for the alias `fraud-model` (chat) or `embed-model`
     (embeddings), in the OpenAI-compatible format.
   - The gateway maps each alias to Ollama, or to Anthropic's OpenAI-compatible endpoint.
   - Flink Agents' own Anthropic connection can't use a gateway (no base URL or header
     option), so stage 3 uses a small `GatewayChatModelConnection`.
5. **Rules for facts, the LLM for language.** With all nine criteria in the prompt, a 3B
   model got 60% of verdicts right; it approved shared-bank-account claims while naming the
   problem. Now:
   - `PolicyChecks` computes the checks from the claim's fields in code.
   - The model makes the one judgement only text can give (ineligible items in the
     narrative) and writes the explanation.
   - A guardrail enforces consistency (`verdict_source = RULES_OVERRIDE`).
   - Citations (`policy_basis`) come from the checks, not the model.
   - **Result: 96% agreement** (582 of 609 live verdicts); all remaining misses are narrative
     calls.
6. **Small-model prompting needs care.** Listing passed checks ("[ok] INELIGIBLE - …") made the
   3B model deny clean claims. Only triggered checks are shown.
7. **agentgateway reloads policy in place.** The revoke is a live policy change: same pod,
   0 restarts, effective in 1–13 s (kubelet ConfigMap sync).

---

## Data model

**Claims** (`claims`): FEMA Individual Assistance claims for a fictional disaster
(`DR-9901-FL`) across 12 Florida cities. The fields cover the reference design's nine review criteria:
- money: `claim_amount`, `insurance_payout`;
- property: `is_primary_residence`, `property_use`, `damage_predates_disaster`;
- assessment and identity: `assessment_source`, `shared_bank_account_applicants`,
  `duplicate_of_claim_id`;
- `claim_narrative`.

**The Naples spike** (`data/generator.py`): every 4–5 minutes, a 12-second burst of about 30
extra claims lands in Naples. It mixes one scenario per criterion with clean claims, so a
city-level anomaly doesn't make every claim fraud:

| Scenario | Expected |
|---|---|
| shared payout account (4–9 applicants) / resubmitted claim | `DENY_FRAUD` |
| insurance already paid / vacation home / rental property / pre-existing damage | `DENY_INELIGIBLE` |
| contractor estimate only, no FEMA inspection | `REQUEST_DOCS` |
| above the $42,500 award ceiling / boats and jet skis in personal property | `APPROVE_PARTIAL` |
| clean | `APPROVE` |
| SSN typed into the narrative | blocked by the gateway → `claims-dlq` (`PII_BLOCKED`) |

Ground truth is logged by the generator (`INJECTED … expect=…`) and never put on the claim.

**Policy corpus** (`fema.policy_sections`): 15 sections covering the nine criteria, embedded
with `nomic-embed-text` (768 dims) through the gateway. **This is a lab corpus that paraphrases
FEMA IAPPG concepts; it is not FEMA text.** The $42,500 ceiling is a lab value.

### Licences

| Component | Licence / terms |
|---|---|
| `qwen2.5:7b`, `qwen2.5:1.5b`, `nomic-embed-text` (Ollama models) | Apache 2.0 |
| **`qwen2.5:3b`: do not use** | Qwen *Research* License, no commercial use. Some measurements below were taken with it before the licence check; the design results carry over. |
| Confluent Platform, CFK, CMF, CP Flink | Confluent's terms; no licence key is configured, so enterprise components run in trial mode. Check the terms and trial period for your use. |
| Apache Flink, Flink Agents, Flink Kafka connector | Apache 2.0 (Flink Agents is an Apache project, not a Confluent-supported product) |
| agentgateway | Apache 2.0 |
| `mongodb/mongodb-atlas-local` | MongoDB's terms for this local development image |
| Ollama | MIT |

Check any replacement model with `ollama show <model> --license`.

### Verdict quality

| Measure | Result |
|---|---|
| Live, **`qwen2.5:7b` (full default)**, with checks + guardrail | **42 / 42 (100%)**; the guardrail corrected 5; ~1 s per verdict; 5.7 GB loaded |
| Live, `qwen2.5:3b` (not used: research licence), with checks + guardrail | 582 / 609 (96%); the guardrail corrected 21% |
| Live, `qwen2.5:1.5b` (lite), clean install | **91 / 92 (98%)**; the guardrail corrected 2 |
| Offline sample, `qwen2.5:3b`, model only | 56 / 60 |
| Offline sample, `qwen2.5:1.5b` (lite default), model only | 48 / 60; the guardrail corrects contradictions |

---

## Governance features (agentgateway)

| Feature | In the lab | Verified |
|---|---|---|
| Credential injection | The agent holds no key. The gateway adds any provider key from a Secret. | ✅ |
| Identity allowlist | Allowed: `fraud-verdict-agent`, `claims-enricher`, `rag-indexer`; anything else gets 403 | ✅ |
| **Kill switch** | `scripts/gateway-policy.sh revoke`: the agent gets 403, retrieval keeps working, claims go to `claims-dlq` | ✅ 1–13 s, 0 restarts |
| PII prompt guard | SSN or credit card in a prompt → 422, `PII_BLOCKED`; SSN, card or email in a reply → masked | ✅ |
| Token budget | Per identity, 2M tokens/hour (reference design: 200k), over budget → 429 → `TOKEN_BUDGET` | ✅ on the real image with a tiny budget |
| Token metrics | `agentgateway_gen_ai_client_token_usage{agent_identity=…}`; view with `scripts/token-usage.sh` | ✅ |

**Ownership:** agentgateway runs in its own namespace, `agentgateway-system`, apart from the
Flink jobs (`flink`) and MongoDB (`mongodb`). That's what makes the kill switch the platform
team's. Grant the application team edit rights in `flink` only, e.g. a RoleBinding to the
built-in `edit` ClusterRole in that namespace, so it can't modify the policy that governs its
own agent. (The lab runs as cluster-admin, so this RBAC split is documented, not enforced.)

**Identity caveat:** the identity is the `x-agent-id` header the workload sends. Any pod in
the namespace could fake it. The reference design's cryptographic identity (Istio Ambient + SPIFFE) is the
open item; see [Lab vs production design](#lab-vs-production-design).

---

## Prerequisites

| Requirement | Value | Notes |
|---|---|---|
| Machine | macOS (Apple Silicon or Intel) or Linux | Verified on Apple Silicon |
| Docker Desktop memory | **12 GiB minimum, 18+ recommended** | Selects the memory profile |
| Ollama | `brew install ollama && brew services start ollama` | Uses the GPU on Apple Silicon and no Docker memory. Models: chat ~1–2 GB, embeddings 274 MB. |
| Disk | ~40 GiB free in the Docker VM | |
| Tools | `kind`, `kubectl`, `helm`, `jq`, `python3` | No JDK or Maven needed: Java builds run inside Docker |

### Memory profiles

The whole pipeline uses ~11.7 GiB of real memory. Kubernetes schedules on requests.

| Profile | Docker memory | Requests | Default chat model |
|---|---|---|---|
| **full** | ≥ 18 GiB | ~14 GiB | `qwen2.5:7b` |
| **lite** | 12–17 GiB | ~11.3 GiB (73% of a 15.6 GiB VM) | `qwen2.5:1.5b` |

The profile is detected automatically. Override with `LAB_PROFILE=full|lite` and
`OLLAMA_MODEL=…`. Lite lowers requests only; limits and heaps are unchanged, except the stage 1
TaskManager: 2 GiB on full (537 MB task heap), 1 GiB on lite (`DETECT_TM_MEM` in `scripts/lib.sh`). On a 16 GB Mac,
lite is tight, so close other memory-heavy apps. While the pipeline runs, ad-hoc SQL
statements may sit `PENDING` for lack of memory; use `scripts/watch-verdicts.sh` instead.

---

## Running on a VM

On a Linux VM the lab uses **plain Docker Engine** (no Docker Desktop) and runs **Ollama as a pod
in the cluster** (`OLLAMA_MODE=cluster`, the Linux default). Docker Engine doesn't provide
`host.docker.internal` inside kind, and most VMs have no GPU.

| | **Minimum** (lite, `qwen2.5:1.5b`) | **Recommended** | Basis |
|---|---|---|---|
| vCPU | **8** | 8–12 | Kubernetes requests ~6.2 cores + the Ollama pod (1); otherwise pods sit `Pending` |
| RAM | **16 GB** (tight) | **24 GB** | Cluster ~10.5 GiB real (measured; peak 10.8 under a 12 GiB cap) + Ollama 1.7 GiB + OS; requests ~13.8 GiB with the Ollama pod |
| Disk | **50 GB** | 80 GB | ~17 GB of images in the node, ~6 GB models, build cache, Kafka/Mongo volumes |
| GPU | none | optional | `qwen2.5:1.5b` on CPU: **7.8 s per verdict** (measured), fine for the Naples spike cadence |
| OS / arch | Linux x86_64 or arm64 | Ubuntu 22.04/24.04 | Use the matching offline bundle (`bundle-amd64` for x86_64) |

- **Use `qwen2.5:1.5b` on CPU-only VMs.** `qwen2.5:7b` needs ~6 GiB more RAM (request 6 GiB,
  RAM ≥ 32 GB). On CPU it's several times slower than 1.5B (not measured), so a spike's ~30
  verdicts can fall behind the next spike. Use 7B with a GPU, or Claude.
- The VM's **kernel** must be outside 6.19–7.0.13 only if you switch to the MongoDB operator
  path (`mongo/mongodb-community.yaml`). The default Atlas Local image isn't affected.
- Tools: Docker Engine, `kind`, `kubectl`, `helm`, `jq`, `python3`, `curl`. The scripts are bash and
  avoid macOS-only commands.
- **Not yet tested end to end on a Linux VM.** The pieces are verified on Docker Desktop
  (in-cluster Ollama, amd64 images under emulation, the 12 GiB memory cap); a full run on a
  Linux VM is the remaining check.

## Setup

```bash
./scripts/00-preflight.sh     # verify the laptop; shows the memory profile
./scripts/01-cluster.sh       # kind cluster + namespaces
./scripts/91-load-images.sh   # OPTIONAL: offline bundle (images + Ollama models)
./scripts/02-operators.sh     # cert-manager, CFK, Flink operator
./scripts/03-platform.sh      # Kafka (KRaft) + Schema Registry
./scripts/04-cmf.sh           # CMF + environment + compute pool
./scripts/05-mongo.sh         # MongoDB Atlas Local + $vectorSearch smoke test
./scripts/06-gateway.sh       # Ollama models + agentgateway + checks + revoke rehearsal
./scripts/07-data.sh          # SQL catalog, 5 topics, FEMA policy corpus, claims generator
./scripts/08-detect.sh        # stage 1 statement; waits for the first Naples spike (~8 min)
./scripts/09-pipeline.sh      # stages 2 + 3 as FlinkApplications
```

Then check everything end to end: `./scripts/verify.sh` (16 checks; waits through one Naples
spike and exercises the revoke).

**Measured clean install** (v1.3, 2026-11-17, Apple Silicon, 7B model via local.env, images pulled over the
network, no offline bundle):

| Step | Time | Step | Time |
|---|---|---|---|
| 00 preflight + 01 cluster | 32 s | 06 gateway | 20 s |
| 02 operators | 69 s | 07 data | 106 s |
| 03 platform | 193 s | 08 detect (learns live traffic, flags the 2nd spike) | 480 s |
| 04 CMF | 97 s | 09 pipeline (builds 2 images, waits for a spike) | 299 s |
| 05 MongoDB | 60 s | verify | 346 s |

**About 22 minutes to a running pipeline, 28 minutes including `verify.sh`** (v1.3). A first-ever run
on a new machine adds Maven dependency downloads in `09` and the Ollama model pulls.

Every script is idempotent. Run `06` before `07`, because the policy corpus is embedded
through the gateway. Re-running `06` while claims are flowing sends the claims decided during
its revoke rehearsal to `claims-dlq`; use `REHEARSE=0` to skip the rehearsal. Tear down with
`./scripts/99-teardown.sh`.

Helpers:

```bash
./scripts/watch-verdicts.sh                     # live verdicts (the demo screen)
TOPIC=claims-dlq ./scripts/watch-verdicts.sh    # undecided claims: POLICY_DENIED, PII_BLOCKED, ...
./scripts/gateway-policy.sh revoke|grant|status # the kill switch
./scripts/token-usage.sh                        # tokens per identity
./scripts/cmf-sql.sh <name> "<SQL>"             # any Flink SQL through CMF
```

Choosing the LLM (re-running `06` swaps the backend; the Flink jobs are untouched):

```bash
./scripts/06-gateway.sh                                               # local Ollama (default)
OLLAMA_MODEL=qwen2.5:1.5b ./scripts/06-gateway.sh                     # smaller local model
OLLAMA_MODE=cluster ./scripts/06-gateway.sh                           # Ollama as a pod (Linux / shared clusters)
LLM_PROVIDER=anthropic ANTHROPIC_API_KEY=... ./scripts/06-gateway.sh  # OPTIONAL: Claude for verdicts (untested; needs your key)
```

Embeddings always stay on the local model, because Anthropic has no embeddings API.

### Endpoints

| Service | From the laptop | In-cluster |
|---|---|---|
| CMF REST + web UI | `http://localhost:8080` | `cmf-service.confluent.svc.cluster.local:80` |
| Schema Registry | `http://localhost:8081` | `schemaregistry.confluent.svc.cluster.local:8081` |
| Kafka | `localhost:30092` | `kafka.confluent.svc.cluster.local:9071` |
| agentgateway (models) | `http://localhost:3000/v1/...` | `agentgateway.agentgateway-system.svc.cluster.local:3000` |
| agentgateway (admin/UI) | `http://localhost:15000/ui` | — |
| MongoDB | `localhost:27017` | `mongodb.mongodb.svc.cluster.local:27017` |
| Kafka UI (optional: `./scripts/kafka-ui.sh`) | `http://localhost:8085` | `kafka-ui.confluent.svc.cluster.local:8080` |
| MongoDB in Compass | `mongodb://lab:labpass@127.0.0.1:27017/?directConnection=true&authSource=admin` | — |
| Ollama (host mode) | `http://localhost:11434` | `host.docker.internal:11434` |

---

## Explore the running lab

Once `./scripts/verify.sh` passes, a Naples spike arrives every 4–5 minutes (watch for it with
`kubectl -n flink logs -f deploy/claims-generator | grep -E 'SPIKE|INJECTED'`; each injected
claim is logged with its expected verdict). Then:

| To see | Run |
|---|---|
| **One claim, every hop**: the claim on each Kafka topic, the RAG query and embedding, the MongoDB chunks retrieved, the exact LLM prompt, the model's raw answer, the guardrail and the final verdict | `PAUSE=1 ./scripts/explain-claim.sh INELIGIBLE_ITEMS` (Enter advances a step). Other scenarios: `SHARED_CREDENTIALS`, `NOT_PRIMARY_RESIDENCE`, `PII_IN_NARRATIVE`, `NO_INSPECTION`, `OVER_CEILING`, … · candidates: `./scripts/explain-claim.sh --list INELIGIBLE_ITEMS` · a different one: `PICK=random …` or pass a `CLM-…` id |
| The same claim across the topics, compact | `./scripts/trace-claim.sh` |
| Live verdicts, colour-coded | `./scripts/watch-verdicts.sh` · claims without a verdict: `TOPIC=claims-dlq ./scripts/watch-verdicts.sh` |
| Semantic search over the policy corpus | `./scripts/policy-search.sh "beach condo, we live in Ohio"` · `--list` · `--id "IAPPG-LAB 7.1"` · more in [`docs/MONGODB-PLAYGROUND.md`](docs/MONGODB-PLAYGROUND.md) |
| Kafka topics, messages, schemas, consumer lag | `./scripts/kafka-ui.sh`, then http://localhost:8085 |
| Flink statement and applications | http://localhost:8080 (CMF) |
| LLM tokens per workload identity | `./scripts/token-usage.sh` |
| **Governance: revoke the agent's LLM access live**, no restart | `./scripts/gateway-policy.sh revoke` → verdicts stop, claims go to `claims-dlq` as `POLICY_DENIED` → `./scripts/gateway-policy.sh grant` |

`explain-claim.sh` reads what the pipeline wrote to Kafka and replays the RAG and LLM steps for
that one claim with the same inputs, because the jobs don't log prompts.

---

## Offline install (image bundle)

To install without network access (e.g. several laptops), build a bundle once, on good network:

```bash
ollama pull qwen2.5:7b && ollama pull qwen2.5:1.5b && ollama pull nomic-embed-text
./scripts/90-bundle-images.sh                                                        # this machine's arch
BUNDLE_PLATFORM=linux/amd64 BUNDLE_DIR=bundle-amd64 ./scripts/90-bundle-images.sh    # Intel machines
```

Measured: arm64 bundle 14 GB, amd64 19 GB (17 image archives each, plus ~6 GB of Ollama models).
The bundle holds every pulled image, the three lab-built images (cross-built for the target
platform; Maven runs natively) and the Ollama models (chat models and `nomic-embed-text`). Each machine then runs `91-load-images.sh` after `01`, and
`SKIP_BUILD=1` for `07` and `09`.

**Where to run it:** one laptop (24 GB+ recommended; 16 GB works with the lite profile), or a
shared cluster with `OLLAMA_MODE=cluster` or Claude.

---

## What has been tested

| Test | Result |
|---|---|
| Clean install, teardown → `00`–`09` → `verify.sh` (lite profile, `qwen2.5:1.5b`) | ✅ 16/16 checks: 24 min (v1.0), 25 min (v1.1, own namespaces), 24 min (v1.2, kafka-tools pod), 28 min (v1.3, restart-safe) |
| Clean install, teardown → `00`–`09` → `verify.sh` (full profile, `qwen2.5:7b`, v1.4) | ✅ 16/16 checks, ~30 min (2026-12-10); found and fixed a host-port conflict (an SSH tunnel on 8081) that `00-preflight.sh` now detects |
| **16 GB laptop simulation**: kind node capped at 12 GiB real memory, `verify.sh` under the cap | ✅ 16/16; peak 10.8 GiB; 0 OOM kills, 0 restarts |
| In-cluster Ollama (`OLLAMA_MODE=cluster`) | ✅ models pulled in-cluster in ~3 min; all gateway checks; 7.8 s per verdict-sized call on CPU (vs ~1 s on the Mac GPU); pod 1.7 GiB |
| Offline bundles (`90-bundle-images.sh`) | ✅ arm64 14 GB, amd64 19 GB (incl. ~6 GB of Apache-2.0 models), 17 image archives each, nothing missing vs the running cluster |
| Bundle import (`91-load-images.sh`) | ✅ arm64 bundle into kind in 51 s |
| Intel (amd64) lab images under emulation | ✅ Python imports, Java 17 starts, jars present, lab classes load |
| On-prem MongoDB operator (`mongo/mongodb-community.yaml`) on Ubuntu kernel 6.8 (separate VM) | ✅ Community 8.3 + MongoDBSearch Running; TLS `$vectorSearch` correct |
| `qwen2.5:7b` as the full-profile model | ✅ `verify.sh` 16/16; 42/42 verdicts correct |
| **Laptop restart** (Docker Desktop restarted) | ✅ cluster back in ~30 s, Flink jobs in ~50 s, no replay of old claims, vector index kept, `verify.sh` 16/16 |
| End-to-end latency, claim submitted → verdict (`qwen2.5:1.5b`, 68 spike claims) | p50 33 s, p95 50 s (mostly the 20 s window by design) |
| Claude (`LLM_PROVIDER=anthropic`), **optional, not needed for the lab** | ⚠️ untested end to end; routing verified up to Anthropic's authentication (dummy key) |
| A real 16 GB Mac / a real Intel machine | ⚠️ simulated and emulated as above; not on that hardware |

---

## Lab vs production design

| Production design | Lab | Why |
|---|---|---|
| One Flink job with three stages | Three jobs (SQL statement + 2 FlinkApplications) joined by Kafka | Session goal: a statement for stage 1, Async I/O for stage 2 |
| z-score over 6-hour windows, in code | `ML_DETECT_ANOMALIES` (AR(1)) over 20-second windows, in SQL | Built-in; demo-speed windows |
| Python agent; Claude + OpenAI embeddings | Java Flink Agents; Ollama (`qwen2.5`, `nomic-embed-text`); Claude optional | No key needed for attendees; the Java connection gap is solved |
| Real IAPPG vectors in MongoDB Atlas (cloud) | 15 lab-written policy sections in **self-hosted** MongoDB in the cluster | Source corpus unavailable; on-prem by design (see [MongoDB](#mongodb-on-prem)) |
| Verdict = model output | Checks in code + model + guardrail; citations from the checks | Measured: 60% → 96% with a 3B model |
| **Istio Ambient + ztunnel SPIFFE identity** | **Not built:** `x-agent-id` header identity | Open item, the biggest gap |
| Gateway as an Istio waypoint (Gateway API, `EnterpriseAgentgatewayPolicy`), ArgoCD sync | Standalone agentgateway + ConfigMap in its own namespace (`agentgateway-system`), `kubectl apply` | Same policy effect, much simpler |
| Keycloak OAUTHBEARER + role bindings | PLAINTEXT, no RBAC | Laptop lab |
| MinIO checkpoints | Pod-local checkpoints | Laptop lab |
| Avro | JSON Schema | Minor |
| `env` shows `proxy-injected` | No key variable at all | Stricter |
| Token budget 200k/hour | 2M/hour | Local-model prompts; one-line change |

---

## MongoDB: on-prem

MongoDB runs **inside the cluster**; nothing goes to MongoDB Atlas (cloud). The image is
`mongodb/mongodb-atlas-local`, MongoDB's single-container build of `mongod` + `mongot`
(the search engine behind `$vectorSearch`), deployed as a StatefulSet (`mongo/mongodb.yaml`).

The production-shaped choice for a platform team is **MongoDB Community managed by the MongoDB
Controllers for Kubernetes operator**, with TLS, SCRAM users and MongoDB Search as its own
service. It's in `mongo/mongodb-community.yaml`, **verified end to end on a compatible kernel**
(Ubuntu 6.8 VM: Community 8.3 + MongoDBSearch Running, TLS `$vectorSearch` correct, ~680 MiB in
total). **It's not the lab default, because it can't run on current Docker Desktop.** Tested 2026-11-17: every MongoDB 8.x
release (8.0.38, 8.3.4, 8.3.17) refuses to start on Linux kernels 6.19.0–7.0.13 because of a
memory-allocator crash bug ([SERVER-121912](https://jira.mongodb.org/browse/SERVER-121912)), and
Docker Desktop's VM runs kernel 7.0.12. Typical on-prem node kernels (RHEL 9: 5.14, Ubuntu
24.04: 6.8) and kernels ≥ 7.0.14 are fine. Switch the lab over once Docker Desktop's kernel
leaves that range.

The lab's Atlas Local 8.0.12 predates MongoDB's kernel check. It has run stably in all our
testing (hours of claims plus pod restarts), but MongoDB considers 8.x on these kernels
crash-prone. If `mongodb-0` crash-loops with a TCMalloc error, that bug is the likely cause.

---

## Pinned versions

Every version is in [`versions.env`](versions.env), verified against the
[CMF 2.5 interoperability matrix](https://docs.confluent.io/cp-flink/current/installation/versions-interoperability.html).

| Component | Version |
|---|---|
| Kubernetes (kind node) | `v1.36.4` |
| Confluent Platform / CFK / CMF | `8.4.1` / `3.4.0` / `2.5.0` |
| Flink Kubernetes Operator / Apache Flink | `1.16.1-cp1` / `2.3` |
| Flink Agents | `0.4.0` (Java API, `flink-2.3` dist) |
| Flink Kafka connector / MongoDB Java driver | `5.0.0-2.2` / `5.14.0` |
| MongoDB Atlas Local | `8.0.12` |
| agentgateway | `v1.7.0` |
| Ollama / models | `0.40.16` / `qwen2.5:7b`, `qwen2.5:1.5b`, `nomic-embed-text` (all Apache 2.0) |
| Claude (optional, untested) | `claude-haiku-5-5` |

---

## Security posture

Single broker, PLAINTEXT, no MDS/LDAP/RBAC: the governance story is told at the gateway.
**Do not expose this cluster beyond localhost.**

---

## Repository layout

```
versions.env                single source of truth for versions + LLM settings
kind/cluster.yaml           kind topology and host port mappings
platform/                   CP core, CMF values/resources/catalog, node ports
gateway/                    (namespace agentgateway-system)
  agentgateway.yaml         proxy + GRANTED policy: aliases, allowlist, PII guard, token budget, metrics
  policy-revoked.yaml       the REVOKED policy: the kill switch
llm/ollama.yaml             in-cluster Ollama (OLLAMA_MODE=cluster only)
mongo/mongodb.yaml          MongoDB Atlas Local (keyfile persisted across restarts)
data/
  model.py, policies.py     FEMA data model; the policy corpus
  generator.py              claims stream + the Naples spike
  seed_policies.py          embeds the corpus via the gateway; builds the vector index
flink/
  01-tables.sql             claims, claims-flagged, claims-enriched, claims-reviewed, claims-dlq
  02-detect-anomalies.sql   STAGE 1
agent/                      STAGES 2 + 3 (one Maven project, two images)
  src/.../enrich/           ClaimsEnricherJob, PolicyLookup (Async I/O RAG)
  src/.../verdict/          FraudVerdictJob, FraudVerdictAgent, PolicyChecks, Verdicts,
                            GatewayChatModel{Setup,Connection}
  apps/*.json               CMF FlinkApplication specs
scripts/                    00..09 setup, helpers, 90/91 offline bundle, 99 teardown; lib.sh profiles
docs/DEPLOY.md              step-by-step deployment guide
docs/ARCHITECTURE.md        visual guide for newcomers (Mermaid diagrams)
docs/MONGODB-PLAYGROUND.md  hands-on: Compass, mongosh, vector search, add your own policy
docs/ADD-POLICY.md          how the policy corpus is loaded, and how to add a policy document
docs/ADD-PDF.md             upload a policy PDF as vector-searchable chunks (scripts/load-pdf.sh)
corpus/                     sample policy PDF for docs/ADD-PDF.md
```
