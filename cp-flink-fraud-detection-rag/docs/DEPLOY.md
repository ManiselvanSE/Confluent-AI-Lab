# Deploy the lab: step-by-step guide

Follow the steps in order. Each step tells you **what it does**, **how long it takes**, **what
success looks like**, and **what to do if it fails**.

> The full setup takes about **30 minutes** on a fast connection (images and AI models are
> downloaded the first time). If a step fails and the [troubleshooting](#troubleshooting) table
> doesn't help, [open an issue](https://github.com/ManiselvanSE/Confluent-AI-Lab/issues) with the output of the failing step and of
> `./scripts/verify.sh`.

What you'll build, on your own laptop: a Kubernetes cluster (kind) running Confluent Platform
(Kafka, Schema Registry, Flink) and a three-stage AI fraud-detection pipeline, with AI models
running locally (Ollama). **No cloud account and no API key are needed.**

---

## Step 0: Check your machine

| Requirement | Minimum | Recommended |
|---|---|---|
| Computer | Mac (Apple Silicon or Intel) or Linux | Apple Silicon Mac |
| RAM | 16 GB | **32 GB or more** |
| Free disk | 50 GB | 80 GB |
| CPU cores | 8 | 10+ |
| Network | Internet for the first setup (or the offline bundle, Step 3) | |

**16 GB laptops:** the lab runs in a reduced "lite" mode with a smaller AI model. It works but
is tight. Close other apps (browsers, video calls) while you work.

---

## Step 1: Install the tools (~10 min, once)

### 1.1 Docker Desktop
Download and install from <https://www.docker.com/products/docker-desktop/>, then start it.

**Give Docker enough memory. This is the most common cause of failure:**
*Docker Desktop → Settings → Resources → Memory*

| Your laptop RAM | Set Docker memory to |
|---|---|
| 16 GB | **12 GB** |
| 24 GB | 16–18 GB |
| 32 GB+ | **20–24 GB** |

Click **Apply & Restart**. Also turn on *Settings → General → Start Docker Desktop when you sign
in*, so the lab comes back after a reboot.

### 1.2 Command-line tools and the AI model server

macOS (with [Homebrew](https://brew.sh)):
```bash
brew install kind kubectl helm jq ollama
brew services start ollama          # Ollama runs in the background and starts at login
```

Linux (Ubuntu): install Docker Engine, then `kind`, `kubectl`, `helm`, `jq`, `curl`, `python3`
from their official instructions, and Ollama with `curl -fsSL https://ollama.com/install.sh | sh`.
On Linux the lab runs Ollama inside the cluster automatically.

### 1.3 Pre-download the AI models (recommended, ~5 GB)
```bash
ollama pull qwen2.5:7b          # verdict model (32 GB laptops); on 16 GB laptops use qwen2.5:1.5b
ollama pull qwen2.5:1.5b        # smaller model (used automatically on 16 GB laptops)
ollama pull nomic-embed-text    # embedding model for the search step
```

✅ **Check:** `ollama list` shows the models; `docker info` works without errors.

---

## Step 2: Get the lab

```bash
git clone https://github.com/ManiselvanSE/Confluent-AI-Lab.git
cd Confluent-AI-Lab/cp-flink-fraud-detection-rag
```

**Every command from here on runs in this folder** (the one containing `scripts/` and
`README.md`).

---

## Step 3 (optional): Offline bundle for slow networks

If you have an offline bundle (built once on a well-connected machine with
`./scripts/90-bundle-images.sh`, see [Offline install](../README.md#offline-install-image-bundle);
`bundle/` for Apple Silicon, `bundle-amd64/` for Intel/x86), copy it into the lab folder as `bundle/`. You'll load it in Step 5. It replaces
~6 GB of image downloads and includes the AI models. Skip this step if you have good internet.

---

## Step 4: Preflight check (~5 s)

```bash
./scripts/00-preflight.sh
```
**What it does:** checks the tools, Docker's memory (and picks the **full** or **lite**
profile), Ollama and its models, disk space and network.

✅ **Success:** ends with `preflight passed -- next: scripts/01-cluster.sh`

❌ **If it fails:** read the `!!` lines; they say exactly what to fix (usually Docker memory or
Ollama not running: `brew services start ollama`).

**Optional, for a better AI model on 24–32 GB laptops whose Docker memory is under 18 GB:**
```bash
echo 'OLLAMA_MODEL=qwen2.5:7b' > local.env       # every script reads this file
```

---

## Step 5: Create the Kubernetes cluster (~30 s)

```bash
./scripts/01-cluster.sh
```
**What it does:** creates a one-node Kubernetes cluster named `cp-fraud-lab` inside Docker
(kind), plus four namespaces: `confluent`, `flink`, `agentgateway-system`, `mongodb`.

✅ **Success:** `cluster ready -- next: scripts/02-operators.sh`

**Only if you have the offline bundle (Step 3), run this now:**
```bash
./scripts/91-load-images.sh      # loads images into the cluster and models into Ollama
```

---

## Step 6: Install the operators (~1–2 min)

```bash
./scripts/02-operators.sh
```
**What it does:** installs cert-manager, Confluent for Kubernetes and the Flink Kubernetes
Operator: the programs that create and look after Kafka and Flink.

✅ **Success:** `operators ready -- next: scripts/03-platform.sh`

---

## Step 7: Start Kafka and Schema Registry (~3 min)

```bash
./scripts/03-platform.sh
```
**What it does:** starts Kafka (with its KRaft controller), Schema Registry, and a small
`kafka-tools` pod for Kafka commands. The first run downloads the Confluent images.

✅ **Success:** `platform ready`

❌ **If it times out:** usually a slow image download. Run the same command again; every
script is safe to re-run.

---

## Step 8: Start the Flink manager (~1.5 min)

```bash
./scripts/04-cmf.sh
```
**What it does:** installs Confluent Manager for Apache Flink (CMF), which runs the Flink jobs,
and creates the Flink environment and compute pool.

✅ **Success:** `CMF ready`. The Flink UI is now at **http://localhost:8080**.

---

## Step 9: Start MongoDB (~1 min)

```bash
./scripts/05-mongo.sh
```
**What it does:** starts MongoDB, which stores the FEMA policy text the pipeline searches by
meaning, and tests that vector search works.

✅ **Success:** `MongoDB ready` (after `$vectorSearch returned the expected nearest neighbour`)

---

## Step 10: Connect the AI models (~20 s, plus model download if skipped in 1.3)

```bash
./scripts/06-gateway.sh
```
**What it does:** starts **agentgateway**, the only door between the pipeline and the AI models.
It checks that an allowed caller gets an answer and an unknown caller is refused, then
rehearses the "kill switch" (revoke and restore).

✅ **Success:** `agentgateway ready  backend: ollama / qwen2.5:…`

❌ **`Ollama is not running`:** `brew services start ollama`, then re-run.

---

## Step 11: Create the topics, policy data and claims stream (~2 min)

```bash
./scripts/07-data.sh
```
**What it does:** creates the five Kafka topics, loads 15 FEMA policy sections into MongoDB
(turning each into a vector through the gateway), and starts the claims generator, about 6
claims per second.

✅ **Success:** `data ready`

---

## Step 12: Start stage 1, anomaly detection (~8 min, mostly waiting)

```bash
./scripts/08-detect.sh
```
**What it does:** starts the Flink SQL job that learns each city's normal claim volume and flags
unusual cities. It then **waits** until the first "Naples spike" is flagged. Stage 1 first
learns from live traffic, so the first flag usually comes with the **second** spike, about
8 minutes in. **This wait is normal.** Don't interrupt it.

✅ **Success:** `stage 1 running`

---

## Step 13: Start stages 2 and 3, retrieval and AI verdicts (~5 min)

```bash
./scripts/09-pipeline.sh
```
**What it does:** builds and starts the two Java Flink applications: the policy-search stage and
the AI agent that writes verdicts. The first run compiles Java inside Docker (extra
downloads), then waits for real records from each stage.

✅ **Success:** `pipeline running`

❌ **`no new records … in 7 min`:** if your laptop slept during setup, restart the claims
generator (`kubectl -n flink rollout restart deploy/claims-generator`) and re-run this step.

---

## Step 14: Verify everything (~6 min)

```bash
./scripts/verify.sh
```
**What it does:** 16 automatic checks covering every stage, the AI verdicts, the PII guard, the
token metrics and the kill switch. It waits through one Naples spike.

✅ **Success:** `verify: all checks passed` → **the lab is ready to explore.** 🎉

❌ **Any `FAIL`:** see the troubleshooting table below, re-run the matching step, then re-run
`verify.sh`. Still failing? [Open an issue](https://github.com/ManiselvanSE/Confluent-AI-Lab/issues) with the output.

---

## Step 15: Try it (2 min)

```bash
./scripts/trace-claim.sh          # follow one claim through every stage
./scripts/watch-verdicts.sh       # watch AI verdicts live (Ctrl-C to stop)
```

Web pages:

| URL | What |
|---|---|
| http://localhost:8080 | Flink jobs (CMF) |
| http://localhost:15000/ui | AI gateway |
| http://localhost:8085 | Kafka dashboard. Start it first: `./scripts/kafka-ui.sh` |

What to try next, command by command: [Explore the running lab](../README.md#explore-the-running-lab)
in the README.

---

## After a laptop restart

Nothing to reinstall. With Docker Desktop set to start at login, the cluster restarts by itself
(about 1 minute). Then check:
```bash
kubectl get pods -A                       # all Running
kubectl -n flink get flinkdeployment      # 3 jobs RUNNING
./scripts/gateway-policy.sh status        # HTTP 200
```
If the cluster isn't up: `docker start cp-fraud-lab-control-plane`. If you use the Kafka
dashboard, run `./scripts/kafka-ui.sh` again.

## Pause, stop or remove

| Goal | Command |
|---|---|
| Pause the lab (free memory) | `docker stop cp-fraud-lab-control-plane` → resume: `docker start cp-fraud-lab-control-plane` |
| Stop the AI models | `brew services stop ollama` |
| Remove the lab completely | `./scripts/99-teardown.sh` |

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| A step fails part-way | Re-run the same step: every script is safe to re-run |
| `OOMKilled` pods, or steps time out | Give Docker more memory (Step 1.1), close other apps |
| Preflight says `lite` profile | Normal for Docker under 18 GB; the smaller model is used |
| `Ollama is not running` | `brew services start ollama` |
| `kind cluster 'cp-fraud-lab' not found` | Docker isn't running, or another tool switched Docker's context: `docker context use desktop-linux` |
| Nothing is flagged for a long time | The generator restarted or the laptop slept: wait for the next spike (every 4–5 min) or `kubectl -n flink rollout restart deploy/claims-generator` |
| `kubectl -n flink get flinkdeployment` shows `detect-anomalies` **RESTARTING** (nothing flagged) | Its TaskManager pod was replaced and the new one cannot restore the old pod's local checkpoint. Re-create stage 1: `./scripts/08-detect.sh`, then `./scripts/verify.sh`. Same for stage 2 or 3: `STAGES=enricher ./scripts/09-pipeline.sh` / `STAGES=agent ./scripts/09-pipeline.sh` |
| Slow image downloads | Use the offline bundle (Step 3) |
| Anything else | Run `./scripts/verify.sh` and [open an issue](https://github.com/ManiselvanSE/Confluent-AI-Lab/issues) with the output |

## Timings (measured on an Apple Silicon Mac)

| Step | Time | Step | Time |
|---|---|---|---|
| 4 preflight | 5 s | 10 gateway | 20 s |
| 5 cluster | 27 s | 11 data | ~2 min |
| 6 operators | ~1 min | 12 stage 1 | ~8 min (waiting for spikes) |
| 7 platform | ~3 min | 13 stages 2–3 | ~5 min |
| 8 CMF | ~1.5 min | 14 verify | ~6 min |
| 9 MongoDB | 1 min | **Total** | **~30 min** |

The first run on a new machine also downloads images (~6 GB), Java build dependencies and AI
models (~5 GB). Allow more time on slow networks, or use the offline bundle.
