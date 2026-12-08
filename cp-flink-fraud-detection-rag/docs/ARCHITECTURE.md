# How the lab works: a visual guide

For readers new to Flink and AI. Each picture builds on the previous one. The diagrams are
Mermaid; they render on GitHub, in VS Code with a Mermaid extension, and in most Markdown
viewers.

---

## 1. The big picture

After a hurricane, thousands of assistance claims arrive. Investigators can only look at a
few. The lab finds the suspicious bursts, looks up the rules that apply, and asks an AI
model for a verdict on each claim. A platform team keeps control of the AI.

```mermaid
flowchart LR
    G([Claims generator]) -->|claims| K[(Kafka)]
    K --> S1[Stage 1<br/>Detect<br/>which city is unusual?]
    S1 --> S2[Stage 2<br/>Retrieve<br/>which rules apply?]
    S2 --> S3[Stage 3<br/>Decide<br/>what's the verdict?]
    S3 -->|verdicts| R[(claims-reviewed)]
    S3 -.->|could not decide| D[(claims-dlq)]
    S2 <-->|vector search| M[(MongoDB<br/>FEMA policy)]
    S2 <-->|embeddings| GW{{agentgateway}}
    S3 <-->|LLM calls| GW
    GW <--> O[Ollama<br/>local AI models]
    P((Platform team)) -->|policy| GW
```

| Piece | Plain-English job |
|---|---|
| **Kafka** | A durable conveyor belt of events. Every stage reads from one topic and writes to the next, so nothing is lost if a stage restarts. |
| **Flink** | Processes events as they arrive, continuously, with memory (state) and crash recovery. All three stages run on Flink. |
| **MongoDB** | Stores the FEMA policy text and lets you search it by meaning (vector search). |
| **Ollama** | Runs AI models on your own machine: no cloud, no API key. |
| **agentgateway** | The only door to the AI models. It decides who may call them, and logs and limits everything. |

---

## 2. One claim's journey

```mermaid
sequenceDiagram
    autonumber
    participant Gen as Generator
    participant K as Kafka
    participant S1 as Stage 1 (Flink SQL)
    participant S2 as Stage 2 (Flink + Async I/O)
    participant DB as MongoDB
    participant S3 as Stage 3 (Flink Agents)
    participant GW as agentgateway
    participant LLM as Ollama

    Gen->>K: claim: Naples, $28k, "send payment to account on file"
    K->>S1: claims (grouped into 20-second windows per city)
    S1->>S1: ML_DETECT_ANOMALIES: Naples $600k vs ~$100k expected
    S1->>K: every Naples claim from that window -> claims-flagged
    K->>S2: flagged claim
    S2->>GW: embed the claim's facts + narrative (as claims-enricher)
    GW->>LLM: nomic-embed-text
    LLM-->>S2: 768 numbers (the claim's "meaning")
    S2->>DB: $vectorSearch: closest policy sections
    DB-->>S2: IAPPG-LAB 10.1 identity & payment, 10.2 fraud referral...
    S2->>K: claim + policy -> claims-enriched
    K->>S3: enriched claim
    S3->>S3: policy checks in code: "payout account shared by 7 applicants"
    S3->>GW: prompt (as fraud-verdict-agent, no API key)
    GW->>GW: allowlist ✓ · PII guard ✓ · token budget ✓
    GW->>LLM: qwen2.5
    LLM-->>S3: {"verdict":"DENY_FRAUD", "issues_found": ...}
    S3->>S3: guardrail: verdict consistent with the checks?
    S3->>K: verdict -> claims-reviewed
```

---

## 3. Stage 1: how "unusual" is decided

Flink groups claims into **windows** (20-second buckets) per city and adds up the dollars. A
built-in function, `ML_DETECT_ANOMALIES`, learns what each city normally looks like and draws
a band around it. A window above the band, and at least 3× the city's average, is flagged.

```
 claimed $ per 20 s window, Naples
 650k |                        ●  <- spike: flagged
      |
 130k |·····································  upper band (99.9%)
  60k |  ●  ● ●   ●  ●  ●  ● ●     ● ●  ●     normal claims
      +------------------------------------> time
```

Why it's interesting: it's **one SQL statement**. No data scientist, no model server, no
training pipeline. The model learns continuously as claims flow.

A flagged city isn't a fraud verdict. A spike contains honest claims too. Stage 1 only
decides **which claims deserve a closer look**.

---

## 4. Stage 2: "search by meaning" (RAG)

**RAG** = Retrieval-Augmented Generation: before asking the AI, fetch the facts it should use.

```mermaid
flowchart LR
    C["Claim text:<br/>'beach condo, we live in Ohio'"] -->|embedding model| V["[0.12, -0.83, 0.40, ...]<br/>768 numbers"]
    V -->|$vectorSearch: nearest| P1["IAPPG-LAB 4.1<br/>Primary residence requirement"]
    V --> P2["IAPPG-LAB 4.2<br/>Verifying occupancy"]
    V --> P3["IAPPG-LAB 8.1<br/>Disaster-caused damage only"]
```

An **embedding** turns text into numbers so that texts with similar *meaning* get similar
numbers. The claim never mentions the words "primary residence", yet the closest policy is the
primary-residence rule.

**Async I/O:** while one claim waits for the database, Flink keeps working on others, with up
to 16 in flight, so slow lookups don't stall the stream.

---

## 5. Stage 3: the agent, and who decides what

```mermaid
flowchart TB
    E[Enriched claim] --> CH["Policy checks (code)<br/>shared account? vacation home?<br/>insurance paid? over ceiling?..."]
    CH --> PR[Prompt: claim + triggered checks + policy text]
    PR --> LLM["LLM (via agentgateway)<br/>reads the narrative · explains · cites"]
    LLM --> GR{"Guardrail:<br/>consistent with the checks?"}
    GR -->|yes| V["Verdict (MODEL)"]
    GR -->|no| VO["Verdict from the checks<br/>(RULES_OVERRIDE)"]
    V --> OUT[(claims-reviewed)]
    VO --> OUT
```

Division of labour:
- **Code checks facts** that are fields: bank-account sharing, residence, insurance payout.
- **The AI handles language:** spotting "two jet skis" in a narrative, writing the explanation.
- **The guardrail** stops the AI contradicting the facts.

Measured: 60% correct when the AI decided everything; 96–98% with this design.

The five verdicts (from the reference design): `APPROVE` · `APPROVE_PARTIAL` · `REQUEST_DOCS` ·
`DENY_INELIGIBLE` · `DENY_FRAUD`.

---

## 6. Governance: the platform team's control panel

Every AI call passes through agentgateway. The application holds **no API key** and doesn't
even know which model answers it.

```mermaid
flowchart LR
    A[fraud-verdict-agent] -->|"x-agent-id"| GW{{agentgateway}}
    E[claims-enricher] -->|"x-agent-id"| GW
    X[any other pod] -->|"x-agent-id: ???"| GW
    GW -->|"✓ allowed"| O[Ollama / Claude]
    GW -->|"403"| X
    subgraph policy [gateway policy, one ConfigMap]
      AL[allowlist] --- PII[PII guard] --- TB[token budget] --- MET[token metrics]
    end
    P((Platform team)) -->|kubectl apply| policy
    policy -.->|enforced by| GW
```

| Control | What you see |
|---|---|
| **Kill switch** | `gateway-policy.sh revoke`: the agent gets 403 within seconds, verdicts stop, claims pile up in `claims-dlq`. Same pod, no restart, no code change. |
| **PII guard** | A claim with an SSN in its text is blocked before reaching the AI (`PII_BLOCKED`). |
| **Token budget** | Each identity gets its own token allowance per hour; over it means 429 (`TOKEN_BUDGET`). |
| **Token metrics** | `token-usage.sh`: tokens used per identity. |

Honest caveat: the identity is a header the workload sends. The reference design proves it
cryptographically with Istio Ambient (SPIFFE certificates).

---

## 7. Where it all runs

```mermaid
flowchart TB
    subgraph mac [Your laptop]
      OL[Ollama<br/>GPU, outside Docker]
      subgraph docker [Docker Desktop VM]
        subgraph kind [kind: a Kubernetes cluster in one container]
          subgraph confluent [namespace: confluent]
            KF[Kafka] --- SR[Schema Registry] --- CMF[CMF: Flink manager] --- OP[Flink operator]
          end
          subgraph flink [namespace: flink -- application team]
            ST[Stage 1 statement] --- A2[Stage 2 app] --- A3[Stage 3 app] --- GEN[generator]
          end
          subgraph gw [namespace: agentgateway-system -- platform team]
            AG[agentgateway]
          end
          subgraph mdb [namespace: mongodb]
            MG[MongoDB]
          end
        end
      end
    end
    AG -.->|host.docker.internal:11434| OL
```

**CMF** (Confluent Manager for Apache Flink) is how you run Flink on Confluent Platform. You
submit a SQL statement or an application, and CMF starts a small Flink cluster for it (a
JobManager to coordinate, a TaskManager to do the work).

---

## 8. Glossary

| Term | Meaning |
|---|---|
| Topic | A named stream of events in Kafka (`claims`, `claims-reviewed`...) |
| Window | A time bucket Flink groups events into (here 20 s per city) |
| Statement | A Flink SQL query that runs forever over a stream |
| FlinkApplication | A packaged Flink program (Java here) run by CMF |
| Async I/O | Calling slow external systems without blocking the stream |
| Embedding | Text turned into numbers that capture meaning |
| Vector search | Finding the stored items whose embeddings are closest to a query |
| RAG | Retrieve relevant facts first, then ask the AI with those facts |
| Agent | A program that reacts to events and uses an AI model as one of its steps |
| Guardrail | A rule that checks or constrains AI output |
| DLQ | Dead-letter queue: where items go when they can't be processed |
| ARIMA | A classic statistical model for time series ("what should come next?") |
