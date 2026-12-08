# Adding a policy document to the knowledge base

How the policy corpus gets into MongoDB, and two ways to add a policy of your own: permanently
(rebuild the corpus) or live (insert one document). Both were tested on a running lab.

Related: browse and search the corpus in [`MONGODB-PLAYGROUND.md`](MONGODB-PLAYGROUND.md); upload a whole
policy PDF in [`ADD-PDF.md`](ADD-PDF.md).

---

## How the corpus is loaded

The 15 policy sections in `fema.policy_sections` are loaded by a **one-time seeding job** during
setup (`scripts/07-data.sh`). Nothing is uploaded by hand.

```
data/policies.py                 the policy sections, as Python data (id, title, criterion, text)
      │   built into the image cp-fraud-lab/claims-tools:0.1.0 (data/Dockerfile)
      ▼
scripts/07-data.sh               builds the image, loads it into kind, applies data/k8s.yaml
      ▼
Kubernetes Job "seed-policies"   runs: python seed_policies.py   (namespace flink)
      │
      ├─1─► agentgateway /v1/embeddings   model "embed-model", x-agent-id: rag-indexer
      │          └─► Ollama nomic-embed-text → one 768-number vector per section
      ├─2─► MongoDB fema.policy_sections: drop, then insert {section_id, title, criterion, text, embedding}
      ├─3─► create the vector index policy_vec_idx (768 dims, cosine), wait until READY
      └─4─► self-test: "beach condo, we live in Ohio" must return a primary-residence rule (4.x)
```

| Step | Code | What happens |
|---|---|---|
| Policy text | `data/policies.py` | A Python list, `POLICY_SECTIONS`, one dict per section |
| Embedding | `data/seed_policies.py` `embed()` | Each section becomes the string **`"<title>. <text>"`**; all are sent to the gateway in one batch as `embed-model`, identity `rag-indexer`. The job stops if a vector is not 768 numbers. |
| Insert | `seed_policies.py` `main()` | `drop()` then `insert_many()`: re-running never creates duplicates |
| Index | `seed_policies.py` `main()` | Creates `policy_vec_idx` and polls up to 180 s for `READY` |
| Self-test | `seed_policies.py` `main()` | Fails the job if a known query does not retrieve the expected rule |
| Where it runs | `data/k8s.yaml` (Job `seed-policies`) | Reads the MongoDB login from Secret `mongo-credentials`; reaches MongoDB and the gateway by their in-cluster service names |

**Why it works this way:**
- **Same model, same path.** The corpus is embedded through the gateway's `embed-model`, exactly
  as stage 2 embeds each claim at query time (as identity `claims-enricher`). Index and query
  vectors must come from the same model; vectors from different models are not comparable.
- **Governed.** Even the indexing job has its own identity in the gateway's allowlist and token
  metrics.
- **Repeatable.** Drop, insert, index, verify, every time.

---

## Option A: add a policy permanently (recommended)

**1. Add your section to `data/policies.py`**, inside the `POLICY_SECTIONS = [ ... ]` list:

```python
    {"section_id": "IAPPG-LAB 11.1", "title": "Pets and service animals",
     "criterion": "pets",
     "text": "Veterinary costs and replacement of a service animal lost in the disaster are eligible; "
             "pet boarding and grooming are not."},
```

| Field | Rule |
|---|---|
| `section_id` | Unique, e.g. the next number in the scheme |
| `title` | Short heading; it is embedded together with the text |
| `criterion` | A label for grouping; any lowercase word |
| `text` | The rule in plain language |

**A long source document?** Split it into one entry per rule or paragraph first. Each entry
becomes one searchable chunk, and stage 2 retrieves the top 4 chunks per claim; one huge entry
would dilute its meaning and crowd out other rules.

**2. Re-seed:**

```bash
./scripts/07-data.sh
```

It rebuilds the image with your file and reruns the seeding job (embed all sections, replace the
collection, rebuild the index, self-test). It also restarts the claims generator; the next Naples
spike follows about 3.5 minutes later.

**3. Check:**

```bash
./scripts/policy-search.sh --list                                    # your section is listed
./scripts/policy-search.sh "our dog needed the vet after the flood"  # and ranks first for a matching question
```

**To remove it:** delete the entry from `data/policies.py` and run `./scripts/07-data.sh` again.

---

## Option B: add a policy live (quick test, no rebuild)

Inserts one document straight into the live collection; MongoDB's search engine indexes it within
seconds. Works in zsh and bash.

```bash
msh() { kubectl --context kind-cp-fraud-lab -n mongodb exec mongodb-0 -c mongodb -- \
          mongosh --quiet -u lab -p labpass --authenticationDatabase admin "$@"; }

ID="IAPPG-LAB 11.1"; TITLE="Pets and service animals"; CRIT="pets"
TEXT="Veterinary costs and replacement of a service animal lost in the disaster are eligible; pet boarding and grooming are not."

# embed "title. text" -- the same way the seeding job does, with the same model
V=$(./scripts/policy-search.sh --embed "$TITLE. $TEXT")
msh --eval "db.getSiblingDB('fema').policy_sections.insertOne({section_id: '$ID', title: '$TITLE',
  criterion: '$CRIT', text: '$TEXT', embedding: $V}); print('inserted')"

sleep 5   # the search engine indexes the new document within a few seconds
./scripts/policy-search.sh "our dog needed the vet after the flood"
```

**To remove it:**

```bash
msh --eval "printjson(db.getSiblingDB('fema').policy_sections.deleteOne({section_id: '$ID'}))"
```

Notes:
- **Temporary.** The next `./scripts/07-data.sh` rebuilds the collection from `data/policies.py`
  and drops anything inserted by hand. Add the section there (Option A) to keep it.
- **No apostrophes in the text:** it is inserted inside single quotes.
- To experiment without touching the live collection at all, use the sandbox in
  [`MONGODB-PLAYGROUND.md`](MONGODB-PLAYGROUND.md), section 4.

---

## What a new policy changes, and what it doesn't

| | Effect |
|---|---|
| **Retrieval (stage 2)** | Immediate. For a relevant claim the new section can appear in its top 4 `policy_context` sections (visible on `claims-enriched` and in step 5 of `./scripts/explain-claim.sh`). |
| **The LLM prompt (stage 3)** | The retrieved sections are included in the prompt, so the model can use the new rule in its explanation. |
| **The verdict and citations** | **Unchanged.** Verdicts and `policy_basis` come from the deterministic checks in `agent/.../verdict/PolicyChecks.java`. For a new rule to change decisions, add a check there and rebuild and redeploy stage 3 (`STAGES=agent ./scripts/09-pipeline.sh`). |

**Cautions**
- Adding or removing policies changes what stage 2 retrieves straight away. Avoid it while
  presenting the pipeline.
- Always embed through `./scripts/policy-search.sh --embed` (or the gateway's `embed-model`):
  the index holds `nomic-embed-text` vectors with 768 dimensions; any other model's vectors will
  not match.
- If the live collection gets into a bad state, `./scripts/07-data.sh` restores it from
  `data/policies.py`.
