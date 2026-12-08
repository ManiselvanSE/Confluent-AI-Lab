# MongoDB playground: explore the lab's vector database

Hands-on ways to explore the policy knowledge base that stage 2 searches for every flagged
claim: browse it, compare keyword and semantic search, run `$vectorSearch` yourself, and add a
policy of your own in a sandbox. Every command below was tested on a running lab (zsh and bash).

To add a policy for real, see [`ADD-POLICY.md`](ADD-POLICY.md).

Prerequisite: the lab is deployed ([`DEPLOY.md`](DEPLOY.md)) and `./scripts/verify.sh` passes.
Run the commands from the lab folder.

---

## What's in MongoDB

| Item | Value |
|---|---|
| Database / collection | `fema` / `policy_sections`: **15 policy sections**, each `{section_id, title, criterion, text, embedding}` |
| Vector index | `policy_vec_idx`: type `vectorSearch`, path `embedding`, **768 dimensions, cosine** |
| Embedding model | `nomic-embed-text` (Ollama), always called through agentgateway as `embed-model` |
| Who uses it | Stage 2 (`agent/.../enrich/PolicyLookup.java`): `$vectorSearch` with `numCandidates: 50, limit: 4` for every flagged claim |
| Engine | MongoDB Atlas Local (`mongod` + `mongot` search engine) **inside the cluster**, not Atlas cloud |
| Login | `lab` / `labpass`: a local lab default, reachable only on this machine |

The corpus is lab text that paraphrases FEMA concepts; it is not official FEMA text.

---

## 1. A GUI: MongoDB Compass

Install: `brew install --cask mongodb-compass`. Connection string:

```
mongodb://lab:labpass@127.0.0.1:27017/?directConnection=true&authSource=admin
```

> Use **`127.0.0.1`, not `localhost`**. On macOS `localhost` resolves to IPv6 `::1` first,
> but Docker publishes the port on IPv4 only, so Compass reports *"Failed to connect to
> localhost:27017"*. TLS/SSL must be **off**.

Then:
- **`fema` → `policy_sections` → Documents:** the 15 sections. Expand `embedding` to see the
  768 numbers that represent each section's meaning.
- **Indexes → Search Indexes:** `policy_vec_idx` (vectorSearch, 768, cosine, READY).
- **Filter box:** `{criterion: "shared_credentials"}` or `{text: /boat/i}`.

---

## 2. The shell: mongosh

Interactive shell inside the cluster:

```bash
kubectl --context kind-cp-fraud-lab -n mongodb exec -it mongodb-0 -c mongodb -- \
  mongosh -u lab -p labpass --authenticationDatabase admin fema
```

Then try:

```js
db.policy_sections.countDocuments()                                            // 15
db.policy_sections.find({}, {_id: 0, section_id: 1, title: 1})                 // the list, no vectors
db.policy_sections.findOne({section_id: "IAPPG-LAB 7.1"}, {embedding: 0})      // one rule, full text
db.policy_sections.aggregate([{$group: {_id: "$criterion", n: {$sum: 1}}}])    // sections per criterion
db.policy_sections.find({text: /boat/i}, {_id: 0, section_id: 1})              // keyword search: only 7.1
db.policy_sections.getSearchIndexes()                                          // the vector index
```

`exit` leaves the shell.

---

## 3. Semantic search vs keyword search

`$vectorSearch` needs the question as a vector. `scripts/policy-search.sh` embeds your text with
the pipeline's own model (through agentgateway) and runs the search, exactly as stage 2 does:

```bash
./scripts/policy-search.sh "the same bank account is used by many people"
#   0.825  IAPPG-LAB 10.1  Identity and payment verification   <- no shared keywords, still found
./scripts/policy-search.sh "insurance already paid for my roof"
#   0.788  IAPPG-LAB 3.2   Insurance settlement required first
./scripts/policy-search.sh "my yacht sank in the marina"
#   0.751  IAPPG-LAB 4.2   Verifying occupancy   <- 7.1 "Ineligible items" is NOT found
```

| Option | Does |
|---|---|
| `TOPK=2 ./scripts/policy-search.sh "…"` | fewer results (default 4, like stage 2) |
| `./scripts/policy-search.sh --list` | all sections with their criterion |
| `./scripts/policy-search.sh --id "IAPPG-LAB 7.1"` | one section, incl. the first numbers of its embedding |
| `./scripts/policy-search.sh --embed "…"` | print the raw 768-number vector (paste into Compass) |

**Takeaways:**
- A keyword search for `/yacht/` finds nothing; meaning-based search finds rules even when no
  word matches ("bank account used by many people" → identity and payment verification).
- It is not perfect: the small embedding model doesn't connect "yacht" with "boats". That's why
  the lab decides verdicts with code checks and uses retrieval to ground the explanation.

---

## 4. Add your own policy and watch search find it (sandbox)

This copies the corpus into a separate **`sandbox`** database with its own vector index, so the
**live pipeline is not affected**. Paste the blocks in order.

```bash
# helper: run mongosh inside the cluster (works in zsh and bash)
msh() { kubectl --context kind-cp-fraud-lab -n mongodb exec mongodb-0 -c mongodb -- \
          mongosh --quiet -u lab -p labpass --authenticationDatabase admin "$@"; }

# 1. copy the corpus and create its vector index (READY within seconds)
msh --eval '
  db.getSiblingDB("fema").policy_sections.aggregate([{$out: {db: "sandbox", coll: "policy_sections"}}]);
  db.getSiblingDB("sandbox").policy_sections.createSearchIndex("sandbox_vec_idx", "vectorSearch",
    {fields: [{type: "vector", path: "embedding", numDimensions: 768, similarity: "cosine"}]});
  print("copied", db.getSiblingDB("sandbox").policy_sections.countDocuments(), "sections")'
until [ "$(msh --eval 'print((db.getSiblingDB("sandbox").policy_sections.getSearchIndexes()[0] || {}).status)')" = READY ]; do
  echo "waiting for the index..."; sleep 2
done; echo "index READY"
```

```bash
# 2. write a new section, embed it through the gateway, insert it
T="Veterinary costs and replacement of a service animal lost in the disaster are eligible; pet boarding and grooming are not."
V=$(./scripts/policy-search.sh --embed "Pets and service animals. $T")
msh --eval "db.getSiblingDB('sandbox').policy_sections.insertOne({section_id: 'MY-LAB 11.1',
  title: 'Pets and service animals', criterion: 'pets', text: '$T', embedding: $V}); print('inserted')"
sleep 5   # the search engine (mongot) indexes a new document within a few seconds
```

```bash
# 3. ask in plain words
Q=$(./scripts/policy-search.sh --embed "our dog needed the vet after the flood")
msh --eval "db.getSiblingDB('sandbox').policy_sections.aggregate([
  {\$vectorSearch: {index: 'sandbox_vec_idx', path: 'embedding', queryVector: $Q, numCandidates: 50, limit: 3}},
  {\$project: {_id: 0, section_id: 1, title: 1, score: {\$meta: 'vectorSearchScore'}}}
]).forEach(d => print(d.score.toFixed(3), d.section_id, d.title))"
#   0.860 MY-LAB 11.1 Pets and service animals      <- your new rule, found by meaning
#   0.772 IAPPG-LAB 4.2 Verifying occupancy
#   0.748 IAPPG-LAB 1.1 Eligible claims
```

```bash
# 4. clean up
msh --eval 'printjson(db.getSiblingDB("sandbox").dropDatabase())'
```

Try other questions in step 3 ("my guide dog drowned in the storm" scored 0.816 for the new
rule), or write a rule of your own in step 2. Keep apostrophes out of the text: it is inserted
inside single quotes.

---

## 5. See MongoDB inside the live pipeline

```bash
PAUSE=1 ./scripts/explain-claim.sh INELIGIBLE_ITEMS
```

- **Step 4:** the query text stage 2 builds from the claim's facts and narrative, and its embedding.
- **Step 5:** the same `$vectorSearch`, printing each retrieved section with its score and full text.
- **Step 6:** those sections inside the prompt sent to the LLM.

In the Kafka UI (`./scripts/kafka-ui.sh`, http://localhost:8085), the `policy_context` field on
`claims-enriched` messages holds what MongoDB returned for each claim.

---

## Cautions

- **Don't modify `fema.policy_sections`** (insert, delete or re-embed) while the pipeline is
  running: stage 2 searches it live, so retrieval and verdict explanations would change. Use the
  sandbox (section 4).
- **If the live corpus gets damaged:** `./scripts/07-data.sh` re-seeds the 15 sections and the
  index (it also restarts the claims generator).
- The vectors must come from the **same embedding model** that indexed the corpus
  (`nomic-embed-text`, 768 dimensions). Vectors from another model are not comparable.
