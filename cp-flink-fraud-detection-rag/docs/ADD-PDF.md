# Uploading a policy PDF into MongoDB (vector search)

How to turn a policy PDF into searchable chunks in MongoDB, step by step, using the sample
document in `corpus/`. Every step and output below is from a tested run.

Related: how the built-in corpus is loaded and how to add single policies in
[`ADD-POLICY.md`](ADD-POLICY.md); exploring the database in
[`MONGODB-PLAYGROUND.md`](MONGODB-PLAYGROUND.md).

---

## What happens

```
corpus/<file>.pdf
   │  scripts/load-pdf.sh  →  data/load_pdf.py   (runs on this machine)
   ├─1─► extract text page by page (pypdf), drop repeated page headers
   ├─2─► split into chunks: one per numbered section, heading kept with its text
   ├─3─► attach metadata: section_id, title, page, document_id, version, source
   ├─4─► embed "<title>. <text>" through agentgateway (embed-model, identity rag-indexer)
   │          └─► Ollama nomic-embed-text → 768 numbers per chunk
   ├─5─► insert into fema.policy_pdf_chunks (re-loading the same file replaces its chunks)
   └─6─► create the vector index policy_pdf_chunks_vec_idx, wait until READY
```

**Where it goes, and why.** The PDF is loaded into its **own collection**,
`fema.policy_pdf_chunks`, not into `fema.policy_sections`, which the live pipeline (stage 2)
searches. So loading a PDF never changes the running pipeline, and you can compare the two
corpora side by side. To make the pipeline use a PDF, see
[Using the PDF in the live pipeline](#using-the-pdf-in-the-live-pipeline).

---

## The sample document

`corpus/fema_disaster_assistance_sample_policy_corpus.pdf`: 3 pages, a **synthetic** policy
guide made for this kind of demo (it states it is not official FEMA policy). It has eight
numbered sections such as `IAPPG-LAB 7.1 — Ineligible personal-property items`, plus front
matter and a list of example questions, which are not policy text and are not loaded.

---

## Step by step

Prerequisite: the lab is running (`./scripts/verify.sh` passes). Run from the lab folder.

### Step 1: Preview the chunks (dry run)

```bash
./scripts/load-pdf.sh --dry-run corpus/fema_disaster_assistance_sample_policy_corpus.pdf
```

The first run creates a small Python environment (pypdf + pymongo) under
`~/.cache/cp-fraud-lab/` (needs network once). Output:

```
fema_disaster_assistance_sample_policy_corpus.pdf: 8 chunks (one per section)
  p1  IAPPG-LAB 1.1    Eligible claims                                    89 words
  p1  IAPPG-LAB 2.1    Maximum award (financial assistance ceiling)       83 words
  p1  IAPPG-LAB 2.2    Duplicate or overlapping assistance                88 words
  p2  IAPPG-LAB 4.2    Verifying occupancy                                87 words
  p2  IAPPG-LAB 7.1    Ineligible personal-property items                125 words
  p2  IAPPG-LAB 8.1    Disaster causation and pre-existing damage         55 words
  p2  IAPPG-LAB 9.1    Review of unusual claim patterns                   81 words
  p2  IAPPG-LAB 10.1   Decision categories for the laboratory             96 words
```

Check here that the sections, page numbers and sizes look right before anything is written.

### Step 2: Load it

```bash
./scripts/load-pdf.sh corpus/fema_disaster_assistance_sample_policy_corpus.pdf
```

```
embedded 8 chunks through the gateway (768 dims, nomic-embed-text)
inserted 8 chunks into fema.policy_pdf_chunks
created vector index policy_pdf_chunks_vec_idx
vector index policy_pdf_chunks_vec_idx READY (8 documents in fema.policy_pdf_chunks)
```

Running it again replaces the chunks from that file (`replaced 8 from an earlier load`); it
never duplicates them.

### Step 3: Look at what was stored

```bash
COLLECTION=policy_pdf_chunks ./scripts/policy-search.sh --list
COLLECTION=policy_pdf_chunks ./scripts/policy-search.sh --id "IAPPG-LAB 7.1"
```

Or in Compass (`mongodb://lab:labpass@127.0.0.1:27017/?directConnection=true&authSource=admin`):
**`fema` → `policy_pdf_chunks`**. One document (vector shortened):

```js
{
  section_id: 'IAPPG-LAB 7.1',
  title: 'Ineligible personal-property items',
  page: 2,
  text: 'Personal-property assistance in this laboratory scenario is limited to essential items ...',
  embedding: [768 numbers: 0.0223, 0.0955, -0.1590, ...],
  document_id: 'IAPPG-LAB',
  document_title: 'FEMA Disaster Assistance Sample Policy Corpus',
  version: '1.0',
  source: 'fema_disaster_assistance_sample_policy_corpus.pdf',
  source_type: 'pdf'
}
```

### Step 4: Search it

```bash
COLLECTION=policy_pdf_chunks ./scripts/policy-search.sh "What documents can verify that the damaged property was my primary residence?"
#   0.922  IAPPG-LAB 4.2   Verifying occupancy
COLLECTION=policy_pdf_chunks ./scripts/policy-search.sh "A city has an unusual spike in claims. Does that mean every claim from that city is fraudulent?"
#   0.869  IAPPG-LAB 9.1   Review of unusual claim patterns
```

Tested with the five example questions printed in the PDF:

| Question (from the PDF) | Expected section | Rank |
|---|---|---|
| Documents to verify my primary residence | 4.2 Verifying occupancy | **1** (0.922) |
| Eligible amount above the maximum assistance amount | 2.1 Maximum award | **1** (0.862) |
| Unusual spike in claims in a city | 9.1 Unusual claim patterns | **1** (0.869) |
| Another claim for the same property and loss | 2.2 Duplicate assistance | 2 |
| Washer, dryer, beds, bass boat and two jet skis | 7.1 Ineligible items | 5 of 8 |

### Step 5: Test it with real claims (the way stage 2 queries)

Stage 2 does not search with a bare question: it builds a query from the claim's facts and
narrative (`"Disaster assistance claim for personal property, $23414. …"`) and keeps the top 4.
Tested with real claims from the pipeline, the relevant section was in the PDF collection's
top 4 for **5 of 6** claim types:

| Claim type | Relevant section | Rank in the PDF collection |
|---|---|---|
| Ineligible items | 7.1 | 4 |
| Not the primary residence | 4.2 | 2 |
| Insurance already paid | 2.2 | 4 |
| Over the award ceiling | 2.1 | not in top 4 |
| Pre-existing damage | 8.1 | 1 |
| Duplicate claim | 2.2 | 4 |

To repeat it for any claim, give its stage-2 query to the search:

```bash
./scripts/explain-claim.sh --list INELIGIBLE_ITEMS    # pick a claim id (not one marked "not flagged")
ID=CLM-xxxxxxxxxx                                     # paste it here
bash -c "source scripts/lib.sh; topic_find claims-flagged $ID" > /tmp/claim.json
Q=$(python3 scripts/claim_prompt.py query /tmp/claim.json)   # the query stage 2 builds for this claim
echo "$Q"
COLLECTION=policy_pdf_chunks ./scripts/policy-search.sh "$Q"    # the PDF
./scripts/policy-search.sh "$Q"                                   # the built-in lab corpus, for comparison
```

### Step 6: Remove it (when done)

```bash
kubectl --context kind-cp-fraud-lab -n mongodb exec mongodb-0 -c mongodb -- \
  mongosh --quiet -u lab -p labpass --authenticationDatabase admin \
  --eval 'db.getSiblingDB("fema").policy_pdf_chunks.drop()'
```

Or remove only one file's chunks: `.deleteMany({source: "<file>.pdf"})` instead of `.drop()`.

---

## What the results teach (chunking matters)

- **Short, single-topic sections retrieve best.** Questions about one topic (occupancy, award
  ceiling, claim spikes) found the right section first with high scores.
- **A broad section crowds out specific ones.** The PDF's "1.1 Eligible claims" mentions every
  criterion, so it ranks near the top for almost every claim and pushes specific sections down.
- **Mixed-topic text is harder.** A question listing household items *and* boats did not find
  "7.1 Ineligible items" first: the section mixes eligible and ineligible items and process
  rules, and the small embedding model scores everything close together (0.70–0.79).
- **Test with realistic queries.** Example questions and the queries stage 2 actually builds
  rank differently; judge a corpus with the latter (step 5).

Ways to improve a real corpus: split broad sections into one rule each, keep each chunk to
one topic, and re-run step 5.

---

## Loading your own PDF

```bash
./scripts/load-pdf.sh --dry-run corpus/<your-file>.pdf      # preview first
./scripts/load-pdf.sh corpus/<your-file>.pdf
./scripts/load-pdf.sh --collection my_policies corpus/<your-file>.pdf   # a different collection
COLLECTION=my_policies ./scripts/policy-search.sh "…"                   # search it
```

| Requirement | Why |
|---|---|
| A text PDF, not a scan | Text is extracted directly; a scanned PDF needs OCR first |
| Section headings like `ABC-1 7.1 — Title` (id, number, dash, title) on their own line | Each heading starts a chunk (`HEADING` in `data/load_pdf.py`); adjust the pattern for another style |
| Sections of a few hundred words at most | Stage 2 keeps the top 4 chunks; the embedding model reads up to 2,048 tokens |
| Content you may use | It is stored and searchable in the lab |

Text before the first heading (title page, document information) is skipped, and so is
anything after a line starting with "Retrieval examples", "Suggested ingestion metadata" or
"End of synthetic" (`STOP` in `data/load_pdf.py`).

---

## Using the PDF in the live pipeline

The pipeline is not switched to the PDF, on purpose:

- **Section ids collide with different meanings.** The sample reuses ids from the built-in
  corpus for other topics: `2.2` (partial approval vs duplicate assistance), `9.1` (duplicate
  applications vs unusual claim patterns), `10.1` (**identity and payment verification** vs
  decision categories). The verdict agent's code cites the built-in meanings (e.g. `IAPPG-LAB
  10.1` for a shared bank account), so mixing the two would produce misleading citations.
- **It covers fewer topics.** It has no sections for primary residence (4.1), assessment
  source (5.x) or rental property (6.1), and retrieved worse in step 5.

If you do want stage 2 to search a PDF:
1. **Replace the built-in corpus** (stage 2 then retrieves only the PDF's chunks):
   ```bash
   kubectl --context kind-cp-fraud-lab -n mongodb exec mongodb-0 -c mongodb -- \
     mongosh --quiet -u lab -p labpass --authenticationDatabase admin \
     --eval 'db.getSiblingDB("fema").policy_sections.drop()'
   ./scripts/load-pdf.sh --collection policy_sections --index policy_vec_idx corpus/<file>.pdf
   ```
   `--index policy_vec_idx` matters: it is the index name stage 2 queries (tested against a copy in
   a separate database, `--db sandbox`). Restore the built-in corpus any time with `./scripts/07-data.sh`.
2. **Or point stage 2 at the new collection:** the collection and index names are fixed in
   `agent/.../enrich/PolicyLookup.java` (`policy_sections`, `policy_vec_idx`); change them and
   redeploy stage 2 with `STAGES=enricher ./scripts/09-pipeline.sh`.

Either way, align the section ids with the checks in `agent/.../verdict/PolicyChecks.java`, and
re-run `./scripts/verify.sh`. Verdicts still come from those checks; the corpus changes what is
retrieved and what the LLM cites in its explanation.
