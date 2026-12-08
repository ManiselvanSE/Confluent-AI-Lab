"""Seeds MongoDB with the FEMA policy corpus -- the RAG store for stage 2.

fema.policy_sections: one document per section (data/policies.py) with a text
embedding of "title + text". Embeddings come from agentgateway's "embed-model"
alias -- the SAME path stage 2 uses at query time, so index and query vectors
always come from the same model. This job identifies itself as rag-indexer.

Idempotent: drops and rebuilds the collection and its vector index.
"""
import json
import os
import time
import urllib.request

from pymongo import MongoClient
from pymongo.operations import SearchIndexModel

from model import EMBEDDING_DIMS
from policies import POLICY_SECTIONS

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://lab:labpass@mongodb.mongodb.svc.cluster.local:27017/?directConnection=true")
GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://agentgateway.agentgateway-system.svc.cluster.local:3000")


def embed(texts):
    req = urllib.request.Request(
        f"{GATEWAY_URL}/v1/embeddings",
        data=json.dumps({"model": "embed-model", "input": texts}).encode(),
        headers={"content-type": "application/json", "x-agent-id": "rag-indexer"})
    with urllib.request.urlopen(req, timeout=120) as r:
        data = json.load(r)["data"]
    return [d["embedding"] for d in sorted(data, key=lambda d: d["index"])]


def main():
    vectors = embed([f"{s['title']}. {s['text']}" for s in POLICY_SECTIONS])
    if len(vectors[0]) != EMBEDDING_DIMS:
        raise SystemExit(f"embed-model returned {len(vectors[0])} dims, expected {EMBEDDING_DIMS}")

    coll = MongoClient(MONGO_URI).fema.policy_sections
    coll.drop()
    coll.insert_many([{**s, "embedding": v} for s, v in zip(POLICY_SECTIONS, vectors)])
    print(f"inserted {len(POLICY_SECTIONS)} policy sections ({EMBEDDING_DIMS}-dim embeddings)", flush=True)

    coll.create_search_index(SearchIndexModel(
        name="policy_vec_idx", type="vectorSearch",
        definition={"fields": [{"type": "vector", "path": "embedding",
                                "numDimensions": EMBEDDING_DIMS, "similarity": "cosine"}]}))
    deadline = time.time() + 180
    while time.time() < deadline:
        idx = list(coll.list_search_indexes("policy_vec_idx"))
        if idx and idx[0].get("status") == "READY":
            break
        time.sleep(3)
    else:
        raise SystemExit("vector index policy_vec_idx not READY after 180s")

    # Sanity check: a vacation-home claim should retrieve the primary-residence rule.
    q = embed(["Storm damaged our beach condo; we live in Ohio and only visit in winter."])[0]
    hits = list(coll.aggregate([
        {"$vectorSearch": {"index": "policy_vec_idx", "path": "embedding", "queryVector": q,
                           "numCandidates": 50, "limit": 3}},
        {"$project": {"_id": 0, "section_id": 1, "title": 1, "score": {"$meta": "vectorSearchScore"}}},
    ]))
    print("index READY; probe 'vacation condo' ->", [(h["section_id"], round(h["score"], 3)) for h in hits], flush=True)
    if not any(h["section_id"].startswith("IAPPG-LAB 4.") for h in hits):
        raise SystemExit("retrieval sanity check failed: primary-residence section not in top 3")


if __name__ == "__main__":
    main()
