"""Load a policy PDF into MongoDB as searchable chunks (RAG ingestion).

Run through scripts/load-pdf.sh, which provides a Python environment with pypdf + pymongo.

  1. extract   text per page (pypdf); drop repeated page headers ("... Page N")
  2. chunk     one chunk per numbered section: a heading like "IAPPG-LAB 7.1 — Title" starts
               a chunk and its paragraph text follows, so heading and text stay together
  3. metadata  section_id, title, text, page, document_id, document_title, version, source
  4. embed     "<title>. <text>" through agentgateway's embed-model as identity rag-indexer:
               the same model and path the lab corpus and stage 2 use (768 dims)
  5. insert    into the target collection; re-loading the same source file replaces its chunks
  6. index     create the collection's vector index if missing and wait until READY

Front matter before the first section and anything after the last policy section that is not
policy text (e.g. "Retrieval examples") are left out.
"""
import argparse
import json
import re
import sys
import time
import urllib.request
from pathlib import Path

from pymongo import MongoClient
from pymongo.operations import SearchIndexModel
from pypdf import PdfReader

EMBEDDING_DIMS = 768
# A section heading: "<DOC-ID> <n.n> — <title>" (em dash, en dash or hyphen).
HEADING = re.compile(r"^(?P<id>[A-Z][A-Z0-9-]+ \d+(?:\.\d+)+)\s+[—–-]\s+(?P<title>.+)$")
# Lines that end the policy text: example queries and ingestion notes are not policy.
STOP = re.compile(r"^(Retrieval examples|Suggested ingestion metadata|End of synthetic)", re.I)
PAGE_HEADER = re.compile(r"^(SYNTHETIC LAB SAMPLE.*|Page \d+)$")


def extract(pdf):
    """[(page_number, line)] for every non-empty line, page headers removed."""
    out = []
    for n, page in enumerate(PdfReader(pdf).pages, 1):
        for line in (page.extract_text() or "").splitlines():
            line = line.strip()
            if line and not PAGE_HEADER.match(line):
                out.append((n, line))
    return out


def chunk(lines):
    """One chunk per section: heading + the paragraph lines that follow it."""
    chunks, cur = [], None
    for page, line in lines:
        if STOP.match(line):
            break
        m = HEADING.match(line)
        if m:
            cur = {"section_id": m["id"], "title": m["title"].strip(), "page": page, "lines": []}
            chunks.append(cur)
        elif cur is not None:          # text before the first heading is front matter
            cur["lines"].append(line)
    for c in chunks:
        c["text"] = re.sub(r"\s+", " ", " ".join(c.pop("lines"))).strip()
    return [c for c in chunks if c["text"]]


def embed(gateway, texts):
    req = urllib.request.Request(
        f"{gateway}/v1/embeddings",
        data=json.dumps({"model": "embed-model", "input": texts}).encode(),
        headers={"content-type": "application/json", "x-agent-id": "rag-indexer"})
    with urllib.request.urlopen(req, timeout=120) as r:
        data = json.load(r)["data"]
    vectors = [d["embedding"] for d in sorted(data, key=lambda d: d["index"])]
    if any(len(v) != EMBEDDING_DIMS for v in vectors):
        sys.exit(f"embed-model returned {len(vectors[0])} dims, expected {EMBEDDING_DIMS}")
    return vectors


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("pdf")
    ap.add_argument("--mongo", default="mongodb://lab:labpass@127.0.0.1:27017/?directConnection=true&authSource=admin")
    ap.add_argument("--gateway", default="http://localhost:3000")
    ap.add_argument("--db", default="fema")
    ap.add_argument("--collection", default="policy_pdf_chunks")
    ap.add_argument("--index", default=None, help="vector index name; default <collection>_vec_idx")
    ap.add_argument("--document-id", default=None, help="default: the section-id prefix found in the PDF")
    ap.add_argument("--version", default="1.0")
    ap.add_argument("--dry-run", action="store_true", help="show the chunks; embed and insert nothing")
    a = ap.parse_args()

    pdf = Path(a.pdf)
    meta = PdfReader(pdf).metadata or {}
    chunks = chunk(extract(pdf))
    if not chunks:
        sys.exit("no sections found: expected headings like 'IAPPG-LAB 7.1 — Title'")
    doc_id = a.document_id or chunks[0]["section_id"].split(" ")[0]

    print(f"{pdf.name}: {len(chunks)} chunks (one per section)")
    for c in chunks:
        print(f"  p{c['page']}  {c['section_id']:<16} {c['title'][:48]:<48} {len(c['text'].split()):>4} words")
    if a.dry_run:
        return

    vectors = embed(a.gateway, [f"{c['title']}. {c['text']}" for c in chunks])
    print(f"embedded {len(vectors)} chunks through the gateway ({EMBEDDING_DIMS} dims, nomic-embed-text)")

    coll = MongoClient(a.mongo)[a.db][a.collection]
    removed = coll.delete_many({"source": pdf.name}).deleted_count
    coll.insert_many([{
        **c, "embedding": v, "document_id": doc_id,
        "document_title": str(meta.get("/Title", "")) or pdf.stem, "version": a.version,
        "source": pdf.name, "source_type": "pdf",
    } for c, v in zip(chunks, vectors)])
    print(f"inserted {len(chunks)} chunks into {a.db}.{a.collection}"
          + (f" (replaced {removed} from an earlier load of {pdf.name})" if removed else ""))

    index = a.index or f"{a.collection}_vec_idx"
    if not list(coll.list_search_indexes(index)):
        coll.create_search_index(SearchIndexModel(name=index, type="vectorSearch", definition={
            "fields": [{"type": "vector", "path": "embedding", "numDimensions": EMBEDDING_DIMS, "similarity": "cosine"}]}))
        print(f"created vector index {index}")
    deadline = time.time() + 180
    while time.time() < deadline:
        idx = list(coll.list_search_indexes(index))
        if idx and idx[0].get("status") == "READY":
            break
        time.sleep(2)
    else:
        sys.exit(f"vector index {index} not READY after 180s")
    time.sleep(3)   # let the search engine pick up the newly inserted documents
    print(f"vector index {index} READY ({coll.count_documents({})} documents in {a.db}.{a.collection})")


if __name__ == "__main__":
    main()
