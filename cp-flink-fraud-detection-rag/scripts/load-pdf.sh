#!/usr/bin/env bash
# Load a policy PDF into MongoDB as vector-searchable chunks (see docs/ADD-PDF.md).
#
#   scripts/load-pdf.sh corpus/fema_disaster_assistance_sample_policy_corpus.pdf
#   scripts/load-pdf.sh --dry-run corpus/<file>.pdf          # show the chunks only
#   scripts/load-pdf.sh --collection my_docs corpus/<file>.pdf
#
# Default target: fema.policy_pdf_chunks with vector index policy_pdf_chunks_vec_idx. The
# live pipeline (stage 2) keeps searching fema.policy_sections, so loading a PDF here does
# not change verdicts. Re-loading the same file replaces its chunks.
#
# Runs on this machine: MongoDB on 127.0.0.1:27017, agentgateway on localhost:3000. The first
# run creates a small Python environment (pypdf + pymongo) under ~/.cache/cp-fraud-lab.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_cluster
require_cmd python3

[ $# -gt 0 ] || { sed -n '2,13p' "$0"; exit 2; }

VENV="${XDG_CACHE_HOME:-$HOME/.cache}/cp-fraud-lab/pdf-venv"
if [ ! -x "$VENV/bin/python" ] || ! "$VENV/bin/python" -c 'import pypdf, pymongo' 2>/dev/null; then
  say "creating Python environment for PDF loading ($VENV)"
  python3 -m venv "$VENV"
  "$VENV/bin/pip" install -q --disable-pip-version-check pypdf==5.1.0 pymongo==4.20.0 || die "pip install failed (network?)"
fi

MONGO_USER="${MONGO_USER:-lab}"; MONGO_PASSWORD="${MONGO_PASSWORD:-labpass}"
# -I: isolated mode; the PDF is data, nothing next to it is imported.
exec "$VENV/bin/python" -I "$LAB_ROOT/data/load_pdf.py" \
  --mongo "mongodb://$MONGO_USER:$MONGO_PASSWORD@127.0.0.1:27017/?directConnection=true&authSource=admin" \
  --gateway "${GATEWAY_URL:-http://localhost:3000}" "$@"
