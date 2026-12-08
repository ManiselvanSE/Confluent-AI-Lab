#!/usr/bin/env bash
# Package the lab for distribution: source only, no bundles or build outputs.
#   scripts/export.sh            -> dist/cp_fraud_lab-<date>.tar.gz
# Ship the offline bundle (scripts/90-bundle-images.sh) separately if needed.
set -euo pipefail
LAB_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
name="cp_fraud_lab"
out="$LAB_ROOT/dist/$name-$(date +%Y%m%d).tar.gz"
mkdir -p "$LAB_ROOT/dist"
tar -C "$(dirname "$LAB_ROOT")" \
    --exclude="$name/bundle*" --exclude="$name/dist" --exclude="$name/agent/target" \
    --exclude="$name/.git" --exclude="$name/local.env" --exclude='__pycache__' --exclude='.DS_Store' --exclude="$name/images" \
    -czf "$out" "$name"
echo "wrote $out ($(du -h "$out" | cut -f1), $(tar -tzf "$out" | grep -vc '/$') files)"
