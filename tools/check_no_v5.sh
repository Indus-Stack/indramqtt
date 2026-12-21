#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

NEEDLE="/api/""v5"

matches="$(grep -rnIF \
  --exclude-dir=target \
  --exclude-dir=.git \
  --exclude-dir=__pycache__ \
  --exclude='*.pyc' \
  "$NEEDLE" crates tests || true)"

if [[ -n "$matches" ]]; then
  printf '%s\n' "$matches"
  exit 1
fi

echo "OK: zero ${NEEDLE} references in crates/ and tests/"
exit 0
