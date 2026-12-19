#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

SEED_URL="${1:-https://en.wikipedia.org/wiki/Main_Page}"
MAX_PAGES="${2:-100}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [[ ! -f ".env" ]]; then
  echo "Missing .env. Copy .env.example to .env and set MySQL credentials."
  exit 1
fi

if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  echo "Missing Python interpreter: ${PYTHON_BIN}"
  exit 1
fi

echo "==> Crawling seed: ${SEED_URL} (max=${MAX_PAGES})"
if [[ "${FRESH_CRAWL:-0}" == "1" ]]; then
  "${PYTHON_BIN}" scripts/python/crawler.py \
    --seed "${SEED_URL}" \
    --max "${MAX_PAGES}" \
    --fresh
else
  "${PYTHON_BIN}" scripts/python/crawler.py \
    --seed "${SEED_URL}" \
    --max "${MAX_PAGES}"
fi

echo "==> Building BM25 index"
"${PYTHON_BIN}" scripts/python/indexer.py
