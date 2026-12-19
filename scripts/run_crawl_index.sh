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

CRAWL_ARGS=(--seed "${SEED_URL}" --max "${MAX_PAGES}")
if [[ "${FRESH_CRAWL:-0}" == "1" ]]; then
  CRAWL_ARGS+=(--fresh)
fi

echo "==> Crawling seed: ${SEED_URL} (max=${MAX_PAGES})"
CHANGED_PAGES="$("${PYTHON_BIN}" scripts/python/crawler.py "${CRAWL_ARGS[@]}")"
if [[ ! "${CHANGED_PAGES}" =~ ^[0-9]+$ ]]; then
  echo "Crawler did not return a valid changed-page count." >&2
  exit 1
fi

if [[ "${CHANGED_PAGES}" -eq 0 && "${FRESH_CRAWL:-0}" != "1" ]]; then
  echo "==> No page content changed; skipping index rebuild"
  exit 0
fi

echo "==> Building BM25 index for ${CHANGED_PAGES} changed pages"
"${PYTHON_BIN}" scripts/python/indexer.py
