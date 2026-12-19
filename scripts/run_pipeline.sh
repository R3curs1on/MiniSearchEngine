#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

SEED_URL="${1:-https://en.wikipedia.org/wiki/Main_Page}"
MAX_PAGES="${2:-100}"

bash scripts/run_crawl_index.sh "${SEED_URL}" "${MAX_PAGES}"

echo "==> Starting API and UI on http://localhost:${PORT:-3001}"
node backend/server.js
