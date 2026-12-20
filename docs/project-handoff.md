# MiniSearch Engine Project Handoff

This file is the detailed checkpoint for continuing the project after the
current AI session. It records what has shipped, what is currently committed,
what remains incomplete, how to verify the current state, and the constraints
that should be preserved.

## Current checkpoint

- Repository: `R3curs1on/MiniSearchEngine`
- Branch: `main`
- Completed and pushed batches: 1–4
- Current batch: 5, local embeddings and hybrid retrieval
- Batch 5 status: implementation, index build, unit tests, and direct semantic
  retrieval smoke test are complete. BM25 and hybrid HTTP smoke tests also
  pass after fixing model-loader retry behavior. The fixed benchmark
  comparison is still not complete. Batch 5 remains partial; do not claim
  hybrid ranking improves search quality yet.
- Next batches: 6, grounded cited-answer endpoint; then 7, end-to-end demo and
  final documentation.

## User requirements to preserve

1. Work through the requested batches in order. Keep each batch isolated in
   its own commit and push.
2. Keep commits short and readable. Do **not** add a Copilot or other AI
   co-author trailer.
3. Keep corpus data and query text local. Do not send corpus data to a hosted
   embedding or generation service. Do not add a paid service or dependency
   without explicit approval.
4. Reuse established libraries for commodity components. Keep custom code
   limited to this project's crawling, integration, ranking, citations, and
   tests.
5. Keep explanations and code simple enough to follow on one read. Document
   important decisions, rejected options, operational limits, and unfinished
   work.
6. Preserve unrelated worktree changes. In particular, `.gitignore` has a
   pre-existing user modification; it was not part of the semantic-search
   change and must not be staged or reverted.

## Architecture

```text
URL frontier -> crawler workers -> MySQL page store -> BM25 indexer
      ^                                                  |
      +----------- discovered URLs / recrawl schedule ---+

MySQL pages -> local passage embedding builder -> semantic vectors in MySQL
                                              -> in-memory HNSW at API query time

Browser UI -> Express search API -> BM25 or BM25 + semantic RRF
```

The existing search stack uses Python for crawling/indexing, MySQL-compatible
storage for pages/frontier/index data, Node.js/Express for the API, and a
vanilla browser UI. Crawling and the API are separate processes. The scheduled
crawl/index job does not start another API server.

## Completed and pushed batches

### Batch 1 — bounded crawler safety

- Commit: `17312d3 Add bounded crawler safety controls`
- Added configurable maximum URL depth, streamed response-byte limit,
  per-host delay, request timeout, and bounded retries with exponential
  backoff.
- Retries cover transient network errors and server failures; robots denials
  and permanent client failures are not retried.
- Added focused tests and updated README/ToDo.

### Batch 2 — persistent URL frontier

- Commit: `8437c88 Add persistent crawl frontier`
- Replaced the process-only URL queue with a MySQL frontier storing normalized
  URL, host, depth, discovery source, status, attempts, due time, and lease
  metadata.
- Workers claim URLs with an atomic lease, so work survives restarts and
  concurrent workers do not claim the same active row.
- Kept allowlist, robots, and politeness checks.
- Added tests and schema/lease documentation. Live MySQL checks found and
  fixed an upsert placeholder mismatch and a due-time timezone mismatch.

### Batch 3 — continuous recrawling

- Commit: `33ed551 Schedule continuous page recrawls`
- Added ETag, Last-Modified, content hash, HTTP status, and recrawl scheduling.
- A `304 Not Modified` response or matching body hash avoids unnecessary page
  extraction/writes.
- Successful pages recur after 7 days; transient errors use exponential
  backoff from 1 minute to 24 hours; permanent failures/robots denials recur
  after 30 days.
- The crawl/index job skips a BM25 rebuild when no content changed.

### Batch 4 — performance snapshot and benchmark v2

- Commit: `884e0af Add filtered search benchmark v2`
- Preserved benchmark v1 at `data/search-known-item.json`; generated filtered
  v2 separately at `data/search-known-item-v2.json`.
- The v2 generator excludes short table tokens, date/calendar pages, and
  disambiguation boilerplate. The v1 and v2 query sets differ, so their scores
  are not a like-for-like ranking comparison.
- Recorded the local corpus and performance snapshot in `README.md`:
  120 pages, 3.4 MB body text, 35,799 terms, 130,296 postings, 58,321 crawl
  edges; full index rebuild 2.38 s; indexer peak RSS 123.5 MiB; API latency
  p50/p95 5/7 ms.
- v1 known-item results: Hit@10 0.967, MRR@10 0.922. v2 results: Hit@10 1.000,
  MRR@10 1.000. These measure known-item retrieval only, not overall
  relevance.
- Measurements did not justify segments or other retrieval optimization at
  this corpus size.

## Batch 5 — local embeddings and hybrid retrieval (partial)

### Design selected

- Model: `onnx-community/all-MiniLM-L6-v2-ONNX`
- Pinned model revision:
  `aff7a1dc4e8a1ea593e6ea21e95c22ef0a25966f`
- Embedding size: 384 float32 values per passage.
- Library choices: Transformers.js for local ONNX inference and
  `hnswlib-node` for local approximate-nearest-neighbor search.
- Storage: MySQL tables for passage text, vector BLOBs, generation metadata,
  model name/revision, and dimensions. The HNSW graph is reconstructed in API
  memory on first semantic query.
- Decision: local MariaDB in this environment does not provide the required
  cosine-distance search. Keeping vectors in the existing DB and using a local
  HNSW graph avoids a new vector service, database migration, hosted inference
  fee, or sending corpus/query text off-device.
- Tradeoff: local disk for the model, RAM for the in-memory graph, a native
  Node dependency, and manual embedding rebuilds after indexed page content
  changes.

### Implemented

- `backend/database.js` centralizes root `.env` loading and MySQL pool setup
  for the API and embedding builder.
- `scripts/node/build_embeddings.js` reads pages in bounded batches, creates
  120-word passages with 30-word overlap, embeds in batches of 32, writes
  staging tables, and atomically publishes the new passage and metadata
  tables.
- `backend/semantic_search.js` loads the pinned model locally, validates
  embedding dimensions and stored model metadata, serializes vectors as
  little-endian float32 BLOBs, and builds/searches an in-memory cosine HNSW
  index. Its generation-aware cache avoids an older pending load overwriting
  a newer generation. A failed model initialization now clears its cached
  promise so a later API request can retry.
- `backend/search_utils.js` adds reciprocal rank fusion (RRF), deduplicating
  repeated semantic passages from the same page.
- `backend/server.js` accepts `mode=bm25` (default) or `mode=hybrid`. Hybrid
  combines up to 100 BM25 pages and 100 semantic pages. Semantic-only pages
  are included. Invalid modes return 400; unavailable/missing semantic index
  returns 503 rather than silently falling back to BM25. Hybrid errors log the
  error object so its underlying cause is visible.
- `npm run semantic-index` builds or refreshes the local passage index.
- README documents setup, resource tradeoffs, no-upload behavior, and the
  manual rebuild requirement.

### Verified

- `npm run semantic-index` built and atomically published 6,174 passages for
  the current 120-page corpus.
- Raw vector data is approximately 9.0 MiB before MySQL/HNSW overhead.
- A direct local semantic query returned valid nearest passages.
- `PATH=".venv/bin:$PATH" npm test` passed: 9 JavaScript tests and 41 Python
  tests before the retry fix. After the retry regression test was added, 10
  JavaScript and 41 Python tests passed.
- `node --check` passed for the changed JavaScript implementation files;
  `git diff --check` passed.
- The first `npm run semantic-index` attempt reported only `fetch failed`.
  A synthetic local embedding succeeded, and rerunning the builder published
  6,174 passages; a subsequent direct query returned 3 passages from 2 pages.
- Root cause of repeated API failures: `getExtractor()` memoized its first
  rejected model-loading promise permanently. Thus one transient model-fetch
  failure made every later hybrid request in that API process fail with the
  same rejection. The precise underlying fetch cause was not logged. The
  loader now clears the promise on rejection; a regression test verifies the
  next call retries and later successful calls are cached.
- Started a temporary API on port 3002 with the fixed code. `/search` returned
  5 BM25 results and 5 hybrid results for `machine learning`; the hybrid
  response included model name and RRF/BM25/semantic-rank signals. The
  temporary server was stopped afterward.

### Not yet verified / partial

- Invalid-mode and missing-semantic-index responses have not been retested
  after the fix.
- The fixed v2 benchmark has **not** been run in both modes. No comparative
  quality claim is supported yet.
- `ToDo.md` marks BM25/hybrid endpoint smoke tests done and leaves API error
  cases and the hybrid-versus-BM25 benchmark unchecked.
- Semantic vectors are not automatically refreshed by `crawl-index`; run
  `npm run semantic-index` manually after page content changes.

## Current Batch 5 verification commands

Activate the project's Python environment before running the full tests:

```bash
PATH=".venv/bin:$PATH" npm test
```

Build/refresh embeddings (first run downloads the pinned model files to the
local cache):

```bash
npm run semantic-index
```

Start the API in a free port, then check BM25 and hybrid modes. Avoid replacing
or killing an API process that is already using the configured port:

```bash
PORT=3001 npm start
curl "http://127.0.0.1:3001/search?q=machine%20learning&mode=bm25&limit=5"
curl "http://127.0.0.1:3001/search?q=machine%20learning&mode=hybrid&limit=5"
curl "http://127.0.0.1:3001/search?q=test&mode=invalid"
```

With the API running and the v2 dataset fixed, compare:

```bash
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json \
  --api-url 'http://127.0.0.1:3001/search?mode=hybrid'
```

Record Hit@10 and MRR@10 in README and the evaluation guide. State that this
is a generated known-item smoke test, not a relevance judgment. Do not rewrite
benchmark v1 or regenerate v2 when comparing modes.

## Remaining requested batches

### Batch 5 follow-up

1. Restart the user's existing API process on port 3001 so it loads the
   retry fix. Do not start a second server on an occupied port.
2. Verify invalid mode returns 400 and absent semantic metadata returns an
   explicit 503.
3. Run the fixed v2 benchmark against BM25 and hybrid. Add measured results
   and limitations to README and `docs/search-quality-evaluation.md`.
4. If hybrid is worse, do not claim an improvement; document what the metrics
   say and leave the retrieval design open for a later measured adjustment.

### Batch 6 — grounded answer endpoint

- Retrieve passages from hybrid search and generate answers only from those
  passages.
- Return citations with the exact source URL and supporting passage.
- If the context does not support an answer, say there is not enough evidence.
- Keep any model credential in environment configuration, never in source.
- Make generation mockable so tests do not require a paid model/API.
- Test valid citations, unsupported questions, and API failures.
- Keep implementation small and document limitations.
- Do not use any paid/external generation service without approval; the
  earlier privacy constraint still applies.

### Batch 7 — end-to-end demo and final docs

- Prepare a concise demo of crawl, BM25/hybrid search, and cited answers.
- Add/update UI/API tests for exact safe source URLs and citations.
- Update README with final setup/run instructions, architecture, measured
  benchmark results, and known limitations.
- Add a short design note listing choices and rejected alternatives.
- Do not add features beyond the demo/documentation scope.

## Other open roadmap items

The authoritative checkbox state is in `ToDo.md`. Significant remaining
engineering includes:

- Near-duplicate detection (SimHash).
- Better page metadata and outgoing-link anchor text extraction.
- Cross-process per-host scheduling/politeness state and crawl metrics.
- Bounded indexer memory and bounded candidate retrieval.
- Immutable index generations/segments only after measured need.
- BM25F/freshness ranking and UI/API safe-link tests.
- A small human-judged query set only if broader relevance claims are needed.
- RAG is intentionally last, after retrieval quality is measured.
- Keep MySQL and simple scheduled jobs unless a concrete queue/service problem
  justifies adding infrastructure; no Kafka, Cassandra, or Kubernetes by
  default.

## Git and working-tree note

The completed work through Batch 4 and the partial Batch 5 implementation are
pushed to `origin/main`. The follow-up fix for a cached rejected model-loader
promise is committed separately as `Retry semantic model loading after fetch
errors`. No Copilot co-author trailer is used. The hybrid-vs-BM25 benchmark
and invalid-mode/missing-index API checks remain open. Do not include the
unrelated `.gitignore` modification in any commit. Before starting another
batch, inspect `git status --short`, `git log --oneline -6`, and the remaining
`ToDo.md` checkboxes.
