# MiniSearch Engine

MiniSearch Engine is a full-stack web search system built with Python, MySQL, Node.js, and a browser UI. It crawls a corpus, builds a BM25 inverted index, computes PageRank from the link graph, and serves ranked results with typo correction, autocomplete, and result highlighting.

This repository is designed like a production deliverable rather than a classroom demo:

- Persistent MySQL schema for pages, crawl history, postings, PageRank, and index metadata
- Deterministic reindexing pipeline
- Spell correction and prefix suggestions backed by an in-memory lexicon
- Health and metrics endpoints for operational visibility
- Automated tests for the search utilities, crawler helpers, and tokenizer logic
- Optional local passage embeddings combined with BM25 using reciprocal rank fusion


![Demo Image](./Demo/miniSearchEngine.png)




![Demo GIF](./Demo/miniSearchEngineDemo-2026-04-2.gif)

## Architecture

```text
scripts/python/crawler.py   ->  MySQL crawl_frontier + pages + crawl_log + crawl_edges
scripts/python/indexer.py   ->  MySQL terms + postings + page_rank + index_meta
backend/server.js           ->  Express API + static UI
scripts/node/build_embeddings.js -> local passage embedding and index build
public/index.html           ->  Search interface
```

The search API combines multiple signals at query time:

- BM25 relevance from title and body term frequency
- Title boosting
- PageRank from the crawl graph
- Coverage scoring for multi-term queries
- Phrase and proximity signals
- Spell correction and autocomplete support

## Stack

- Python 3.10+
- Node.js 18+
- MySQL 8+
- Express for the API
- Transformers.js and hnswlib-node for local semantic retrieval
- Vanilla HTML, CSS, and JavaScript for the UI

## Repository Layout

```text
backend/        Express API and shared search helpers
public/         Browser UI
scripts/python/  Crawler, indexer, and MySQL connection helpers
scripts/         End-to-end pipeline and crawl/index job scripts
shared/          Data shared between Python and JavaScript
tests/          JavaScript and Python tests
```

## Getting Started

### 1. Create the database

```sql
CREATE DATABASE search_engine CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'mini_search'@'localhost' IDENTIFIED BY 'change_me';
GRANT ALL PRIVILEGES ON search_engine.* TO 'mini_search'@'localhost';
FLUSH PRIVILEGES;
```

### 2. Configure environment variables

```bash
cp .env.example .env
```

Example `.env`:

```env
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_USER=mini_search
MYSQL_PASSWORD=change_me
MYSQL_DATABASE=search_engine
PORT=3001
```

### 3. Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
npm install
```

## Run the System

### Option A: Step by step

```bash
python3 scripts/python/crawler.py --seed https://en.wikipedia.org/wiki/Main_Page --max 120 --fresh
python3 scripts/python/indexer.py
node backend/server.js
```

Open `http://localhost:3001/index.html`.

To crawl multiple sites, repeat `--seed` and explicitly allow each additional domain:

```bash
python3 scripts/python/crawler.py \
  --seed https://example.com \
  --seed https://another.example \
  --allow-domain example.com \
  --allow-domain another.example \
  --max 120
```

Allowed domains include their subdomains. If `--allow-domain` is omitted, only the seed hostnames are allowed. New URLs and allowlisted links are saved in MySQL, so queued work survives process restarts. Re-running with the same seeds resumes queued work, and completed URLs are revisited when their schedule is due.

URL normalization removes fragments, default ports, and known tracking
parameters (`utm_*`, `fbclid`, `gclid`, and related click IDs). Other query
parameters are preserved in their original order and encoding because they
may select different page content. URLs longer than 2,000 characters are
rejected to fit the persistent URL store.

Crawler safety defaults are a 200-page limit, link depth 5 (seeds are depth 0),
5 MiB per streamed response, a 1-second per-host delay, a 10-second request timeout,
and 2 retries (maximum 5) for transient network failures and server errors.
`--max` limits the number of frontier URLs processed, including failed or
skipped URLs, rather than only successful pages. Responses are read in chunks
and oversized HTML pages are skipped; oversized
`robots.txt` files are denied. Retry
backoff is exponential and capped at 8 seconds; robots denials and other 4xx
responses are not retried. Override these values with `--max`, `--max-depth`,
`--max-response-bytes`, `--politeness-delay`, `--request-timeout`, and
`--retries`.

### Persistent crawl frontier

The crawler creates a `crawl_frontier` table with one row per normalized URL:
URL hash, URL, host, depth, discovery source, status, attempt count,
`next_crawl_at`, ETag, Last-Modified, content hash, last HTTP status, and lease
token/expiry. A worker claims one due row at a time
with an atomic MySQL update. If a worker exits while holding a row, another run
can reclaim it after the five-minute lease expires. This is at-least-once
processing: a crash after saving a page but before finishing its lease may
fetch that URL again. Page and graph writes remain safe to repeat.

The crawler sends conditional requests with saved ETags and Last-Modified
values. A `304 Not Modified` response skips page extraction; otherwise a
matching response-body hash skips extraction and page/graph writes. Successful
pages are scheduled again in 7 days, transient failures use exponential
backoff from 1 minute up to 24 hours, and permanent failures or robots denials
are retried after 30 days. The crawl/index job rebuilds the index only when
page content changes; `FRESH_CRAWL=1` still forces a rebuild after clearing
the corpus.

Per-host delays are enforced by each crawler process. Coordinating those delays
between multiple simultaneous processes and crawl metrics are not implemented
yet.

To build or refresh the optional semantic index after crawling and indexing:

```bash
npm run semantic-index
```

The first run downloads the pinned open-source model into the local model
cache. Page text and query text stay on this machine; neither is sent to an
external inference service.

### Option B: End-to-end pipeline

```bash
npm run pipeline -- https://en.wikipedia.org/wiki/Main_Page 120
```

The pipeline script:

1. Crawls the seed URL
2. Builds a replacement BM25/PageRank index without interrupting searches
3. Starts the API and UI server

The pipeline preserves existing crawl data by default. To deliberately clear it before crawling, use `FRESH_CRAWL=1 npm run pipeline -- <seed-url> <page-limit>`.

For a recurring job, use `npm run crawl-index -- <seed-url> <page-limit>`. It crawls and rebuilds the index only if page content changed, without starting another API process. It also preserves existing crawl data by default; `FRESH_CRAWL=1` is an explicit opt-in and forces an index rebuild.

## Search Experience

The UI exposes:

- Ranked search results with highlighted snippets
- Search suggestions while typing
- Typo correction for near-miss queries
- Recent query history in local storage
- Live corpus stats and runtime metrics

Example request:

```bash
curl "http://localhost:3001/search?q=information%20retrieval&page=1&limit=5"
```

BM25 remains the default. To combine its ranking with semantic passage matches:

```bash
curl "http://localhost:3001/search?q=how%20search%20engines%20rank%20documents&mode=hybrid&limit=5"
```

Hybrid mode needs a built semantic index and returns `503` if it is missing or
unavailable; it does not silently fall back to BM25. Its candidate set is
limited to the top 100 results from each retriever. Search diagnostics include
the selected mode and semantic model.

Example response includes:

- `results` with score breakdowns
- `diagnostics` with the active ranking strategy and parameters
- `matched_terms`, `unmatched_terms`, and correction details
- Pagination metadata

## API Endpoints

- `GET /search?q=<query>&page=1&limit=10`
- `GET /search?q=<query>&mode=hybrid`
- `GET /suggest?q=<prefix>`
- `GET /stats`
- `GET /metrics`
- `GET /health`

## Ranking Model

MiniSearch is intentionally hybrid. It does not rely on a single signal.

1. Query terms are tokenized and stopwords are removed.
   The stopword list is shared from `shared/stopwords.json` by both the indexer and API.
2. Each page is scored with BM25 using separate title and body term frequency.
3. Title matches receive a configurable boost.
4. PageRank contributes authority derived from the crawl graph.
5. Coverage, phrase, and proximity signals improve ranking for multi-term queries.
6. If a query looks misspelled, the lexicon suggests a correction before ranking.

The current ranking parameters are stored in `index_meta` so the API can expose them without hardcoding values in the frontend.

## Local Semantic Retrieval

Semantic retrieval is optional and runs locally. `npm run semantic-index`
splits each page into 120-word passages with 30 words of overlap, creates
384-dimensional embeddings with the pinned
`onnx-community/all-MiniLM-L6-v2-ONNX` model (Apache-2.0), and stores passage
text, model name/revision, and float32 vectors in MySQL. Building happens in
staging tables; the new passage set and its metadata are published together.

At query time, the API loads the active vectors into an in-memory
`hnswlib-node` cosine index on first use, embeds the query on the same machine,
and fuses the top 100 BM25 and semantic page rankings with reciprocal rank
fusion. Multiple matching passages from one page count only once. The existing
BM25 search remains unchanged unless `mode=hybrid` is requested.
If model initialization fails, the failed promise is cleared so a later
request can retry; detailed initialization errors are written to the API log.

For the current 120-page corpus, the build produced 6,174 passages and about
9.0 MiB of raw vector data, before MySQL and HNSW overhead. This keeps
deployment simple—no vector database or paid API—but uses local disk for the
model and RAM to load the vector index. Re-run `npm run semantic-index` after
the indexed page content changes; the scheduled crawl/index job does not
rebuild embeddings automatically. Compare the same fixed query set in both
modes:

```bash
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json \
  --api-url 'http://127.0.0.1:3001/search?mode=hybrid'
```

The automatic known-article benchmark is still only a retrieval smoke test,
not a human relevance judgment.

**Evaluation status:** local index building, direct HNSW retrieval, and BM25
and hybrid API smoke tests have passed. The fixed v2 BM25-versus-hybrid
benchmark has not been run, so there is no evidence that hybrid ranking
improves quality. The benchmark task remains open in `ToDo.md`.

This choice avoids adding a vector service or migrating the current local
MariaDB setup, which does not provide the needed cosine-distance search. The
tradeoff is one native Node dependency and an in-memory HNSW graph; reconsider
database-backed vectors only if measured corpus size or memory use makes this
local index impractical.

## Search Quality Evaluation

The automatic known-article benchmark samples article leads from MySQL and
checks whether the search API finds each source article. It is a quick
retrieval check, not a human-judged measure of overall relevance. With the
Python environment activated, MySQL populated, the index built, and the API
running:

```bash
python scripts/python/evaluate_search.py generate --sample-size 30
python scripts/python/evaluate_search.py evaluate data/search-known-item-v2.json
```

The generator writes version 2 to a separate file and skips short table tokens,
calendar pages, and disambiguation boilerplate. The original
`data/search-known-item.json` remains version 1 and is not overwritten. Keep
each generated dataset fixed when comparing ranking changes. See
[the evaluation guide](./docs/search-quality-evaluation.md) for what the
metrics mean, the limitations, and when human judgments are still needed.

### Local performance snapshot

Measurements on the current MySQL corpus (120 pages, 3.4 MB of body text,
35,799 terms, 130,296 postings, and 58,321 crawl edges):

| Measurement | Result |
| --- | ---: |
| Full index rebuild | 2.38 seconds |
| Indexer maximum resident memory | 123.5 MiB |
| Indexer import-only memory | 31.7 MiB |
| Search API latency, p50 / p95 | 5 / 7 ms |
| Search HTTP latency, v1, 60 requests | 5.73 / 12.09 ms |
| Search HTTP latency, v2, 60 requests | 5.56 / 7.57 ms |
| Candidate posting rows, v1 median / maximum | 184 / 325 |
| Candidate posting rows, v2 median / maximum | 186 / 332 |

These are local measurements, not production capacity claims. Both benchmark
versions contain 30 automatically generated known-article queries; version 1
scored Hit@10 0.967 and MRR@10 0.922, while version 2 scored 1.000 on both.
Version 2 removes date/table and boilerplate queries, so the scores are not a
like-for-like ranking comparison. This small corpus and query set do not
justify index segments or candidate-retrieval changes. The indexer still loads
the corpus into memory, so repeat these measurements as the corpus grows.

## Reindexing Behavior

- `scripts/python/indexer.py` builds replacement tables, then atomically renames them into place after a successful build.
- Searches keep using the previous complete index while replacement tables are being built.
- `pages` and crawl logs remain intact, so you can re-run the crawler and rebuild the index without losing history.
- `index_meta` stores the current tuning values, corpus size, and the active ranking strategy.

## Testing

```bash
npm test
```

This runs:

- `tests/search_utils.test.js`
- Python tests under `tests/test_helpers/`

## Troubleshooting

- If `npm test` cannot find Python, make sure `python3` is installed and available on your `PATH`.
- If the server exits on startup, confirm that `.env` exists and that MySQL credentials are valid.
- If crawl results look stale, rerun the crawler with `--fresh` before reindexing.

## Why This Project Stands Out

- It combines crawling, indexing, ranking, and serving into one coherent system.
- It shows practical search engineering: BM25, PageRank, typo correction, snippets, and autocomplete.
- It includes an operational story with health checks, metrics, and deterministic rebuilds.
- It is documented and tested, which makes it easier to evaluate and maintain.

## Files Worth Reviewing

- `scripts/python/crawler.py`
- `scripts/python/indexer.py`
- `backend/server.js`
- `backend/search_utils.js`
- `public/script.js`
- `public/style.css`
