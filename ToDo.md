# MiniSearch Engine Roadmap

## Project goal and guardrails

Build a small search engine for a few hundred thousand pages across multiple sites. Keep the crawler, page store, indexer, and search API independently runnable. Prefer the existing stack and add infrastructure only when there is a specific problem it solves. Target a few weeks of part-time work without displacing DSA study time.

- [ ] Keep a short design note for significant choices: what was chosen, what was rejected, and what broke.
- [ ] Record operational limits and known gaps alongside each milestone.

## Phase 0 - Correctness and measurement

### Fix known issues

- [ ] Fix Python `.env` discovery: `scripts/python/db.py` currently checks `scripts/.env`, but project configuration lives at the repository root.
- [ ] Make index rebuilds failure-safe: `scripts/python/indexer.py` currently drops live index tables before building replacements.
- [ ] Align the Python indexer and JavaScript query tokenizer, including stopwords; add parity tests for shared query terms.
- [ ] Add a regression test for `insert_terms()` using dictionary cursor rows; the cursor fix is already present in the implementation.
- [ ] Surface database, index, and stats failures explicitly instead of silently returning defaults or empty-looking results.
- [ ] Separate the recurring crawl/index job from API startup; ensure scheduled runs never use `--fresh` by default or start duplicate API servers.

### Build a quality baseline

- [ ] Create a labelled query set with relevant pages for each query.
- [ ] Measure baseline ranking quality (for example, Precision@10 and nDCG@10) before changing retrieval.
- [ ] Add focused tests for crawler URL policy, robots decisions, URL normalization, tokenizer parity, and index build failure behavior.

## Phase 1 - Multi-domain crawl foundation

- [ ] Support multiple seed URLs rather than only one `--seed`.
- [ ] Replace the implicit same-domain restriction with a configured domain allowlist; do not crawl arbitrary external links.
- [ ] Apply allowlist checks to discovered links and redirect destinations.
- [ ] Normalize URLs consistently (scheme/host casing, fragments, default ports, and tracking/query parameters where appropriate) before deduplication.
- [ ] Preserve breadth-first traversal with `collections.deque`, deduplicate queued/visited URLs, and ensure already-known pages can still contribute newly discovered links.
- [ ] Keep `robots.txt` checks and per-domain politeness delays; make limits configurable and handle request failures/retries without busy looping.
- [ ] Add page, URL-depth, response-size, and content-type limits to reduce crawler traps and memory use.
- [ ] Add near-duplicate detection (SimHash) after a reliable normalized-URL crawl is in place.

## Phase 2 - Useful, bounded page extraction

- [ ] Extend the page store to retain useful retrieval metadata: canonical URL, meta description, headings, language, and available author/publish/modified dates.
- [ ] Store outgoing link records with destination URL and anchor text, while preserving graph edges for PageRank.
- [ ] Optionally extract image URL, `alt` text, caption, and dimensions as metadata; do not download image/video binaries by default.
- [ ] Continue excluding scripts, styles, navigation/boilerplate, video, canvas, and other large or low-value content from indexed text.
- [ ] Add extraction tests using representative HTML fixtures and verify indexer/search use only fields intended for retrieval.

## Phase 3 - Persistent frontier and continuous crawling

- [ ] Add a persistent URL frontier in MySQL with normalized URL, host, discovery source, status, attempt count, `next_crawl_at`, and lease/lock expiry.
- [ ] Enqueue seeds and allowlisted discovered links; claim due URLs safely so concurrent workers do not crawl the same URL.
- [ ] Schedule work per host and persist politeness state across process restarts.
- [ ] Store ETag, Last-Modified, content hash, last status, and recrawl time; use conditional requests and skip unchanged page/index work.
- [ ] Revisit pages using `next_crawl_at`, with bounded exponential backoff for transient failures and appropriate handling for permanent failures.
- [ ] Add a bounded worker/job command that drains due frontier work and can be run manually or by macOS `launchd`; keep scheduling separate from the crawler implementation.
- [ ] Expose crawl status and metrics (queued, due, leased, success/failure, last crawl) so the job can be monitored.

## Phase 4 - Incremental indexing with stale-but-consistent search

- [ ] Stop loading the entire page corpus into memory; read pages in bounded batches or a stable snapshot.
- [ ] Bound search candidate retrieval and avoid loading every posting for broad terms before pagination/ranking.
- [ ] Build each index generation separately while crawlers continue writing page changes.
- [ ] Keep searches on the previous complete generation while a new one builds; atomically publish the new generation only after all segments and metadata are complete.
- [ ] Track changed/deleted pages so incremental indexing can update the active corpus without requiring a destructive full rebuild.
- [ ] Add immutable index segments and background merging when measured scale requires them; preserve atomic publication semantics.
- [ ] Schedule indexing after a change threshold or time interval, independently from crawl workers.
- [ ] Test that failed/interrupted builds leave the previous searchable generation intact and that new generations become visible only when complete.

## Phase 5 - Search quality and result UX

- [x] Replace TF-IDF-only ranking with BM25.
- [x] Add field boosting (title > body).
- [x] Replace `page_rank = log(length)` with graph-based score from crawl link edges.
- [x] Add phrase/proximity boost using stored term positions.
- [x] Add query spelling correction and typo-tolerant ranking.
- [ ] Improve ranking with BM25F across title, body, headings, and selected metadata.
- [ ] Add freshness as a ranking signal and evaluate it against the labelled query set.
- [ ] Rerank only the top 100 candidates with a learned model or cross-encoder, if evaluation justifies the added cost.
- [x] Open a result's exact source URL in a new tab (`target="_blank"` with `rel="noopener"`).
- [ ] Add UI/API tests confirming result URLs remain exact and links open safely.

## Later - Semantic search and RAG

- [ ] Add embeddings only after lexical retrieval has a measured baseline.
- [ ] Combine semantic and BM25 result rankings with reciprocal rank fusion.
- [ ] Evaluate hybrid retrieval against the same labelled query set.
- [ ] Add RAG last: answer from retrieved passages, cite source pages/passages, and state when sources do not support an answer.

## Infrastructure decision rule

- [ ] Start with MySQL and simple scheduled jobs; add Redis Streams or another queue only when a concrete delivery/retry/throughput need appears.
- [ ] Do not add Kafka, Cassandra, or Kubernetes without a named problem and a design note explaining the tradeoff.
