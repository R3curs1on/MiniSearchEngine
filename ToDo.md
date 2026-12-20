# MiniSearch Engine Roadmap

## Project goal and guardrails

Build a small search engine for a few hundred thousand pages across multiple sites. Keep the crawler, page store, indexer, and search API independently runnable. Prefer the existing stack and add infrastructure only when there is a specific problem it solves. Target a few weeks of part-time work without displacing DSA study time.

- [x] Keep a short design note for significant choices: what was chosen, what was rejected, and what broke.
- [x] Record operational limits and known gaps alongside each milestone.

## Phase 0 - Correctness and measurement

### Fix known issues

- [x] Load Python `.env` configuration from the repository root.
- [x] Build replacement index tables separately and atomically swap them in only after a successful build.
- [x] Share stopwords between the Python indexer and JavaScript query tokenizer, with a parity test.
- [x] Add a regression test that `insert_terms()` reads dictionary cursor rows.
- [x] Report database, index, and statistics failures explicitly instead of returning success-shaped defaults.
- [x] Separate the recurring crawl/index job from API startup; preserve data by default and make fresh crawls opt-in.

### Build a quality baseline

- [x] Generate and run an automatic known-article benchmark; report Hit@10 and MRR@10. See [Search Quality Evaluation](./docs/search-quality-evaluation.md).
- [x] Record the first known-article baseline before changing ranking: Hit@10 0.967, MRR@10 0.922. Treat it as a retrieval smoke test, not a full relevance evaluation.
- [x] Preserve benchmark v1 and generate a separate v2 that skips calendar/table and disambiguation boilerplate.
- [x] Measure index build time/memory and search latency on the current corpus; document results and limitations in the README.
- [ ] Repeat performance measurements after the corpus grows beyond the current 120 pages.
- [ ] Later, create a small human-judged query set and measure Precision@10/nDCG@10 if broader relevance evaluation is needed.
- [x] Add focused tests for crawler URL policy, robots decisions, URL normalization, tokenizer parity, and index build failure behavior.

## Phase 1 - Multi-domain crawl foundation

- [x] Support multiple seed URLs rather than only one `--seed`.
- [x] Replace the implicit same-domain restriction with a configured domain allowlist; do not crawl arbitrary external links.
- [x] Apply allowlist checks to discovered links and redirect destinations.
- [x] Normalize URL scheme/host casing, fragments, and default ports before deduplication.
- [x] Remove known tracking parameters while preserving other query parameters and their original order.
- [x] Persist normalized URLs once in the MySQL frontier and follow newly discovered links within the configured depth.
- [x] Keep `robots.txt` checks and per-domain politeness delays.
- [x] Make crawl delays/timeouts configurable and add bounded retries for transient request failures.
- [x] Keep the existing page-count and content-type limits.
- [x] Add URL-depth and streamed response-size limits to reduce crawler traps and memory use.
- [ ] Add near-duplicate detection (SimHash) after a reliable normalized-URL crawl is in place.

## Phase 2 - Useful, bounded page extraction

- [ ] Extend the page store to retain useful retrieval metadata: canonical URL, meta description, headings, language, and available author/publish/modified dates.
- [ ] Store outgoing link records with destination URL and anchor text, while preserving graph edges for PageRank.
- [ ] Optionally extract image URL, `alt` text, caption, and dimensions as metadata; do not download image/video binaries by default.
- [ ] Continue excluding scripts, styles, navigation/boilerplate, video, canvas, and other large or low-value content from indexed text.
- [ ] Add extraction tests using representative HTML fixtures and verify indexer/search use only fields intended for retrieval.

## Phase 3 - Persistent frontier and continuous crawling

- [x] Add a persistent MySQL frontier with normalized URL, host, discovery source, status, attempt count, `next_crawl_at`, and lease expiry.
- [x] Enqueue seeds and allowlisted discovered links; atomically lease due URLs so concurrent workers do not claim the same row.
- [ ] Schedule work per host and persist politeness state across process restarts.
- [x] Store ETag, Last-Modified, content hash, last status, and recrawl time; use conditional requests and skip unchanged page/index work.
- [x] Revisit pages using `next_crawl_at`, with bounded exponential backoff for transient failures and an explicit delay for permanent failures.
- [x] Add a bounded crawler worker command that drains due frontier work and can be run manually or by macOS `launchd`; keep scheduling separate from the crawler implementation.
- [x] Skip page extraction and index rebuilds when a recrawl confirms that page content is unchanged.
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

- [x] Inspect the current dependencies, database, and corpus; choose a local model and vector-storage option.
- [x] Build local passage embeddings with model/revision metadata and an atomically published MySQL generation.
- [x] Add optional hybrid search by combining BM25 and semantic page rankings with reciprocal rank fusion.
- [x] Document that embeddings must be manually rebuilt after page content changes; the scheduled crawl/index job does not refresh them.
- [x] Verify BM25 and hybrid API modes return results with the current semantic index.
- [ ] Verify invalid-mode and missing-semantic-index API errors.
- [ ] Compare BM25 and hybrid against the fixed v2 benchmark; record results without claiming relevance gains until measured.
- [ ] Add RAG last: answer from retrieved passages, cite source pages/passages, and state when sources do not support an answer.

## Infrastructure decision rule

- [ ] Start with MySQL and simple scheduled jobs; add Redis Streams or another queue only when a concrete delivery/retry/throughput need appears.
- [ ] Do not add Kafka, Cassandra, or Kubernetes without a named problem and a design note explaining the tradeoff.
