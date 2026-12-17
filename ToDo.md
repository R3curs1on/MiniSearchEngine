# Search Engine Roadmap

## Current ranking work

Completed:

- [x] Replaced TF-IDF-only ranking with BM25.
- [x] Added field boosting (title > body).
- [x] Replaced `page_rank = log(length)` with graph-based score from crawl link edges.
- [x] Add phrase/proximity boost using stored term positions.
- [x] Add query spelling correction and typo-tolerant ranking.

Next:

- [ ] Add scheduled incremental re-indexing workflow.

## Project goal

Build a small, independently runnable search engine for a few hundred thousand pages across many sites. Keep the system split into a URL frontier, crawler workers, page store, indexer, immutable index segments, and search API. Aim for roughly 4–6 weeks of part-time work; protect DSA study time and add infrastructure only to solve a specific, observed problem.

## Phase 1 — Fix and measure

- [ ] Identify and fix the three known bugs.
- [ ] Create a labelled query set with expected/relevant results.
- [ ] Record a baseline on the query set so ranking and crawl changes can be compared.

## Phase 2 — Continuous multi-domain crawling

- [ ] Crawl multiple domains continuously.
- [ ] Maintain a queue per domain; respect each site's `robots.txt` and rate limits.
- [ ] Normalize URLs, limit pages to avoid crawler traps, and use SimHash to filter near-duplicates.
- [ ] Store `next_crawl_at` per page and revisit pages according to how often they change.
- [ ] Use ETags and content hashes to avoid reprocessing unchanged pages.

## Phase 3 — Queue and immutable index segments

- [ ] Let crawler workers publish fetched/changed pages to a queue (Redis Streams is sufficient to start).
- [ ] Make crawler, page store, indexer, and search API independently runnable.
- [ ] Have the indexer build small immutable segments and atomically swap the active segment set.
- [ ] Merge segments in the background.
- [ ] Allow indexing to lag by minutes, but ensure searches never see a partially built index.

## Later — Ranking, semantic search, and RAG

- [ ] Improve ranking with BM25F, then combine with PageRank and freshness.
- [ ] Rerank only the top 100 candidates with a learned model or cross-encoder.
- [ ] Add embeddings and combine semantic and BM25 results with reciprocal rank fusion.
- [ ] Add RAG last: answer from top passages, cite sources, and say when sources do not support an answer.

## Design notes

- [ ] For each significant design choice, record what was chosen, what was rejected, and what broke.
- [ ] Revisit infrastructure choices only when there is a concrete problem to solve; Kafka, Cassandra, and Kubernetes are not prerequisites.
