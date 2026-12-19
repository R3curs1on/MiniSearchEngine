// server.js - Express Search API (MySQL version)

const express = require("express");
const cors = require("cors");
const path = require("path");
const { createPool } = require("./database");

const {
  tokenize,
  highlight,
  buildLexicon,
  correctTerms,
  computePositionalSignals,
  reciprocalRankFusion,
} = require("./search_utils");
const {
  MAX_SEMANTIC_CANDIDATES,
  MODEL_NAME,
  searchPassages,
} = require("./semantic_search");

const ROOT_DIR = path.join(__dirname, "..");
const PUBLIC_DIR = path.join(ROOT_DIR, "public");

function requiredNumber(rowsByKey, key) {
  const value = rowsByKey.get(key)?.value_num;
  const number = Number(value);
  if (value === null || value === undefined || !Number.isFinite(number)) {
    throw new Error(`Missing or invalid index setting: ${key}`);
  }
  return number;
}

const app = express();
const PORT = Number(process.env.PORT || 3001);
const bootTime = Date.now();

const pool = createPool();

let rankingConfigCache = {
  expiresAt: 0,
  value: null,
};

let lexiconCache = {
  expiresAt: 0,
  value: null,
};

app.use(cors());
app.use(express.json());
app.use(express.static(PUBLIC_DIR));

/**
 * Build the structured diagnostics block returned by the search endpoint.
 */
function createSearchDiagnostics(ranking, requestedTerms, correction) {
  return {
    strategy: ranking.strategy,
    params: {
      k1: ranking.k1,
      b: ranking.b,
      title_boost: ranking.titleBoost,
      page_rank_weight: ranking.pageRankWeight,
      coverage_weight: ranking.coverageWeight,
      phrase_weight: ranking.phraseWeight,
      proximity_weight: ranking.proximityWeight,
      avg_doc_len: ranking.avgDocLen,
    },
    requested_terms: requestedTerms,
    search_terms: correction.terms,
    correction_applied: correction.applied,
    corrected_query: correction.applied ? correction.correctedQuery : null,
    corrections: correction.corrections,
    matched_terms: [],
    unmatched_terms: [],
    candidate_pool: 0,
  };
}

/**
 * Shape a search response consistently across empty and populated result sets.
 */
function buildSearchResponse({ rawQuery, searchQuery, total, page, limit, started, diagnostics, results }) {
  return {
    query: rawQuery,
    search_query: searchQuery,
    total,
    page,
    limit,
    took_ms: Date.now() - started,
    diagnostics,
    results,
  };
}

/**
 * Load ranking tunables from MySQL with a short in-memory cache.
 */
async function loadRankingConfig(force = false) {
  const now = Date.now();
  if (!force && rankingConfigCache.expiresAt > now) return rankingConfigCache.value;

  const [rows] = await pool.query(
    `
    SELECT key_name, value_num, value_text
    FROM index_meta
    WHERE key_name IN (
      'ranking_strategy',
      'bm25_k1',
      'bm25_b',
      'title_boost',
      'page_rank_weight',
      'coverage_weight',
      'phrase_weight',
      'proximity_weight',
      'avg_doc_len'
    )
    `
  );

  const map = new Map(rows.map((row) => [row.key_name, row]));
  const strategy = map.get("ranking_strategy")?.value_text;
  if (!strategy) {
    throw new Error("Missing index setting: ranking_strategy");
  }

  const config = {
    strategy,
    k1: requiredNumber(map, "bm25_k1"),
    b: requiredNumber(map, "bm25_b"),
    titleBoost: requiredNumber(map, "title_boost"),
    pageRankWeight: requiredNumber(map, "page_rank_weight"),
    coverageWeight: requiredNumber(map, "coverage_weight"),
    phraseWeight: requiredNumber(map, "phrase_weight"),
    proximityWeight: requiredNumber(map, "proximity_weight"),
    avgDocLen: Math.max(1, requiredNumber(map, "avg_doc_len")),
  };

  rankingConfigCache = {
    value: config,
    expiresAt: now + 30_000,
  };
  return config;
}

/**
 * Load the autocomplete lexicon from MySQL with a short in-memory cache.
 */
async function loadTermLexicon(force = false) {
  const now = Date.now();
  if (!force && lexiconCache.expiresAt > now) return lexiconCache.value;

  const [rows] = await pool.query(
    `
    SELECT term, doc_freq
    FROM terms
    ORDER BY doc_freq DESC, term ASC
    `
  );
  lexiconCache = {
    value: buildLexicon(rows),
    expiresAt: now + 60_000,
  };
  return lexiconCache.value;
}

async function rankHybridResults(pool, bm25Results, pageMap, query, terms) {
  const semanticPassages = await searchPassages(
    pool,
    query,
    MAX_SEMANTIC_CANDIDATES
  );
  const semanticPages = [];
  const seenPageIds = new Set();
  for (const passage of semanticPassages) {
    const pageId = Number(passage.page_id);
    if (seenPageIds.has(pageId)) continue;
    seenPageIds.add(pageId);
    semanticPages.push({ id: pageId });
  }

  const missingPageIds = semanticPages
    .map((page) => page.id)
    .filter((pageId) => !pageMap.has(pageId));
  if (missingPageIds.length) {
    const placeholders = missingPageIds.map(() => "?").join(",");
    const [pageRows] = await pool.query(
      `
      SELECT p.id, p.url, p.title, p.body_text,
             pr.score AS page_rank, pr.word_count, pr.in_links, pr.out_links
      FROM pages p
      LEFT JOIN page_rank pr ON pr.page_id = p.id
      WHERE p.id IN (${placeholders})
      `,
      missingPageIds
    );
    for (const page of pageRows) {
      pageMap.set(Number(page.id), page);
    }
  }

  const bm25ById = new Map(
    bm25Results.map((result) => [Number(result.id), result])
  );
  const fusedResults = reciprocalRankFusion(
    bm25Results,
    semanticPages,
    MAX_SEMANTIC_CANDIDATES
  );

  return fusedResults.flatMap((fused) => {
    const pageId = Number(fused.id);
    const page = pageMap.get(pageId);
    if (!page) return [];

    const lexicalResult = bm25ById.get(pageId);
    const result = lexicalResult || {
      id: page.id,
      url: page.url,
      title: page.title,
      snippet: highlight(page.body_text || "", terms),
      term_hits: 0,
      coverage: 0,
      signals: {
        bm25: 0,
        page_rank: Number(page.page_rank || 0),
        coverage: 0,
        phrase: 0,
        proximity: 0,
      },
    };

    return [{
      ...result,
      score: Number(fused.score.toFixed(6)),
      signals: {
        ...result.signals,
        reciprocal_rank_fusion: Number(fused.score.toFixed(6)),
        bm25_rank: fused.bm25_rank,
        semantic_rank: fused.semantic_rank,
      },
    }];
  });
}

/**
 * Parse serialized term positions stored in the postings table.
 */
function parsePositions(value) {
  if (!value) return { title: [], body: [] };

  const parsed = typeof value === "string" ? JSON.parse(value) : value;
  return {
    title: Array.isArray(parsed?.title) ? parsed.title.map(Number).filter(Number.isFinite) : [],
    body: Array.isArray(parsed?.body) ? parsed.body.map(Number).filter(Number.isFinite) : [],
  };
}

app.get("/health", async (_req, res) => {
  const started = Date.now();
  try {
    await pool.query("SELECT 1");
    return res.json({
      status: "ok",
      db: "up",
      uptime_s: Number(((Date.now() - bootTime) / 1000).toFixed(1)),
      checked_at: new Date().toISOString(),
      latency_ms: Date.now() - started,
    });
  } catch (error) {
    return res.status(503).json({
      status: "degraded",
      db: "down",
      message: error.message,
      checked_at: new Date().toISOString(),
    });
  }
});

app.get("/search", async (req, res) => {
  const rawQuery = String(req.query.q || "").trim();
  const searchMode = String(req.query.mode || "bm25").toLowerCase();
  const page = Math.max(1, parseInt(req.query.page, 10) || 1);
  const limit = Math.min(20, Math.max(1, parseInt(req.query.limit, 10) || 10));
  const offset = (page - 1) * limit;
  const started = Date.now();

  if (!["bm25", "hybrid"].includes(searchMode)) {
    return res.status(400).json({
      error: "invalid_search_mode",
      message: "mode must be either 'bm25' or 'hybrid'.",
    });
  }

  const requestedTerms = tokenize(rawQuery);
  let ranking;
  let lexicon;
  try {
    ranking = await loadRankingConfig();
    lexicon = await loadTermLexicon();
  } catch (error) {
    console.error("Search index is unavailable:", error.message);
    return res.status(503).json({
      error: "search_index_unavailable",
      message: "Search is temporarily unavailable because the index could not be loaded.",
    });
  }

  const correction = correctTerms(requestedTerms, lexicon);
  const terms = correction.terms;
  const searchQuery = correction.correctedQuery || rawQuery;
  const diagnostics = createSearchDiagnostics(ranking, requestedTerms, {
    ...correction,
    terms,
  });
  diagnostics.search_mode = searchMode;

  if (!rawQuery || !requestedTerms.length) {
    return res.json(
      buildSearchResponse({
        rawQuery,
        searchQuery,
        total: 0,
        page,
        limit,
        started,
        diagnostics,
        results: [],
      })
    );
  }

  try {
    const placeholders = terms.map(() => "?").join(",");
    const [termRows] = await pool.query(
      `SELECT id, term, idf FROM terms WHERE term IN (${placeholders})`,
      terms
    );

    const termMap = new Map(termRows.map((row) => [row.term, row]));
    const termRowById = new Map(termRows.map((row) => [row.id, row]));
    diagnostics.matched_terms = terms.filter((term) => termMap.has(term));
    diagnostics.unmatched_terms = terms.filter((term) => !termMap.has(term));

    const termIds = termRows.map((row) => row.id);
    let candidateRows = [];
    if (termIds.length) {
      [candidateRows] = await pool.query(
        `
        SELECT p.page_id, p.term_id, p.tf_title, p.tf_body, p.freq_title, p.freq_body, p.positions
        FROM postings p
        WHERE p.term_id IN (${termIds.map(() => "?").join(",")})
        `,
        termIds
      );
    }

    diagnostics.candidate_pool = candidateRows.length;
    const results = [];
    const pageMap = new Map();
    if (candidateRows.length) {
      const candidateByPage = new Map();
      for (const row of candidateRows) {
        if (!candidateByPage.has(row.page_id)) candidateByPage.set(row.page_id, []);
        candidateByPage.get(row.page_id).push(row);
      }

      const candidateIds = [...candidateByPage.keys()];
      const pagePlaceholders = candidateIds.map(() => "?").join(",");
      const [pageRows] = await pool.query(
        `
        SELECT p.id, p.url, p.title, p.body_text,
               pr.score AS page_rank, pr.word_count, pr.in_links, pr.out_links
        FROM pages p
        LEFT JOIN page_rank pr ON pr.page_id = p.id
        WHERE p.id IN (${pagePlaceholders})
        `,
        candidateIds
      );
      for (const row of pageRows) {
        pageMap.set(Number(row.id), row);
      }

      for (const [pageId, rows] of candidateByPage.entries()) {
        const page = pageMap.get(Number(pageId));
        if (!page) continue;

        let bm25Sum = 0;
        let coverageHits = 0;
        const positionsByTerm = {};

        rows.forEach((row) => {
          const termRow = termRowById.get(row.term_id);
          if (!termRow) return;

          const freqTitle = Number(row.freq_title || 0);
          const freqBody = Number(row.freq_body || 0);
          if (freqTitle + freqBody > 0) coverageHits += 1;

          const tfTitle = row.tf_title || 0;
          const tfBody = row.tf_body || 0;
          const idf = termRow.idf || 0;

          const docLen = Number(page.word_count || 0) || ranking.avgDocLen;
          const fieldBoost = (tfTitle * ranking.titleBoost) + tfBody;
          const denom = fieldBoost + ranking.k1 * (1 - ranking.b + ranking.b * (docLen / ranking.avgDocLen));
          const bm25 = denom > 0 ? idf * ((fieldBoost * (ranking.k1 + 1)) / denom) : 0;
          bm25Sum += bm25;

          positionsByTerm[termRow.term] = parsePositions(row.positions);
        });

        const coverage = coverageHits / Math.max(terms.length, 1);
        const positional = computePositionalSignals(terms, positionsByTerm);

        const pageRankScore = Number(page.page_rank || 0);
        const score = bm25Sum
          + (ranking.pageRankWeight * pageRankScore)
          + (ranking.coverageWeight * coverage)
          + (ranking.phraseWeight * positional.phraseScore)
          + (ranking.proximityWeight * positional.proximityScore);

        results.push({
          id: page.id,
          url: page.url,
          title: page.title,
          snippet: highlight(page.body_text || "", terms),
          score: Number(score.toFixed(4)),
          term_hits: coverageHits,
          coverage: Number(coverage.toFixed(4)),
          signals: {
            bm25: Number(bm25Sum.toFixed(4)),
            page_rank: Number(pageRankScore.toFixed(4)),
            coverage: Number(coverage.toFixed(4)),
            phrase: Number(positional.phraseScore.toFixed(4)),
            proximity: Number(positional.proximityScore.toFixed(4)),
          },
        });
      }
    }

    results.sort((a, b) => b.score - a.score);
    let rankedResults = results;
    let total = results.length;
    if (searchMode === "hybrid") {
      try {
        rankedResults = await rankHybridResults(
          pool,
          results,
          pageMap,
          rawQuery,
          terms
        );
        total = rankedResults.length;
        diagnostics.semantic_model = MODEL_NAME;
        diagnostics.semantic_candidates = total;
      } catch (error) {
        console.error("Hybrid search is unavailable:", error.message);
        return res.status(503).json({
          error: "semantic_search_unavailable",
          message: "Hybrid search is unavailable; build the local semantic index and try again.",
        });
      }
    }

    const sliced = rankedResults.slice(offset, offset + limit);

    return res.json(
      buildSearchResponse({
        rawQuery,
        searchQuery,
        total,
        page,
        limit,
        started,
        diagnostics,
        results: sliced,
      })
    );
  } catch (error) {
    console.error("Search request failed:", error.message);
    return res.status(500).json({
      error: "search_failed",
      message: "The search request could not be completed.",
    });
  }
});

app.get("/suggest", async (req, res) => {
  const q = String(req.query.q || "").trim().toLowerCase().replace(/[^a-z]/g, "");
  if (q.length < 2) return res.json([]);
  try {
    const lexicon = await loadTermLexicon();
    return res.json(lexicon.trie.suggest(q, 8));
  } catch (error) {
    console.error("Suggestions are unavailable:", error.message);
    return res.status(503).json({
      error: "suggestions_unavailable",
      message: "Suggestions are temporarily unavailable.",
    });
  }
});

/**
 * Return corpus and index statistics for the frontend dashboard.
 */
app.get("/stats", async (_req, res) => {
  try {
    const [[pages]] = await pool.query("SELECT COUNT(*) AS count FROM pages");
    const [[terms]] = await pool.query("SELECT COUNT(*) AS count FROM terms");
    const [[postings]] = await pool.query("SELECT COUNT(*) AS count FROM postings");

    const ranking = await loadRankingConfig();

    return res.json({
      pages: pages.count,
      terms: terms.count,
      postings: postings.count,
      ranking_strategy: ranking.strategy,
      avg_doc_len: ranking.avgDocLen,
    });
  } catch (error) {
    console.error("Index statistics are unavailable:", error.message);
    return res.status(503).json({
      error: "stats_unavailable",
      message: "Index statistics are temporarily unavailable.",
    });
  }
});

/**
 * Return runtime and crawl metrics.
 */
app.get("/metrics", async (_req, res) => {
  try {
    const [[crawlAttempts]] = await pool.query("SELECT COUNT(*) AS count FROM crawl_log");
    const [[crawlSuccess]] = await pool.query("SELECT COUNT(*) AS count FROM crawl_log WHERE status = 200");
    const [[lastCrawl]] = await pool.query("SELECT MAX(crawled_at) AS last_crawled_at FROM crawl_log");
    const [[avgPageRank]] = await pool.query("SELECT AVG(score) AS avg_score FROM page_rank");

    return res.json({
      uptime_s: Number(((Date.now() - bootTime) / 1000).toFixed(1)),
      crawl_attempts: crawlAttempts.count,
      crawl_success: crawlSuccess.count,
      last_crawled_at: lastCrawl.last_crawled_at,
      avg_page_rank: Number(avgPageRank.avg_score || 0),
    });
  } catch (error) {
    return res.status(500).json({
      error: "metrics_failed",
      message: error.message,
    });
  }
});

/**
 * Sleep for a fixed number of milliseconds.
 */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Wait for MySQL to become available before starting the HTTP server.
 */
async function connectWithRetry(retries = 6, delayMs = 1500) {
  let lastError = null;
  for (let attempt = 1; attempt <= retries; attempt += 1) {
    try {
      await pool.query("SELECT 1");
      return;
    } catch (err) {
      lastError = err;
      await sleep(delayMs);
    }
  }
  throw lastError || new Error("Could not connect to MySQL");
}

async function start() {
  try {
    await connectWithRetry();
  } catch (error) {
    console.error("Failed to connect to MySQL:", error.message);
    process.exit(1);
  }

  app.listen(PORT, () => {
    console.log(`API + UI listening on http://localhost:${PORT}`);
  });
}

start();
