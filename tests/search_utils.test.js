const test = require("node:test");
const assert = require("node:assert/strict");
const { chunkPage } = require("../scripts/node/build_embeddings");
const {
  VECTOR_DIMENSIONS,
  createRetryableLoader,
  vectorFromBuffer,
  vectorToBuffer,
} = require("../backend/semantic_search");

const {
  tokenize,
  highlight,
  buildLexicon,
  correctTerms,
  computePositionalSignals,
  reciprocalRankFusion,
} = require("../backend/search_utils");

test("tokenize strips stopwords and punctuation", () => {
  const terms = tokenize("The Quick, Brown fox jumps in the river!");
  assert.deepEqual(terms, ["quick", "brown", "fox", "jumps", "river"]);
});

test("tokenize ignores one-letter words and numbers", () => {
  const terms = tokenize("a b c JavaScript 101 BM25");
  assert.deepEqual(terms, ["javascript", "bm"]);
});

test("highlight marks matched terms and escapes html", () => {
  const html = highlight("alpha <script>x</script> beta", ["beta"]);
  assert.ok(html.includes("<mark>beta</mark>"));
  assert.ok(!html.includes("<script>"));
});

test("lexicon-backed correction fixes close misspellings", () => {
  const lexicon = buildLexicon([
    { term: "python", doc_freq: 42 },
    { term: "pytest", doc_freq: 18 },
    { term: "typhoon", doc_freq: 7 },
  ]);

  const corrected = correctTerms(["pythn", "pyest"], lexicon);

  assert.equal(corrected.applied, true);
  assert.deepEqual(corrected.terms, ["python", "pytest"]);
  assert.equal(corrected.correctedQuery, "python pytest");
});

test("trie suggestions return the strongest prefix matches", () => {
  const lexicon = buildLexicon([
    { term: "python", doc_freq: 50 },
    { term: "pytest", doc_freq: 30 },
    { term: "pyramid", doc_freq: 12 },
    { term: "pycharm", doc_freq: 9 },
  ]);

  assert.deepEqual(lexicon.trie.suggest("py", 3), ["python", "pytest", "pyramid"]);
});

test("positional signals reward phrase and proximity matches", () => {
  const strong = computePositionalSignals(["machine", "learning"], {
    machine: { title: [0], body: [10, 40] },
    learning: { title: [1], body: [11, 41] },
  });
  const weak = computePositionalSignals(["machine", "learning"], {
    machine: { title: [], body: [10] },
    learning: { title: [], body: [28] },
  });

  assert.ok(strong.phraseScore > weak.phraseScore);
  assert.ok(strong.proximityScore > weak.proximityScore);
});

test("reciprocal rank fusion combines rankings and deduplicates semantic pages", () => {
  const fused = reciprocalRankFusion(
    [{ id: 1 }, { id: 2 }],
    [{ page_id: 2 }, { page_id: 3 }, { page_id: 2 }]
  );

  assert.deepEqual(fused.map((result) => result.id), [2, 1, 3]);
  assert.equal(fused[0].bm25_rank, 2);
  assert.equal(fused[0].semantic_rank, 1);
  assert.equal(fused[2].semantic_rank, 2);
});

test("passage chunking keeps a 30-word overlap", () => {
  const words = Array.from({ length: 210 }, (_, index) => `word${index}`);
  const passages = chunkPage("Title", words.join(" "));

  assert.equal(passages.length, 2);
  assert.match(passages[0], /^Title\nword0/);
  assert.ok(passages[0].includes("word119"));
  assert.ok(passages[1].startsWith("Title\nword90 word91"));
  assert.ok(passages[1].endsWith("word209"));
});

test("embedding BLOBs round-trip 384 float32 values in little-endian order", () => {
  const vector = Array.from({ length: VECTOR_DIMENSIONS }, (_, index) => index / 10);
  const buffer = vectorToBuffer(vector);

  assert.equal(buffer.byteLength, VECTOR_DIMENSIONS * 4);
  assert.deepEqual(vectorFromBuffer(buffer), Array.from(Float32Array.from(vector)));
  assert.throws(() => vectorFromBuffer(Buffer.alloc(4)), /invalid byte length/);
});

test("model loader retries after a transient initialization failure", async () => {
  let attempts = 0;
  const extractor = { ready: true };
  const getExtractor = createRetryableLoader(async () => {
    attempts += 1;
    if (attempts === 1) throw new Error("fetch failed");
    return extractor;
  });

  await assert.rejects(getExtractor(), /fetch failed/);
  assert.equal(await getExtractor(), extractor);
  assert.equal(await getExtractor(), extractor);
  assert.equal(attempts, 2);
});
