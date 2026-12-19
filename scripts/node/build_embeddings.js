const crypto = require("crypto");
const { createPool } = require("../../backend/database");
const {
  embedTexts,
  MODEL_NAME,
  MODEL_REVISION,
  VECTOR_DIMENSIONS,
  vectorToBuffer,
} = require("../../backend/semantic_search");

const PAGE_BATCH_SIZE = 100;
const EMBEDDING_BATCH_SIZE = 32;
const PASSAGE_WORDS = 120;
const PASSAGE_OVERLAP_WORDS = 30;

function chunkPage(title, body) {
  const words = String(body || "").split(/\s+/).filter(Boolean);
  const step = PASSAGE_WORDS - PASSAGE_OVERLAP_WORDS;
  const passages = [];

  for (let start = 0; start < words.length; start += step) {
    const text = words.slice(start, start + PASSAGE_WORDS).join(" ");
    if (!text) break;
    passages.push(`${title || ""}\n${text}`.trim());
    if (start + PASSAGE_WORDS >= words.length) break;
  }

  return passages;
}

async function createBuildingTables(pool) {
  await pool.query("DROP TABLE IF EXISTS semantic_passages_building");
  await pool.query("DROP TABLE IF EXISTS semantic_index_meta_building");
  await pool.query(`
    CREATE TABLE semantic_passages_building (
      generation_id CHAR(36) NOT NULL,
      vector_id BIGINT UNSIGNED NOT NULL,
      page_id BIGINT UNSIGNED NOT NULL,
      passage_index INT UNSIGNED NOT NULL,
      passage_text TEXT NOT NULL,
      embedding BLOB NOT NULL,
      model_name VARCHAR(255) NOT NULL,
      model_revision CHAR(40) NOT NULL,
      PRIMARY KEY (generation_id, vector_id),
      KEY idx_semantic_page (generation_id, page_id)
    ) ENGINE=InnoDB
  `);
  await pool.query(`
    CREATE TABLE semantic_index_meta_building (
      id TINYINT UNSIGNED PRIMARY KEY,
      generation_id CHAR(36) NOT NULL,
      model_name VARCHAR(255) NOT NULL,
      model_revision CHAR(40) NOT NULL,
      vector_dimensions SMALLINT UNSIGNED NOT NULL,
      passage_count BIGINT UNSIGNED NOT NULL,
      built_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ) ENGINE=InnoDB
  `);
}

async function insertPassageBatch(pool, generationId, passages, firstVectorId) {
  const texts = passages.map((passage) => passage.text);
  const vectors = await embedTexts(texts);
  const rows = passages.map((passage, index) => [
    generationId,
    firstVectorId + index,
    passage.pageId,
    passage.passageIndex,
    passage.text,
    vectorToBuffer(vectors[index]),
    MODEL_NAME,
    MODEL_REVISION,
  ]);

  await pool.query(
    `
    INSERT INTO semantic_passages_building
      (generation_id, vector_id, page_id, passage_index, passage_text,
       embedding, model_name, model_revision)
    VALUES ?
    `,
    [rows]
  );
  return rows.length;
}

async function publishTables(pool) {
  const [tableRows] = await pool.query("SHOW TABLES");
  const tableNames = new Set(tableRows.map((row) => Object.values(row)[0]));
  const renames = [];

  for (const table of ["semantic_passages", "semantic_index_meta"]) {
    await pool.query(`DROP TABLE IF EXISTS ${table}_previous`);
    if (tableNames.has(table)) {
      renames.push(`${table} TO ${table}_previous`);
    }
    renames.push(`${table}_building TO ${table}`);
  }

  await pool.query(`RENAME TABLE ${renames.join(", ")}`);
  await pool.query("DROP TABLE IF EXISTS semantic_passages_previous");
  await pool.query("DROP TABLE IF EXISTS semantic_index_meta_previous");
}

async function buildSemanticIndex() {
  const pool = createPool();
  const generationId = crypto.randomUUID();
  let vectorCount = 0;
  let lastPageId = 0;

  try {
    await createBuildingTables(pool);

    while (true) {
      const [pages] = await pool.query(
        `
        SELECT id, title, body_text
        FROM pages
        WHERE id > ?
        ORDER BY id
        LIMIT ?
        `,
        [lastPageId, PAGE_BATCH_SIZE]
      );
      if (pages.length === 0) break;
      lastPageId = Number(pages[pages.length - 1].id);

      const passages = [];
      for (const page of pages) {
        const pagePassages = chunkPage(page.title, page.body_text);
        pagePassages.forEach((text, passageIndex) => {
          passages.push({
            pageId: Number(page.id),
            passageIndex,
            text,
          });
        });
      }

      for (let start = 0; start < passages.length; start += EMBEDDING_BATCH_SIZE) {
        const batch = passages.slice(start, start + EMBEDDING_BATCH_SIZE);
        vectorCount += await insertPassageBatch(
          pool,
          generationId,
          batch,
          vectorCount
        );
      }

      console.log(`Embedded pages through ID ${lastPageId}.`);
    }

    await pool.query(
      `
      INSERT INTO semantic_index_meta_building
        (id, generation_id, model_name, model_revision,
         vector_dimensions, passage_count)
      VALUES (1, ?, ?, ?, ?, ?)
      `,
      [
        generationId,
        MODEL_NAME,
        MODEL_REVISION,
        VECTOR_DIMENSIONS,
        vectorCount,
      ]
    );
    await publishTables(pool);
    console.log(`Published ${vectorCount} passages using ${MODEL_NAME}.`);
  } finally {
    await pool.end();
  }
}

if (require.main === module) {
  buildSemanticIndex().catch((error) => {
    console.error("Semantic index build failed:", error.message);
    process.exitCode = 1;
  });
}

module.exports = { buildSemanticIndex, chunkPage };
