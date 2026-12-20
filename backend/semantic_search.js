const { pipeline } = require("@huggingface/transformers");
const { HierarchicalNSW } = require("hnswlib-node");

const MODEL_NAME = "onnx-community/all-MiniLM-L6-v2-ONNX";
const MODEL_REVISION = "aff7a1dc4e8a1ea593e6ea21e95c22ef0a25966f";
const VECTOR_DIMENSIONS = 384;
const MAX_SEMANTIC_CANDIDATES = 100;

let cachedIndex;
let pendingIndexLoad;

function createRetryableLoader(load) {
  let promise;
  return function loadOnce() {
    if (!promise) {
      promise = Promise.resolve()
        .then(load)
        .catch((error) => {
          promise = null;
          throw error;
        });
    }
    return promise;
  };
}

const getExtractor = createRetryableLoader(() =>
  pipeline("feature-extraction", MODEL_NAME, {
    revision: MODEL_REVISION,
    dtype: "fp32",
  })
);

async function embedTexts(texts) {
  if (!Array.isArray(texts) || texts.length === 0) {
    throw new Error("At least one text is required for embedding.");
  }

  const extractor = await getExtractor();
  const output = await extractor(texts, { pooling: "mean", normalize: true });
  if (
    output.dims.length !== 2
    || output.dims[0] !== texts.length
    || output.dims[1] !== VECTOR_DIMENSIONS
  ) {
    throw new Error(
      `Embedding model returned unexpected dimensions: ${output.dims.join("x")}.`
    );
  }

  return texts.map((_, index) => {
    const start = index * VECTOR_DIMENSIONS;
    return Array.from(output.data.slice(start, start + VECTOR_DIMENSIONS));
  });
}

function vectorFromBuffer(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.byteLength !== VECTOR_DIMENSIONS * 4) {
    throw new Error("Stored passage embedding has an invalid byte length.");
  }
  const vector = new Array(VECTOR_DIMENSIONS);
  for (let index = 0; index < VECTOR_DIMENSIONS; index += 1) {
    vector[index] = buffer.readFloatLE(index * 4);
  }
  return vector;
}

function vectorToBuffer(vector) {
  if (!Array.isArray(vector) || vector.length !== VECTOR_DIMENSIONS) {
    throw new Error("Embedding has an invalid number of dimensions.");
  }
  const buffer = Buffer.alloc(VECTOR_DIMENSIONS * 4);
  vector.forEach((value, index) => buffer.writeFloatLE(value, index * 4));
  return buffer;
}

async function buildIndex(pool, metadata) {
  const [rows] = await pool.query(
    `
    SELECT vector_id, page_id, passage_index, passage_text, embedding,
           model_name, model_revision
    FROM semantic_passages
    WHERE generation_id = ?
    ORDER BY vector_id
    `,
    [metadata.generation_id]
  );

  if (rows.length !== Number(metadata.passage_count) || rows.length === 0) {
    throw new Error(
      `Semantic index generation ${metadata.generation_id} has an incomplete or empty passage set.`
    );
  }

  const index = new HierarchicalNSW("cosine", VECTOR_DIMENSIONS);
  index.initIndex(rows.length);
  index.setEf(Math.min(100, rows.length));

  const passagesById = new Map();
  for (const row of rows) {
    if (
      row.model_name !== MODEL_NAME
      || row.model_revision !== MODEL_REVISION
    ) {
      throw new Error("Semantic passage model metadata does not match the query model.");
    }

    const vectorId = Number(row.vector_id);
    index.addPoint(vectorFromBuffer(row.embedding), vectorId);
    passagesById.set(vectorId, {
      page_id: Number(row.page_id),
      passage_index: Number(row.passage_index),
      passage_text: row.passage_text,
    });
  }

  return {
    generationId: metadata.generation_id,
    index,
    passagesById,
    passageCount: rows.length,
  };
}

async function getIndex(pool) {
  const [metadataRows] = await pool.query(
    `
    SELECT generation_id, model_name, model_revision,
           vector_dimensions, passage_count
    FROM semantic_index_meta
    WHERE id = 1
    `
  );
  const metadata = metadataRows[0];
  if (!metadata) {
    throw new Error("Semantic index is not built. Run `npm run semantic-index` first.");
  }
  if (
    metadata.model_name !== MODEL_NAME
    || metadata.model_revision !== MODEL_REVISION
    || Number(metadata.vector_dimensions) !== VECTOR_DIMENSIONS
  ) {
    throw new Error("Semantic index model has changed. Rebuild it with `npm run semantic-index`.");
  }
  if (cachedIndex?.generationId === metadata.generation_id) {
    return cachedIndex;
  }
  if (pendingIndexLoad?.generationId === metadata.generation_id) {
    return pendingIndexLoad.promise;
  }

  const pending = {
    generationId: metadata.generation_id,
    promise: buildIndex(pool, metadata),
  };
  pendingIndexLoad = pending;
  try {
    const loadedIndex = await pending.promise;
    if (pendingIndexLoad === pending) cachedIndex = loadedIndex;
    return loadedIndex;
  } finally {
    if (pendingIndexLoad === pending) pendingIndexLoad = null;
  }
}

async function searchPassages(pool, query, limit = MAX_SEMANTIC_CANDIDATES) {
  const semanticIndex = await getIndex(pool);
  const [queryVector] = await embedTexts([query]);
  const count = Math.min(limit, semanticIndex.passageCount);
  const result = semanticIndex.index.searchKnn(queryVector, count);

  return result.neighbors.map((vectorId, rank) => ({
    ...semanticIndex.passagesById.get(vectorId),
    rank: rank + 1,
  }));
}

module.exports = {
  MAX_SEMANTIC_CANDIDATES,
  MODEL_NAME,
  MODEL_REVISION,
  VECTOR_DIMENSIONS,
  createRetryableLoader,
  embedTexts,
  vectorFromBuffer,
  vectorToBuffer,
  searchPassages,
};
