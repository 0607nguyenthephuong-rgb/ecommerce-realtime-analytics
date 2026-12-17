CREATE EXTENSION IF NOT EXISTS vector;

-- Embeddings are retained when a product is temporarily not searchable.
CREATE TABLE IF NOT EXISTS reco_product_embedding (
  product_id bigint PRIMARY KEY,
  source_hash text NOT NULL,
  embedding_model text NOT NULL,
  enrichment_model text,
  title text,
  source_description text,
  generated_description text,
  attributes jsonb NOT NULL DEFAULT '{}'::jsonb,
  raw_embedding vector(384) NOT NULL,
  enriched_embedding vector(384),
  catalog_available boolean NOT NULL DEFAULT true,
  is_searchable boolean NOT NULL DEFAULT true,
  lifecycle_state text NOT NULL DEFAULT 'new'
    CHECK (lifecycle_state IN ('new','active','inactive')),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_reco_semantic_active_raw
  ON reco_product_embedding USING hnsw (raw_embedding vector_cosine_ops)
  WHERE is_searchable;
CREATE INDEX IF NOT EXISTS ix_reco_semantic_active_enriched
  ON reco_product_embedding USING hnsw (enriched_embedding vector_cosine_ops)
  WHERE is_searchable AND enriched_embedding IS NOT NULL;

CREATE TABLE IF NOT EXISTS reco_semantic_control (
  id integer PRIMARY KEY CHECK (id=1),
  version text NOT NULL,
  mode text NOT NULL CHECK (mode IN ('raw','enriched')),
  published_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reco_semantic_neighbors (
  index_version text NOT NULL,
  source_item bigint NOT NULL,
  target_item bigint NOT NULL,
  similarity double precision NOT NULL,
  rank integer NOT NULL,
  PRIMARY KEY (index_version,source_item,target_item)
);
CREATE INDEX IF NOT EXISTS ix_reco_semantic_neighbors_seed
  ON reco_semantic_neighbors (index_version,source_item,rank);
