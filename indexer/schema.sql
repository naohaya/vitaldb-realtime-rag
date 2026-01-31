CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS window_embeddings (
  id BIGSERIAL PRIMARY KEY,
  caseid INT NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  features_json JSONB NOT NULL,
  embedding vector(768) NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(caseid, window_start, window_end)
);

-- pgvector index (cosine)
CREATE INDEX IF NOT EXISTS idx_window_embeddings_vec
  ON window_embeddings
  USING ivfflat (embedding vector_cosine_ops)
  WITH (lists = 100);

CREATE INDEX IF NOT EXISTS idx_window_embeddings_case_time
  ON window_embeddings (caseid, window_start);
