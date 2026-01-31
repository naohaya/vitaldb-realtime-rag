import os
from sqlalchemy import create_engine, text

PG_DSN = os.getenv("PG_DSN", "postgresql+psycopg://rag:rag@localhost:5432/ragdb")
engine = create_engine(PG_DSN, pool_pre_ping=True)

UPSERT_SQL = text("""
INSERT INTO window_embeddings(caseid, window_start, window_end, features_json, embedding)
VALUES (:caseid, :window_start, :window_end, CAST(:features_json AS jsonb), :embedding)
ON CONFLICT (caseid, window_start, window_end)
DO UPDATE SET
  features_json = EXCLUDED.features_json,
  embedding = EXCLUDED.embedding,
  created_at = now();
""")
