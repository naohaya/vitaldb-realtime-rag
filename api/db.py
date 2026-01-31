import os
from sqlalchemy import create_engine, text

PG_DSN = os.getenv("PG_DSN", "postgresql+psycopg://rag:rag@localhost:5432/ragdb")
engine = create_engine(PG_DSN, pool_pre_ping=True)

# cosine distance in pgvector: <=> (smaller is more similar)
SEARCH_SQL = text("""
SELECT caseid, window_start, window_end, features_json, (embedding <=> :qvec) AS dist
FROM window_embeddings
ORDER BY embedding <=> :qvec
LIMIT :k;
""")
