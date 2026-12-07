CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS articles (
    id            bigserial PRIMARY KEY,
    url           text NOT NULL UNIQUE,
    source        text NOT NULL,
    title         text NOT NULL,
    summary       text NOT NULL,
    published_at  timestamptz NOT NULL,
    discovered_at timestamptz NOT NULL DEFAULT now(),
    tsv           tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('english', title), 'A') ||
        setweight(to_tsvector('english', summary), 'B')
    ) STORED,
    embedding     vector(1024) NOT NULL
);

CREATE INDEX IF NOT EXISTS articles_tsv_idx ON articles USING gin (tsv);
CREATE INDEX IF NOT EXISTS articles_embedding_idx ON articles USING hnsw (embedding vector_cosine_ops);
