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

-- Eval's frozen corpus: the same columns and indexes as articles, loaded
-- from the feeds captured under eval/feeds.
CREATE TABLE IF NOT EXISTS eval_articles (LIKE articles INCLUDING ALL);

-- Which capture eval_articles holds: at most one row.
CREATE TABLE IF NOT EXISTS eval_corpus (
    captured_at timestamptz NOT NULL
);

-- The words of the articles' titles and summaries, lowercased and not
-- stemmed, each with how many articles hold it: what a misspelled query
-- word is corrected against. Rebuilt from articles by ingest.
CREATE TABLE IF NOT EXISTS words (
    word     text PRIMARY KEY,
    articles integer NOT NULL
);

-- The same for eval's frozen corpus.
CREATE TABLE IF NOT EXISTS eval_words (LIKE words INCLUDING ALL);
