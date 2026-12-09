// Package db opens the Postgres pool and applies the schema.
package db

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// The tables holding articles: the live one ingest fills, and eval's
// frozen corpus, which has the same columns. Each has its table of words
// (see RebuildWords).
const (
	Articles     = "articles"
	EvalArticles = "eval_articles"
	Words        = "words"
	EvalWords    = "eval_words"
)

//go:embed schema.sql
var schema string

// Open connects to Postgres and applies schema.sql, which is idempotent.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return pool, nil
}

// RebuildWords replaces the content of the words table with the words of
// the articles table's titles and summaries, each with how many articles
// hold it. It reads every article: fine for a corpus of thousands, to be
// made incremental for a larger one.
func RebuildWords(ctx context.Context, pool *pgxpool.Pool, articles, words string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `DELETE FROM `+words); err != nil {
		return fmt.Errorf("empty %s: %w", words, err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO `+words+` (word, articles)
		SELECT word, ndoc
		FROM ts_stat('SELECT to_tsvector(''simple'', title || '' '' || summary) FROM `+articles+`')`); err != nil {
		return fmt.Errorf("fill %s: %w", words, err)
	}
	return tx.Commit(ctx)
}

// Vector formats v as pgvector's text input, "[1,2,3]", for a parameter
// cast with ::vector.
func Vector(v []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, f := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}
