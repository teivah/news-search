// Package ingest polls the curated feeds and stores their new articles,
// embedded, in one pass: fetch feeds, drop known URLs, embed, insert.
package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mmcdole/gofeed"
	"golang.org/x/net/html"

	"github.com/teivah/news-search/internal/voyage"
)

const (
	userAgent = "news-search/0.1 (+https://github.com/teivah/news-search)"

	feedConcurrency = 32
	feedTimeout     = 20 * time.Second
	// embedBatch is how many articles go to Voyage, then to Postgres, at
	// once. A failed batch stores nothing, so its articles are still new on
	// the next pass.
	embedBatch = 128
	// maxSummaryRunes caps a summary: some feeds carry the whole article
	// in their description.
	maxSummaryRunes = 1000
)

type Embedder interface {
	Embed(ctx context.Context, inputType string, inputs []string) ([][]float32, error)
}

type Article struct {
	URL         string
	Source      string
	Title       string
	Summary     string
	PublishedAt time.Time
}

// Run does a pass, then one every interval until ctx is done. An interval
// of 0 does a single pass.
func Run(ctx context.Context, pool *pgxpool.Pool, embedder Embedder, interval time.Duration) error {
	for {
		if err := pass(ctx, pool, embedder); err != nil {
			slog.Error("ingest pass failed", "err", err)
		}
		if interval == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

func pass(ctx context.Context, pool *pgxpool.Pool, embedder Embedder) error {
	start := time.Now()
	articles := fetchAll(ctx, Sources, start)

	fresh, err := unknown(ctx, pool, articles)
	if err != nil {
		return fmt.Errorf("look up known urls: %w", err)
	}

	stored := 0
	for len(fresh) > 0 {
		batch := fresh[:min(embedBatch, len(fresh))]
		fresh = fresh[len(batch):]
		if err := store(ctx, pool, embedder, batch); err != nil {
			slog.Error("batch failed, its articles wait for the next pass", "articles", len(batch), "err", err)
			continue
		}
		stored += len(batch)
	}
	slog.Info("ingest pass done", "fetched", len(articles), "stored", stored, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

// fetchAll fetches every source, at most feedConcurrency at a time, and
// returns their articles with each URL once. A failing feed is logged and
// skipped.
func fetchAll(ctx context.Context, sources []Source, now time.Time) []Article {
	var (
		mu       sync.Mutex
		articles []Article
		seen     = make(map[string]bool)
		wg       sync.WaitGroup
		sem      = make(chan struct{}, feedConcurrency)
	)
	for _, src := range sources {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			items, err := fetchFeed(ctx, src, now)
			if err != nil {
				slog.Warn("feed failed", "source", src.Name, "url", src.URL, "err", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			for _, a := range items {
				if !seen[a.URL] {
					seen[a.URL] = true
					articles = append(articles, a)
				}
			}
		}()
	}
	wg.Wait()
	return articles
}

func fetchFeed(ctx context.Context, src Source, now time.Time) ([]Article, error) {
	ctx, cancel := context.WithTimeout(ctx, feedTimeout)
	defer cancel()

	parser := gofeed.NewParser()
	parser.UserAgent = userAgent
	feed, err := parser.ParseURLWithContext(src.URL, ctx)
	if err != nil {
		return nil, err
	}

	articles := make([]Article, 0, len(feed.Items))
	for _, item := range feed.Items {
		if a, ok := toArticle(src, item, now); ok {
			articles = append(articles, a)
		}
	}
	return articles, nil
}

// toArticle maps a feed item to an Article; ok is false for an item
// without a title or a link.
func toArticle(src Source, item *gofeed.Item, now time.Time) (Article, bool) {
	title := text(item.Title)
	link := strings.TrimSpace(item.Link)
	if title == "" || link == "" {
		return Article{}, false
	}
	return Article{
		URL:         link,
		Source:      src.Name,
		Title:       title,
		Summary:     truncate(text(item.Description), maxSummaryRunes),
		PublishedAt: publishedAt(item, now),
	}, true
}

// publishedAt is the item's publish date, else its update date. An item
// with neither, or dated in the future, gets now, the time it was
// discovered.
func publishedAt(item *gofeed.Item, now time.Time) time.Time {
	for _, t := range []*time.Time{item.PublishedParsed, item.UpdatedParsed} {
		if t != nil && !t.After(now) {
			return *t
		}
	}
	return now
}

// text strips HTML tags and entities from s and collapses its whitespace.
func text(s string) string {
	var b strings.Builder
	z := html.NewTokenizer(strings.NewReader(s))
	for {
		switch z.Next() {
		case html.ErrorToken:
			return strings.Join(strings.Fields(b.String()), " ")
		case html.TextToken:
			b.Write(z.Text())
			b.WriteByte(' ')
		}
	}
}

func truncate(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	return string([]rune(s)[:maxRunes])
}

// unknown returns the articles whose URL isn't stored yet.
func unknown(ctx context.Context, pool *pgxpool.Pool, articles []Article) ([]Article, error) {
	urls := make([]string, len(articles))
	for i, a := range articles {
		urls[i] = a.URL
	}
	rows, err := pool.Query(ctx, `SELECT url FROM articles WHERE url = ANY($1)`, urls)
	if err != nil {
		return nil, err
	}
	known, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	isKnown := make(map[string]bool, len(known))
	for _, u := range known {
		isKnown[u] = true
	}

	var fresh []Article
	for _, a := range articles {
		if !isKnown[a.URL] {
			fresh = append(fresh, a)
		}
	}
	return fresh, nil
}

// store embeds a batch and inserts it. Nothing is inserted unless the
// whole batch was embedded.
func store(ctx context.Context, pool *pgxpool.Pool, embedder Embedder, articles []Article) error {
	inputs := make([]string, len(articles))
	for i, a := range articles {
		inputs[i] = a.Title + "\n" + a.Summary
	}
	embeddings, err := embedder.Embed(ctx, voyage.InputDocument, inputs)
	if err != nil {
		return fmt.Errorf("embed: %w", err)
	}

	batch := &pgx.Batch{}
	for i, a := range articles {
		batch.Queue(`
			INSERT INTO articles (url, source, title, summary, published_at, embedding)
			VALUES ($1, $2, $3, $4, $5, $6::vector)
			ON CONFLICT (url) DO NOTHING`,
			a.URL, a.Source, a.Title, a.Summary, a.PublishedAt, vectorLiteral(embeddings[i]))
	}
	if err := pool.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return nil
}

// vectorLiteral formats v as pgvector's text input, "[1,2,3]".
func vectorLiteral(v []float32) string {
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
