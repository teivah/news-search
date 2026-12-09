// Package ingest polls the curated feeds and stores their new articles,
// embedded, in one pass: download the feeds that changed (see poller),
// drop known URLs, embed, insert.
package ingest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mmcdole/gofeed"
	"golang.org/x/net/html"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/voyage"
)

const (
	userAgent = "news-search/0.1 (+https://github.com/teivah/news-search)"

	feedConcurrency = 32
	feedTimeout     = 20 * time.Second
	// maxFeedBytes caps a feed's size; the largest in Sources is about 1 MB.
	maxFeedBytes = 16 << 20
	// embedBatch is how many articles go to Voyage, then to Postgres, at
	// once. A failed batch stores nothing, so its articles are still new on
	// the next pass.
	embedBatch = 128
	// maxSummaryRunes caps a summary: some feeds carry the whole article
	// in their description.
	maxSummaryRunes = 1000
)

var httpClient = &http.Client{Timeout: feedTimeout}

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
	feeds := newPoller(httpClient, time.Now)
	if err := db.RebuildWords(ctx, pool, db.Articles, db.Words); err != nil {
		slog.Error("words not rebuilt", "err", err)
	}
	for {
		if err := pass(ctx, pool, embedder, feeds); err != nil {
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

func pass(ctx context.Context, pool *pgxpool.Pool, embedder Embedder, feeds *poller) error {
	start := time.Now()
	articles, stats := feeds.poll(ctx, Sources)

	stored, _, err := Store(ctx, pool, embedder, db.Articles, articles)
	if err != nil {
		return err
	}
	if stored > 0 {
		// The new articles' words become ones a query can be corrected to.
		if err := db.RebuildWords(ctx, pool, db.Articles, db.Words); err != nil {
			slog.Error("words not rebuilt", "err", err)
		}
	}
	slog.Info("ingest pass done",
		"feeds_downloaded", stats.Downloaded, "feeds_not_modified", stats.NotModified, "feeds_failed", stats.Failed,
		"feeds_waiting", stats.Waiting, "feeds_disallowed", stats.Disallowed,
		"articles", len(articles), "stored", stored, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

// Download returns the feed at url, as served, whatever was downloaded
// before: the full feed, for a capture.
func Download(ctx context.Context, url string) ([]byte, error) {
	resp, err := get(ctx, httpClient, url, "", "")
	if err != nil {
		return nil, err
	}
	if resp.status != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.status)
	}
	return resp.body, nil
}

// Parse reads an RSS/Atom feed and returns its articles. now is the time
// they were discovered, which dates an article whose feed doesn't.
func Parse(src Source, feed io.Reader, now time.Time) ([]Article, error) {
	parsed, err := gofeed.NewParser().Parse(feed)
	if err != nil {
		return nil, err
	}
	articles := make([]Article, 0, len(parsed.Items))
	for _, item := range parsed.Items {
		if a, ok := toArticle(src, item, now); ok {
			articles = append(articles, a)
		}
	}
	return articles, nil
}

// toArticle maps a feed item to an Article; ok is false for an item
// without a title or a usable link.
func toArticle(src Source, item *gofeed.Item, now time.Time) (Article, bool) {
	title := text(item.Title)
	link, err := canonicalize(item.Link)
	if title == "" || err != nil {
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

// Store embeds and inserts into table the articles whose URL it doesn't
// hold yet, each URL once, in batches of embedBatch. It returns how many
// it stored and how many it couldn't: a batch that fails is logged and
// left out, so its articles are new again the next time.
func Store(ctx context.Context, pool *pgxpool.Pool, embedder Embedder, table string, articles []Article) (stored, failed int, err error) {
	fresh, err := unknown(ctx, pool, table, articles)
	if err != nil {
		return 0, 0, fmt.Errorf("look up known urls: %w", err)
	}
	for len(fresh) > 0 {
		batch := fresh[:min(embedBatch, len(fresh))]
		fresh = fresh[len(batch):]
		if err := storeBatch(ctx, pool, embedder, table, batch); err != nil {
			slog.Error("batch failed", "articles", len(batch), "err", err)
			failed += len(batch)
			continue
		}
		stored += len(batch)
	}
	return stored, failed, nil
}

// unknown returns the articles whose URL table doesn't hold yet, each URL
// once.
func unknown(ctx context.Context, pool *pgxpool.Pool, table string, articles []Article) ([]Article, error) {
	urls := make([]string, len(articles))
	for i, a := range articles {
		urls[i] = a.URL
	}
	rows, err := pool.Query(ctx, `SELECT url FROM `+table+` WHERE url = ANY($1)`, urls)
	if err != nil {
		return nil, err
	}
	known, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(known))
	for _, u := range known {
		seen[u] = true
	}

	var fresh []Article
	for _, a := range articles {
		if !seen[a.URL] {
			seen[a.URL] = true
			fresh = append(fresh, a)
		}
	}
	return fresh, nil
}

// storeBatch embeds a batch and inserts it. Nothing is inserted unless
// the whole batch was embedded.
func storeBatch(ctx context.Context, pool *pgxpool.Pool, embedder Embedder, table string, articles []Article) error {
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
			INSERT INTO `+table+` (url, source, title, summary, published_at, embedding)
			VALUES ($1, $2, $3, $4, $5, $6::vector)
			ON CONFLICT (url) DO NOTHING`,
			a.URL, a.Source, a.Title, a.Summary, a.PublishedAt, db.Vector(embeddings[i]))
	}
	if err := pool.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return nil
}
