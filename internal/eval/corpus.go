package eval

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/ingest"
)

const captureConcurrency = 32

// Capture downloads every feed in ingest.Sources and writes it, gzipped,
// under dir, replacing an earlier capture. The manifest records the time,
// which becomes the corpus's clock. A feed that fails, or isn't a feed, is
// logged and left out.
func Capture(ctx context.Context, dir string) error {
	feeds := filepath.Join(dir, feedsDir)
	if err := os.RemoveAll(feeds); err != nil {
		return err
	}
	if err := os.MkdirAll(feeds, 0o755); err != nil {
		return err
	}

	manifest := Manifest{CapturedAt: time.Now().UTC().Truncate(time.Second)}
	captured := make([]*Feed, len(ingest.Sources))
	var wg sync.WaitGroup
	sem := make(chan struct{}, captureConcurrency)
	for i, src := range ingest.Sources {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			file := filepath.Join(feedsDir, fmt.Sprintf("%02d.xml.gz", i+1))
			body, err := ingest.Download(ctx, src.URL)
			if err == nil {
				// A site sometimes answers 200 with an error page: only
				// what parses as a feed is kept.
				_, err = ingest.Parse(src, bytes.NewReader(body), manifest.CapturedAt)
			}
			if err == nil {
				err = writeGzip(filepath.Join(dir, file), body)
			}
			if err != nil {
				slog.Warn("feed not captured", "source", src.Name, "url", src.URL, "err", err)
				return
			}
			captured[i] = &Feed{Source: src.Name, URL: src.URL, File: file}
		}()
	}
	wg.Wait()

	for _, f := range captured {
		if f != nil {
			manifest.Feeds = append(manifest.Feeds, *f)
		}
	}
	if err := writeJSON(filepath.Join(dir, manifestFile), manifest); err != nil {
		return err
	}
	slog.Info("capture done", "feeds", len(manifest.Feeds), "of", len(ingest.Sources), "captured_at", manifest.CapturedAt)
	return nil
}

func writeGzip(path string, data []byte) error {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0o644)
}

// load makes eval_articles hold the capture under dir, through ingest's
// own parsing and storing, and returns the capture. It does nothing if
// the table already holds that capture.
func load(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, dir string) (Manifest, error) {
	manifest, err := readManifest(dir)
	if err != nil {
		return Manifest{}, fmt.Errorf("read manifest (run the capture first): %w", err)
	}

	var loaded time.Time
	err = pool.QueryRow(ctx, `SELECT captured_at FROM eval_corpus`).Scan(&loaded)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return Manifest{}, err
	}
	if err == nil && loaded.Equal(manifest.CapturedAt) {
		return manifest, nil
	}

	slog.Info("loading the corpus", "captured_at", manifest.CapturedAt)
	if _, err := pool.Exec(ctx, `TRUNCATE eval_corpus, `+db.EvalArticles); err != nil {
		return Manifest{}, err
	}
	var articles []ingest.Article
	for _, feed := range manifest.Feeds {
		items, err := parseFeed(dir, feed, manifest.CapturedAt)
		if err != nil {
			return Manifest{}, fmt.Errorf("%s: %w", feed.File, err)
		}
		articles = append(articles, items...)
	}
	stored, failed, err := ingest.Store(ctx, pool, embedder, db.EvalArticles, articles)
	if err != nil {
		return Manifest{}, err
	}
	if failed > 0 {
		return Manifest{}, fmt.Errorf("%d articles couldn't be stored; run again", failed)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO eval_corpus (captured_at) VALUES ($1)`, manifest.CapturedAt); err != nil {
		return Manifest{}, err
	}
	slog.Info("corpus loaded", "articles", stored)
	return manifest, nil
}

func parseFeed(dir string, feed Feed, capturedAt time.Time) ([]ingest.Article, error) {
	f, err := os.Open(filepath.Join(dir, feed.File))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return ingest.Parse(ingest.Source{Name: feed.Source, URL: feed.URL}, zr, capturedAt)
}
