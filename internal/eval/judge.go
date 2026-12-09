package eval

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/teivah/news-search/internal/ingest"
	"github.com/teivah/news-search/internal/search"
)

const (
	// poolPerList is how many articles each of the three rankings (by
	// keyword score, by similarity, by final score) puts up for judging.
	poolPerList = 20

	judgeConcurrency = 8
)

// The question Jev answers about one query and one article.
const judgeInstructions = `A reader typed "query" into a news search engine. Judge how relevant "article" is as a result for that query, from its title, summary and publisher. Judge the topic only: ignore how recent the article is, and how well it is written.`

// judgeLevels describe the grades 0 to 3, lowest first.
var judgeLevels = []string{
	"Irrelevant: the article is about something else.",
	"Related: the article is in the same broad area, but isn't about what the query asks.",
	"Relevant: the article covers the query's subject, though that isn't its main focus, or it covers only part of it.",
	"Highly relevant: the article is squarely about what the query asks.",
}

type Scorer interface {
	Score(ctx context.Context, state any, instructions string, levels []string) (float64, error)
}

type judgeState struct {
	Query   string       `json:"query"`
	Article judgeArticle `json:"article"`
}

type judgeArticle struct {
	Title     string `json:"title"`
	Summary   string `json:"summary"`
	Publisher string `json:"publisher"`
}

// Judge grades, with one Jev request each, every article in a query's
// pool that has no grade yet, and adds the grades to the file under dir.
// A no-answer query has no pool: its right answer is no result. A request
// that fails is logged and left for the next call.
func Judge(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, scorer Scorer, dir string) error {
	manifest, err := load(ctx, pool, embedder, dir)
	if err != nil {
		return err
	}
	queries, err := readQueries(dir)
	if err != nil {
		return err
	}
	grades, err := readGrades(dir)
	if err != nil {
		return err
	}
	searcher, err := newSearcher(ctx, pool, embedder, manifest, queries)
	if err != nil {
		return err
	}

	type pair struct {
		query   string
		article search.Result
	}
	var pairs []pair
	for _, q := range queries {
		if q.Type == NoAnswer {
			continue
		}
		candidates, err := searcher.Pool(ctx, q.Query, poolPerList)
		if err != nil {
			return fmt.Errorf("pool for %q: %w", q.Query, err)
		}
		for _, c := range candidates {
			if _, ok := grades[q.Query][c.URL]; !ok {
				pairs = append(pairs, pair{q.Query, c})
			}
		}
	}
	slog.Info("judging", "pairs", len(pairs))

	var (
		mu     sync.Mutex
		failed int
		wg     sync.WaitGroup
		sem    = make(chan struct{}, judgeConcurrency)
	)
	for _, p := range pairs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			grade, err := scorer.Score(ctx, judgeState{
				Query:   p.query,
				Article: judgeArticle{Title: p.article.Title, Summary: p.article.Summary, Publisher: p.article.Source},
			}, judgeInstructions, judgeLevels)

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed++
				slog.Warn("judgment failed", "query", p.query, "url", p.article.URL, "err", err)
				return
			}
			if grades[p.query] == nil {
				grades[p.query] = make(map[string]float64)
			}
			grades[p.query][p.article.URL] = grade
		}()
	}
	wg.Wait()

	if err := writeGrades(dir, grades); err != nil {
		return err
	}
	slog.Info("judging done", "graded", len(pairs)-failed, "failed", failed)
	return nil
}
