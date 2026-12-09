package eval

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/ingest"
	"github.com/teivah/news-search/internal/search"
)

const (
	// storyPairSimilarity is the cosine similarity from which two of a
	// query's graded articles are put to the judge as a possible same
	// story. Under it, no sampled pair was one, so the pair is taken as
	// different without asking.
	storyPairSimilarity = 0.7

	judgeConcurrency = 8
)

// The question Jev answers about one query and one article.
const gradeInstructions = `A reader typed "query" into a news search engine. Judge how relevant "article" is as a result for that query, from its title, summary and publisher. Judge the topic only: ignore how recent the article is, and how well it is written.`

// gradeLevels describe the grades 0 to 3, lowest first.
var gradeLevels = []string{
	"Irrelevant: the article is about something else.",
	"Related: the article is in the same broad area, but isn't about what the query asks.",
	"Relevant: the article covers the query's subject, though that isn't its main focus, or it covers only part of it.",
	"Highly relevant: the article is squarely about what the query asks.",
}

// The question Jev answers about two articles.
const storyInstructions = `Do "first" and "second" tell the same news story: the same event and the same main facts, so that a reader of one learns little from the other? Answer no for a different angle on the event, a follow-up, an analysis of it, or a different event.`

// Judge is what grades: Jev.
type Judge interface {
	Score(ctx context.Context, state any, instructions string, levels []string) (float64, error)
	YesNo(ctx context.Context, state any, instructions string) (float64, error)
}

type gradeState struct {
	Query   string       `json:"query"`
	Article judgeArticle `json:"article"`
}

type storyState struct {
	First  judgeArticle `json:"first"`
	Second judgeArticle `json:"second"`
}

type judgeArticle struct {
	Title     string `json:"title"`
	Summary   string `json:"summary"`
	Publisher string `json:"publisher"`
}

// RunJudge asks Jev for the judgments the files under dir lack, one
// request each, and adds them: the grade of every article in a query's
// candidates, then whether two articles tell the same story, for the
// pairs worth asking about (see storyPairs). A no-answer query's
// candidates are graded too: one graded good means the corpus does answer
// it. A request that fails is logged and left for the next call.
func RunJudge(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, judge Judge, dir string) error {
	manifest, err := load(ctx, pool, embedder, dir)
	if err != nil {
		return err
	}
	queries, err := readQueries(dir)
	if err != nil {
		return err
	}
	searcher, err := newSearcher(ctx, pool, embedder, manifest, queries)
	if err != nil {
		return err
	}

	grades, err := readGrades(dir)
	if err != nil {
		return err
	}
	if err := gradeArticles(ctx, searcher, judge, queries, grades); err != nil {
		return err
	}
	if err := writeGrades(dir, grades); err != nil {
		return err
	}

	stories, err := readStories(dir)
	if err != nil {
		return err
	}
	if err := judgeStories(ctx, pool, searcher, judge, queries, grades, stories); err != nil {
		return err
	}
	return writeStories(dir, stories)
}

// gradeArticles adds to grades the grade of every candidate that has
// none. A typo query has no grades of its own: it is scored with those of
// the query it misspells.
func gradeArticles(ctx context.Context, searcher *search.Searcher, judge Judge, queries []Query, grades Grades) error {
	type pair struct {
		query   string
		article search.Result
	}
	var pairs []pair
	for _, q := range queries {
		if q.Type == Typo {
			continue
		}
		candidates, err := searcher.Candidates(ctx, q.Query)
		if err != nil {
			return fmt.Errorf("candidates for %q: %w", q.Query, err)
		}
		for _, c := range candidates {
			if _, ok := grades[q.Query][c.URL]; !ok {
				pairs = append(pairs, pair{q.Query, c})
			}
		}
	}

	var mu sync.Mutex
	failed := inParallel(len(pairs), func(i int) error {
		p := pairs[i]
		grade, err := judge.Score(ctx, gradeState{
			Query:   p.query,
			Article: judgeArticle{Title: p.article.Title, Summary: p.article.Summary, Publisher: p.article.Source},
		}, gradeInstructions, gradeLevels)
		if err != nil {
			return fmt.Errorf("grade %q, %s: %w", p.query, p.article.URL, err)
		}
		mu.Lock()
		defer mu.Unlock()
		if grades[p.query] == nil {
			grades[p.query] = make(map[string]float64)
		}
		grades[p.query][p.article.URL] = grade
		return nil
	})
	slog.Info("grades done", "graded", len(pairs)-failed, "failed", failed)
	return nil
}

// judgeStories adds to stories the same-story judgment of every pair
// worth asking about that has none.
func judgeStories(ctx context.Context, pool *pgxpool.Pool, searcher *search.Searcher, judge Judge, queries []Query, grades Grades, stories Stories) error {
	pairs, err := storyPairs(ctx, pool, searcher, queries, grades)
	if err != nil {
		return err
	}
	var missing [][2]string
	urls := make(map[string]bool)
	for pair := range pairs {
		if _, ok := stories[pair]; !ok {
			missing = append(missing, pair)
			urls[pair[0]], urls[pair[1]] = true, true
		}
	}
	articles, err := articlesByURL(ctx, pool, urls)
	if err != nil {
		return err
	}

	var mu sync.Mutex
	failed := inParallel(len(missing), func(i int) error {
		pair := missing[i]
		same, err := judge.YesNo(ctx, storyState{First: articles[pair[0]], Second: articles[pair[1]]}, storyInstructions)
		if err != nil {
			return fmt.Errorf("same story %s, %s: %w", pair[0], pair[1], err)
		}
		mu.Lock()
		defer mu.Unlock()
		stories[pair] = same
		return nil
	})
	slog.Info("same-story judgments done", "judged", len(missing)-failed, "failed", failed)
	return nil
}

// storyPairs returns the pairs of articles whose sameness the metrics
// need: for each query with an answer, its graded articles at least
// storyPairSimilarity similar to each other, and each article the search
// folds under a result with that result.
func storyPairs(ctx context.Context, pool *pgxpool.Pool, searcher *search.Searcher, queries []Query, grades Grades) (map[[2]string]bool, error) {
	pairs := make(map[[2]string]bool)
	for _, q := range queries {
		if q.Type == NoAnswer {
			continue
		}
		urls := make([]string, 0, len(grades[q.GradedAs()]))
		for url := range grades[q.GradedAs()] {
			urls = append(urls, url)
		}
		rows, err := pool.Query(ctx, `
			SELECT a.url, b.url
			FROM `+db.EvalArticles+` a
			JOIN `+db.EvalArticles+` b ON a.url < b.url
			WHERE a.url = ANY($1) AND b.url = ANY($1)
			  AND 1 - (a.embedding <=> b.embedding) >= $2`, urls, storyPairSimilarity)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var a, b string
			if err := rows.Scan(&a, &b); err != nil {
				rows.Close()
				return nil, err
			}
			pairs[pairKey(a, b)] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}

		answer, err := searcher.Search(ctx, q.Query, topK)
		if err != nil {
			return nil, fmt.Errorf("search %q: %w", q.Query, err)
		}
		for _, r := range answer.Results {
			for _, rel := range r.Related {
				pairs[pairKey(r.URL, rel.URL)] = true
			}
		}
	}
	return pairs, nil
}

func articlesByURL(ctx context.Context, pool *pgxpool.Pool, urls map[string]bool) (map[string]judgeArticle, error) {
	list := make([]string, 0, len(urls))
	for url := range urls {
		list = append(list, url)
	}
	rows, err := pool.Query(ctx, `SELECT url, title, summary, source FROM `+db.EvalArticles+` WHERE url = ANY($1)`, list)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	articles := make(map[string]judgeArticle, len(list))
	for rows.Next() {
		var url string
		var a judgeArticle
		if err := rows.Scan(&url, &a.Title, &a.Summary, &a.Publisher); err != nil {
			return nil, err
		}
		articles[url] = a
	}
	return articles, rows.Err()
}

// inParallel calls do(0) to do(n-1), judgeConcurrency at a time, logs the
// calls that fail and returns how many did.
func inParallel(n int, do func(i int) error) (failed int) {
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		sem = make(chan struct{}, judgeConcurrency)
	)
	for i := range n {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := do(i); err != nil {
				slog.Warn("judgment failed", "err", err)
				mu.Lock()
				failed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return failed
}
