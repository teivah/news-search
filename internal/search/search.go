// Package search answers a query with the most relevant, freshest
// articles: a keyword search and a vector search over the same table,
// merged on their scores.
package search

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/voyage"
)

const (
	// candidatesPerList is how many articles each of the two searches
	// contributes.
	candidatesPerList = 50

	// relevance = semanticWeight × semantic + lexicalWeight × lexical.
	semanticWeight = 0.5
	lexicalWeight  = 0.5

	// score = relevanceWeight × relevance + freshnessWeight × freshness.
	relevanceWeight = 0.7
	freshnessWeight = 0.3

	// minSemantic is the similarity an article without any keyword match
	// needs to be a result: below it, the article is only the closest of a
	// table that holds nothing on the query.
	minSemantic = 0.4

	// storySimilarity is the cosine similarity from which two articles are
	// the same story told twice: the lower-scored one is folded under the
	// other as related coverage. On pairs from different publishers, every
	// sampled pair at 0.85 or above was the same story; below, some aren't.
	storySimilarity = 0.85

	// freshness is 1 at publication and halves every freshnessHalfLife.
	freshnessHalfLife = 12 * time.Hour
)

type Embedder interface {
	Embed(ctx context.Context, inputType string, inputs []string) ([][]float32, error)
}

type Searcher struct {
	pool     *pgxpool.Pool
	embedder Embedder
	table    string
	now      func() time.Time
	// ungrouped turns story grouping off: every article is its own result.
	ungrouped bool
}

// New returns a Searcher over the live articles, as of now.
func New(pool *pgxpool.Pool, embedder Embedder) *Searcher {
	return NewOver(pool, embedder, db.Articles, time.Now)
}

// NewOver returns a Searcher over the articles in table, as of now():
// eval searches its frozen corpus as of the time it was captured.
func NewOver(pool *pgxpool.Pool, embedder Embedder, table string, now func() time.Time) *Searcher {
	return &Searcher{pool: pool, embedder: embedder, table: table, now: now}
}

type Result struct {
	Title       string    `json:"title"`
	URL         string    `json:"url"`
	Source      string    `json:"source"`
	Summary     string    `json:"summary"`
	PublishedAt time.Time `json:"published_at"`
	Score       float64   `json:"score"`
	Scores      Scores    `json:"scores"`
	// Related are the other articles telling this result's story, best
	// score first: the result is the best-scored of them all.
	Related []Related `json:"related"`

	embedding []float32
}

// Related is an article folded under a result that tells the same story.
type Related struct {
	Title       string    `json:"title"`
	URL         string    `json:"url"`
	Source      string    `json:"source"`
	PublishedAt time.Time `json:"published_at"`
}

// Scores are the parts a result's Score is made of, each between 0 and 1.
type Scores struct {
	// Lexical is the article's keyword score over the query's best one; 0
	// for an article the keyword search didn't return.
	Lexical float64 `json:"lexical"`
	// Semantic is the cosine similarity of the query and the article.
	Semantic  float64 `json:"semantic"`
	Relevance float64 `json:"relevance"`
	Freshness float64 `json:"freshness"`
}

// candidate is an article either search returned, with its raw scores.
type candidate struct {
	id          int64
	title       string
	url         string
	source      string
	summary     string
	publishedAt time.Time
	semantic    float64
	lexicalRank float64
	embedding   []float32
}

// Ungrouped returns a copy of s that doesn't fold articles into stories,
// for eval to measure what grouping changes.
func (s *Searcher) Ungrouped() *Searcher {
	c := *s
	c.ungrouped = true
	return &c
}

// Search returns the limit best stories for query: each result is a
// story's best article, with the other articles telling it as Related.
func (s *Searcher) Search(ctx context.Context, query string, limit int) ([]Result, error) {
	candidates, err := s.candidates(ctx, query)
	if err != nil {
		return nil, err
	}
	results := rank(candidates, s.now(), true)
	if s.ungrouped {
		return results[:min(limit, len(results))], nil
	}
	return group(results, limit), nil
}

// Pool returns the articles worth judging for query: the perList best by
// keyword score, by similarity and by final score, with no threshold, so
// a judgment exists for what a change to the ranking is likely to surface.
func (s *Searcher) Pool(ctx context.Context, query string, perList int) ([]Result, error) {
	candidates, err := s.candidates(ctx, query)
	if err != nil {
		return nil, err
	}
	results := rank(candidates, s.now(), false)

	var pool []Result
	seen := make(map[string]bool)
	add := func(better func(a, b Result) bool, eligible func(Result) bool) {
		sorted := append([]Result(nil), results...)
		sort.SliceStable(sorted, func(i, j int) bool { return better(sorted[i], sorted[j]) })
		taken := 0
		for _, r := range sorted {
			if taken == perList {
				break
			}
			if !eligible(r) {
				continue
			}
			taken++
			if !seen[r.URL] {
				seen[r.URL] = true
				pool = append(pool, r)
			}
		}
	}
	all := func(Result) bool { return true }
	add(func(a, b Result) bool { return a.Score > b.Score }, all)
	add(func(a, b Result) bool { return a.Scores.Semantic > b.Scores.Semantic }, all)
	add(func(a, b Result) bool { return a.Scores.Lexical > b.Scores.Lexical }, func(r Result) bool { return r.Scores.Lexical > 0 })
	return pool, nil
}

// candidates returns the articles either search finds for query. The
// keyword search runs while Voyage embeds the query; the vector search
// follows, and also measures the keyword search's articles against the
// query, so every candidate has both scores.
func (s *Searcher) candidates(ctx context.Context, query string) ([]candidate, error) {
	var (
		lexical   map[int64]float64
		embedding []float32
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		lexical, err = s.lexicalSearch(gctx, query)
		return err
	})
	g.Go(func() error {
		embeddings, err := s.embedder.Embed(gctx, voyage.InputQuery, []string{query})
		if err != nil {
			return fmt.Errorf("embed query: %w", err)
		}
		embedding = embeddings[0]
		return nil
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}

	return s.vectorSearch(ctx, embedding, lexical)
}

// lexicalSearch returns the keyword score of the candidatesPerList
// articles that match query best, by article id.
func (s *Searcher) lexicalSearch(ctx context.Context, query string) (map[int64]float64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT a.id, ts_rank_cd(a.tsv, q) AS rank
		FROM `+s.table+` a, websearch_to_tsquery('english', $1) q
		WHERE a.tsv @@ q
		ORDER BY rank DESC
		LIMIT $2`, query, candidatesPerList)
	if err != nil {
		return nil, fmt.Errorf("lexical search: %w", err)
	}
	defer rows.Close()

	ranks := make(map[int64]float64)
	for rows.Next() {
		var (
			id   int64
			rank float32
		)
		if err := rows.Scan(&id, &rank); err != nil {
			return nil, fmt.Errorf("lexical search: %w", err)
		}
		ranks[id] = float64(rank)
	}
	return ranks, rows.Err()
}

// vectorSearch returns the candidatesPerList articles closest to the
// query's embedding, plus the keyword search's articles, each with its
// cosine similarity to the query.
func (s *Searcher) vectorSearch(ctx context.Context, embedding []float32, lexical map[int64]float64) ([]candidate, error) {
	lexicalIDs := make([]int64, 0, len(lexical))
	for id := range lexical {
		lexicalIDs = append(lexicalIDs, id)
	}

	const columns = `id, title, url, source, summary, published_at, 1 - (embedding <=> $1::vector), embedding::real[]`
	rows, err := s.pool.Query(ctx, `
		(SELECT `+columns+` FROM `+s.table+` ORDER BY embedding <=> $1::vector LIMIT $2)
		UNION ALL
		(SELECT `+columns+` FROM `+s.table+` WHERE id = ANY($3))`,
		db.Vector(embedding), candidatesPerList, lexicalIDs)
	if err != nil {
		return nil, fmt.Errorf("vector search: %w", err)
	}

	defer rows.Close()

	seen := make(map[int64]bool)
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.title, &c.url, &c.source, &c.summary, &c.publishedAt, &c.semantic, &c.embedding); err != nil {
			return nil, fmt.Errorf("vector search: %w", err)
		}
		if seen[c.id] {
			continue
		}
		seen[c.id] = true
		c.lexicalRank = lexical[c.id]
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("vector search: %w", err)
	}
	return candidates, nil
}

// rank scores the candidates and returns them best first. With threshold,
// it leaves out those matching no keyword and less similar than
// minSemantic.
func rank(candidates []candidate, now time.Time, threshold bool) []Result {
	var bestLexical float64
	for _, c := range candidates {
		bestLexical = math.Max(bestLexical, c.lexicalRank)
	}

	results := make([]Result, 0, len(candidates))
	for _, c := range candidates {
		if threshold && c.lexicalRank == 0 && c.semantic < minSemantic {
			continue
		}
		scores := Scores{
			Semantic:  math.Max(0, c.semantic),
			Freshness: freshness(now.Sub(c.publishedAt)),
		}
		if bestLexical > 0 {
			scores.Lexical = c.lexicalRank / bestLexical
		}
		scores.Relevance = semanticWeight*scores.Semantic + lexicalWeight*scores.Lexical
		results = append(results, Result{
			Title:       c.title,
			URL:         c.url,
			Source:      c.source,
			Summary:     c.summary,
			PublishedAt: c.publishedAt,
			Score:       relevanceWeight*scores.Relevance + freshnessWeight*scores.Freshness,
			Scores:      scores,
			Related:     []Related{},
			embedding:   c.embedding,
		})
	}

	sort.SliceStable(results, func(i, j int) bool { return results[i].Score > results[j].Score })
	return results
}

// group folds the results, sorted best first, into at most limit stories.
// A result at least storySimilarity similar to one already kept becomes
// its Related; any other is kept as a new story while there is room. It
// is compared to the kept results only, never to their Related, so a
// story doesn't grow by chaining articles that each resemble the last.
func group(results []Result, limit int) []Result {
	var stories []Result
	for _, r := range results {
		if i := sameStory(stories, r); i >= 0 {
			stories[i].Related = append(stories[i].Related, Related{
				Title:       r.Title,
				URL:         r.URL,
				Source:      r.Source,
				PublishedAt: r.PublishedAt,
			})
			continue
		}
		if len(stories) < limit {
			stories = append(stories, r)
		}
	}
	return stories
}

// sameStory returns the index of the story r tells again, the most
// similar if several, or -1.
func sameStory(stories []Result, r Result) int {
	best, bestSimilarity := -1, storySimilarity
	for i, s := range stories {
		if similarity := cosine(s.embedding, r.embedding); similarity >= bestSimilarity {
			best, bestSimilarity = i, similarity
		}
	}
	return best
}

// cosine is the cosine similarity of a and b, 0 if either is empty.
func cosine(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		normA += float64(a[i]) * float64(a[i])
		normB += float64(b[i]) * float64(b[i])
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / math.Sqrt(normA*normB)
}

// freshness is 1 for an article just published and halves every
// freshnessHalfLife.
func freshness(age time.Duration) float64 {
	if age <= 0 {
		return 1
	}
	return math.Pow(0.5, age.Hours()/freshnessHalfLife.Hours())
}
