// Package search answers a query with the most relevant, freshest
// articles: a keyword search and a vector search over the same table,
// merged on their scores.
package search

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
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

	// An article matching the query's keywords is always a result. One
	// that doesn't is a result only when the corpus covers the query and
	// the article is close enough to the best one.
	//
	// coveredSemantic is the similarity of the most similar article from
	// which the corpus covers a query none of its articles match by
	// keyword: under it, the nearest articles are near by accident, and
	// the answer is no result.
	coveredSemantic = 0.55
	// nearBest is the share of the most similar article's similarity an
	// article without a keyword match needs. Similarities aren't on the
	// same scale from one query to the next (a paraphrase's best article
	// can be at 0.45, a named event's at 0.75), so the bar follows the
	// query's best instead of being one value.
	nearBest = 0.75
	// minSemantic is the similarity such an article needs whatever the
	// best one's: when the best is itself low, as for a one-word name,
	// nearBest alone would let anything in.
	minSemantic = 0.35

	// storySimilarity is the cosine similarity from which two articles are
	// the same story told twice: the lower-scored one is folded under the
	// other as related coverage. On pairs from different publishers, every
	// sampled pair at 0.85 or above was the same story; below, some aren't.
	storySimilarity = 0.85

	// freshness is 1 at publication and halves every freshnessHalfLife.
	freshnessHalfLife = 12 * time.Hour

	// embedBudget is how long a search waits for Voyage to embed its
	// query, about six times a usual call. Past it, or when the call
	// fails, the search goes on with keywords alone.
	embedBudget = 1500 * time.Millisecond
	// embeddingCacheSize is how many queries keep their embedding in
	// memory, 4 KB each.
	embeddingCacheSize = 1000
)

type Embedder interface {
	Embed(ctx context.Context, inputType string, inputs []string) ([][]float32, error)
}

type Searcher struct {
	pool     *pgxpool.Pool
	embedder Embedder
	// table holds the articles, words their words (see correct).
	table string
	words string
	now   func() time.Time
	// ungrouped turns story grouping off: every article is its own result.
	ungrouped bool
	// keywordOnly searches without embedding the query, as a search does
	// when Voyage is down.
	keywordOnly bool
	// exact searches the query as typed, without correcting its spelling.
	exact       bool
	embeddings  *embeddingCache
	embedBudget time.Duration
}

// New returns a Searcher over the live articles, as of now.
func New(pool *pgxpool.Pool, embedder Embedder) *Searcher {
	return NewOver(pool, embedder, db.Articles, db.Words, time.Now)
}

// NewOver returns a Searcher over the articles in table, whose words are
// in words, as of now(): eval searches its frozen corpus as of the time
// it was captured.
func NewOver(pool *pgxpool.Pool, embedder Embedder, table, words string, now func() time.Time) *Searcher {
	return &Searcher{
		pool: pool, embedder: embedder, table: table, words: words, now: now,
		embeddings: newEmbeddingCache(embeddingCacheSize), embedBudget: embedBudget,
	}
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

// KeywordOnly returns a copy of s that searches by keyword alone, for
// eval to measure what a search is worth while Voyage is down.
func (s *Searcher) KeywordOnly() *Searcher {
	c := *s
	c.keywordOnly = true
	return &c
}

// Exact returns a copy of s that searches a query as typed, for a reader
// who meant the spelling the search would correct.
func (s *Searcher) Exact() *Searcher {
	c := *s
	c.exact = true
	return &c
}

// Answer is what a search returns.
type Answer struct {
	// Results are the best stories for the query: each is a story's best
	// article, with the other articles telling it as Related.
	Results []Result
	// Degraded reports a search that went on without the query's
	// embedding, which Voyage didn't give in time: the results are the
	// keyword matches only.
	Degraded bool
	// Corrected is the query the results answer when it isn't the one
	// typed: the typed one matched no keyword, and had a misspelled word.
	Corrected string
}

// Search returns the limit best stories for query. A query matching no
// keyword is searched again with its spelling corrected, if that changes
// it and finds something.
func (s *Searcher) Search(ctx context.Context, query string, limit int) (Answer, error) {
	candidates, degraded, err := s.candidates(ctx, query)
	if err != nil {
		return Answer{}, err
	}
	answer := Answer{Results: s.results(candidates, degraded, limit), Degraded: degraded}
	if s.exact || matchesKeyword(candidates) {
		return answer, nil
	}

	corrected, changed, err := s.correct(ctx, query)
	if err != nil {
		slog.Warn("query not checked for spelling", "query", query, "err", err)
		return answer, nil
	}
	if !changed {
		return answer, nil
	}
	candidates, degraded, err = s.candidates(ctx, corrected)
	if err != nil {
		return Answer{}, err
	}
	if results := s.results(candidates, degraded, limit); len(results) > 0 {
		return Answer{Results: results, Degraded: degraded, Corrected: corrected}, nil
	}
	return answer, nil
}

// results ranks the candidates, leaves out those that aren't results and
// folds the rest into at most limit stories.
func (s *Searcher) results(candidates []candidate, degraded bool, limit int) []Result {
	results := rank(candidates, s.now(), true, degraded)
	if s.ungrouped {
		return results[:min(limit, len(results))]
	}
	return group(results, limit)
}

func matchesKeyword(candidates []candidate) bool {
	for _, c := range candidates {
		if c.lexicalRank > 0 {
			return true
		}
	}
	return false
}

// Candidates returns every article either search finds for query, scored
// and best first, with no threshold and no grouping: what a change to the
// threshold or the ranking can surface, so what is worth judging. It
// fails without the query's embedding.
func (s *Searcher) Candidates(ctx context.Context, query string) ([]Result, error) {
	candidates, degraded, err := s.candidates(ctx, query)
	if err != nil {
		return nil, err
	}
	if degraded {
		return nil, fmt.Errorf("no embedding for %q", query)
	}
	return rank(candidates, s.now(), false, false), nil
}

// candidates returns the articles either search finds for query. The
// keyword search runs while the query is embedded; the vector search
// follows, and also measures the keyword search's articles against the
// query, so every candidate has both scores. Without an embedding the
// candidates are the keyword search's alone, and degraded is true.
func (s *Searcher) candidates(ctx context.Context, query string) (candidates []candidate, degraded bool, err error) {
	var (
		lexical   map[int64]float64
		embedding []float32
	)
	var g errgroup.Group
	g.Go(func() error {
		var err error
		lexical, err = s.lexicalSearch(ctx, query)
		return err
	})
	g.Go(func() error {
		embedding = s.embed(ctx, query)
		return nil
	})
	if err := g.Wait(); err != nil {
		return nil, false, err
	}

	candidates, err = s.vectorSearch(ctx, embedding, lexical)
	return candidates, embedding == nil, err
}

// embed returns the query's embedding, from memory if the query was
// searched before, from Voyage within embedBudget otherwise. It returns
// nil when Voyage fails or takes longer: the search does without.
func (s *Searcher) embed(ctx context.Context, query string) []float32 {
	if s.keywordOnly {
		return nil
	}
	if embedding, ok := s.embeddings.get(query); ok {
		return embedding
	}
	ctx, cancel := context.WithTimeout(ctx, s.embedBudget)
	defer cancel()
	embeddings, err := s.embedder.Embed(ctx, voyage.InputQuery, []string{query})
	if err != nil || len(embeddings) != 1 {
		slog.Warn("query not embedded, searching by keyword only", "query", query, "err", err)
		return nil
	}
	s.embeddings.put(query, embeddings[0])
	return embeddings[0]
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
// cosine similarity to the query. With no embedding, it returns the
// keyword search's articles alone, their similarity unknown.
func (s *Searcher) vectorSearch(ctx context.Context, embedding []float32, lexical map[int64]float64) ([]candidate, error) {
	lexicalIDs := make([]int64, 0, len(lexical))
	for id := range lexical {
		lexicalIDs = append(lexicalIDs, id)
	}

	const columns = `id, title, url, source, summary, published_at, 1 - (embedding <=> $1::vector), embedding::real[]`
	var (
		rows pgx.Rows
		err  error
	)
	if embedding == nil {
		rows, err = s.pool.Query(ctx, `
			SELECT id, title, url, source, summary, published_at, 0::float8, embedding::real[]
			FROM `+s.table+` WHERE id = ANY($1)`, lexicalIDs)
	} else {
		rows, err = s.pool.Query(ctx, `
			(SELECT `+columns+` FROM `+s.table+` ORDER BY embedding <=> $1::vector LIMIT $2)
			UNION ALL
			(SELECT `+columns+` FROM `+s.table+` WHERE id = ANY($3))`,
			db.Vector(embedding), candidatesPerList, lexicalIDs)
	}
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
// it leaves out those that aren't results for the query (see isResult).
// With keywordOnly, the candidates have no similarity to the query, and
// their relevance is their keyword score alone.
func rank(candidates []candidate, now time.Time, threshold, keywordOnly bool) []Result {
	var bestLexical, bestSemantic float64
	for _, c := range candidates {
		bestLexical = math.Max(bestLexical, c.lexicalRank)
		bestSemantic = math.Max(bestSemantic, c.semantic)
	}

	results := make([]Result, 0, len(candidates))
	for _, c := range candidates {
		if threshold && !isResult(c, bestLexical, bestSemantic) {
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
		if keywordOnly {
			scores.Relevance = scores.Lexical
		}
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

// isResult reports whether c is worth showing, given the best keyword
// score and the best similarity among the query's candidates. An article
// matching the keywords is. One that doesn't is when the corpus covers
// the query, which a keyword match on any article or a best similarity of
// coveredSemantic shows, and the article is within nearBest of that best
// and at least minSemantic similar.
func isResult(c candidate, bestLexical, bestSemantic float64) bool {
	if c.lexicalRank > 0 {
		return true
	}
	if bestLexical == 0 && bestSemantic < coveredSemantic {
		return false
	}
	return c.semantic >= nearBest*bestSemantic && c.semantic >= minSemantic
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
