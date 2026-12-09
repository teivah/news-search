package eval

import (
	"context"
	"fmt"
	"io"
	"math"
	"sort"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/teivah/news-search/internal/db"
	"github.com/teivah/news-search/internal/ingest"
	"github.com/teivah/news-search/internal/search"
	"github.com/teivah/news-search/internal/voyage"
)

const (
	// topK is how many results a query is scored on: the first page.
	topK = 10

	// nearCopySimilarity is the cosine similarity from which two articles
	// count as the same story told twice. On pairs from different
	// publishers in the corpus, every sampled pair at 0.85 or above was the
	// same story; between 0.80 and 0.85 most were, and one was a related
	// but different story; under 0.80 they mix. So the count is a floor:
	// it misses some repeats rather than flagging different stories.
	nearCopySimilarity = 0.85
)

// queryScore is what one query's top results measure.
type queryScore struct {
	Query   Query
	Results []search.Result
	// NDCG is the ranking's quality against the grades, 0 to 1; graded is
	// how many of the results have a grade (the others count as 0).
	NDCG   float64
	Graded int
	// MedianAge is the results' median age at capture time.
	MedianAge time.Duration
	// Publishers is how many distinct publishers the results come from,
	// NearCopies how many results repeat a story ranked above them.
	Publishers int
	NearCopies int
	// Related is how many articles are folded under the results.
	Related int
}

// Run searches the frozen corpus for every query, as of its capture time,
// and writes the report to w. With verbose, it also lists each query's
// results.
func Run(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, dir string, verbose bool, w io.Writer) error {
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

	scores := make([]queryScore, len(queries))
	for i, q := range queries {
		results, err := searcher.Search(ctx, q.Query, topK)
		if err != nil {
			return fmt.Errorf("search %q: %w", q.Query, err)
		}
		s := queryScore{Query: q, Results: results}
		s.NDCG, s.Graded = ndcg(results, grades[q.Query])
		s.MedianAge = medianAge(results, manifest.CapturedAt)
		s.Publishers = publishers(results)
		for _, r := range results {
			s.Related += len(r.Related)
		}
		if s.NearCopies, err = nearCopies(ctx, pool, results); err != nil {
			return err
		}
		scores[i] = s
	}

	report(w, manifest, scores, grades, verbose)
	return nil
}

// newSearcher returns a Searcher over the frozen corpus as of its capture
// time, with every query embedded up front in one Voyage call.
func newSearcher(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, manifest Manifest, queries []Query) (*search.Searcher, error) {
	texts := make([]string, len(queries))
	for i, q := range queries {
		texts[i] = q.Query
	}
	embeddings, err := embedder.Embed(ctx, voyage.InputQuery, texts)
	if err != nil {
		return nil, fmt.Errorf("embed queries: %w", err)
	}
	known := make(queryEmbeddings, len(queries))
	for i, t := range texts {
		known[t] = embeddings[i]
	}
	return search.NewOver(pool, known, db.EvalArticles, func() time.Time { return manifest.CapturedAt }), nil
}

// queryEmbeddings serves the embeddings of the queries embedded up front.
type queryEmbeddings map[string][]float32

func (e queryEmbeddings) Embed(_ context.Context, _ string, inputs []string) ([][]float32, error) {
	out := make([][]float32, len(inputs))
	for i, in := range inputs {
		embedding, ok := e[in]
		if !ok {
			return nil, fmt.Errorf("query %q wasn't embedded", in)
		}
		out[i] = embedding
	}
	return out, nil
}

// ndcg is the results' discounted cumulative gain over the best one the
// graded articles allow: a grade counts for less the lower it ranks
// (divided by log2 of its position + 1). An ungraded result counts as 0.
// It also returns how many results are graded.
func ndcg(results []search.Result, grades map[string]float64) (score float64, graded int) {
	var dcg float64
	for i, r := range results {
		grade, ok := grades[r.URL]
		if ok {
			graded++
		}
		dcg += grade / math.Log2(float64(i)+2)
	}

	best := make([]float64, 0, len(grades))
	for _, g := range grades {
		best = append(best, g)
	}
	sort.Sort(sort.Reverse(sort.Float64Slice(best)))
	var ideal float64
	for i, g := range best[:min(topK, len(best))] {
		ideal += g / math.Log2(float64(i)+2)
	}
	if ideal == 0 {
		return 0, graded
	}
	return dcg / ideal, graded
}

func medianAge(results []search.Result, now time.Time) time.Duration {
	if len(results) == 0 {
		return 0
	}
	ages := make([]time.Duration, len(results))
	for i, r := range results {
		ages[i] = now.Sub(r.PublishedAt)
	}
	sort.Slice(ages, func(i, j int) bool { return ages[i] < ages[j] })
	mid := len(ages) / 2
	if len(ages)%2 == 1 {
		return ages[mid]
	}
	return (ages[mid-1] + ages[mid]) / 2
}

func publishers(results []search.Result) int {
	seen := make(map[string]bool)
	for _, r := range results {
		seen[r.Source] = true
	}
	return len(seen)
}

// nearCopies counts the results at least nearCopySimilarity similar to a
// result ranked above them.
func nearCopies(ctx context.Context, pool *pgxpool.Pool, results []search.Result) (int, error) {
	if len(results) < 2 {
		return 0, nil
	}
	urls := make([]string, len(results))
	for i, r := range results {
		urls[i] = r.URL
	}
	var n int
	err := pool.QueryRow(ctx, `
		WITH ranked AS (
			SELECT a.embedding, u.position
			FROM unnest($1::text[]) WITH ORDINALITY AS u(url, position)
			JOIN `+db.EvalArticles+` a ON a.url = u.url
		)
		SELECT count(*) FROM ranked r
		WHERE EXISTS (
			SELECT 1 FROM ranked above
			WHERE above.position < r.position
			  AND 1 - (above.embedding <=> r.embedding) >= $2
		)`, urls, nearCopySimilarity).Scan(&n)
	return n, err
}

// report writes the per-type and overall table, then, with verbose, each
// query's results.
func report(w io.Writer, manifest Manifest, scores []queryScore, grades Grades, verbose bool) {
	fmt.Fprintf(w, "corpus captured %s, %d queries\n\n", manifest.CapturedAt.Format(time.RFC3339), len(scores))

	byType := make(map[string][]queryScore)
	var types []string
	var answerable []queryScore
	for _, s := range scores {
		if byType[s.Query.Type] == nil {
			types = append(types, s.Query.Type)
		}
		byType[s.Query.Type] = append(byType[s.Query.Type], s)
		if s.Query.Type != NoAnswer {
			answerable = append(answerable, s)
		}
	}
	sort.Strings(types)

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "type\tqueries\tnDCG@10\tgraded@10\tempty\tmedian age\tpublishers\tnear copies\tfolded")
	for _, t := range types {
		if t != NoAnswer {
			row(tw, t, byType[t])
		}
	}
	row(tw, "all", answerable)
	tw.Flush()

	if none := byType[NoAnswer]; len(none) > 0 {
		empty := 0
		for _, s := range none {
			if len(s.Results) == 0 {
				empty++
			}
		}
		fmt.Fprintf(w, "\nno-answer queries returning nothing: %d of %d\n", empty, len(none))
	}

	if !verbose {
		return
	}
	for _, s := range scores {
		fmt.Fprintf(w, "\n== %s [%s] nDCG %.2f, %d results\n", s.Query.Query, s.Query.Type, s.NDCG, len(s.Results))
		for i, r := range s.Results {
			grade := "  -"
			if g, ok := grades[s.Query.Query][r.URL]; ok {
				grade = fmt.Sprintf("%.1f", g)
			}
			fmt.Fprintf(w, "  %2d. [%s] %.2f  %s | %s\n", i+1, grade, r.Score, r.Source, r.Title)
			for _, rel := range r.Related {
				fmt.Fprintf(w, "        + %s | %s\n", rel.Source, rel.Title)
			}
		}
	}
}

// row writes one line of averages over scores. graded@10 is the share of
// the returned results that have a grade, empty how many queries returned
// nothing, folded how many articles a query's results hold as related
// coverage.
func row(tw io.Writer, name string, scores []queryScore) {
	if len(scores) == 0 {
		return
	}
	var (
		ndcgSum, publishers, copies, folded float64
		graded, results, empty              int
		age                                 time.Duration
	)
	for _, s := range scores {
		ndcgSum += s.NDCG
		graded += s.Graded
		results += len(s.Results)
		if len(s.Results) == 0 {
			empty++
		}
		age += s.MedianAge
		publishers += float64(s.Publishers)
		copies += float64(s.NearCopies)
		folded += float64(s.Related)
	}
	n := float64(len(scores))
	gradedShare := 0.0
	if results > 0 {
		gradedShare = float64(graded) / float64(results)
	}
	fmt.Fprintf(tw, "%s\t%d\t%.3f\t%.0f%%\t%d\t%s\t%.1f\t%.1f\t%.1f\n",
		name, len(scores), ndcgSum/n, 100*gradedShare, empty,
		(age / time.Duration(len(scores))).Round(time.Minute), publishers/n, copies/n, folded/n)
}
