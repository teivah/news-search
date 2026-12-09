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

	// everyResult is a limit no query reaches: with it the search returns
	// all it would ever show, which is what its threshold let through.
	everyResult = 1000

	// An article graded goodFrom or more answers the query; one graded
	// under badUnder doesn't.
	goodFrom = 2.0
	badUnder = 1.0
)

// queryScore is what one query's top results measure.
type queryScore struct {
	Query   Query
	Results []search.Result
	// Corrected is the query the search answered instead, if it corrected
	// the spelling.
	Corrected string
	// NDCG is the ranking's quality against the grades, 0 to 1, a story
	// counting once (see ndcg); Graded is how many of the results have a
	// grade (the others count as 0), Repeats how many tell a story a
	// result above them already told, Bad how many are graded bad.
	NDCG    float64
	Graded  int
	Repeats int
	Bad     int
	// MedianAge is the results' median age at capture time.
	MedianAge time.Duration
	// Publishers is how many distinct publishers the results come from.
	Publishers int
	// Folded is how many articles the results hold as related coverage,
	// WronglyFolded how many of those the judge says tell another story
	// than their result, UnjudgedFolded how many it hasn't judged.
	Folded         int
	WronglyFolded  int
	UnjudgedFolded int
	// Returned is how many articles the search returns with no limit,
	// folded ones included. Of the query's graded articles, GoodMissed is
	// how many good ones aren't among them, BadReturned how many bad ones
	// are; Good is how many are good.
	Returned    int
	Good        int
	GoodMissed  int
	BadReturned int
}

// Run searches the frozen corpus for every query, as of its capture time,
// and writes the report to w. With verbose, it also lists each query's
// results; with ungrouped, the search doesn't fold articles into stories;
// with keywordOnly, it searches as it does while Voyage is down.
func Run(ctx context.Context, pool *pgxpool.Pool, embedder ingest.Embedder, dir string, ungrouped, keywordOnly, verbose bool, w io.Writer) error {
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
	stories, err := readStories(dir)
	if err != nil {
		return err
	}
	searcher, err := newSearcher(ctx, pool, embedder, manifest, queries)
	if err != nil {
		return err
	}
	if ungrouped {
		searcher = searcher.Ungrouped()
	}
	if keywordOnly {
		searcher = searcher.KeywordOnly()
	}

	scores := make([]queryScore, len(queries))
	for i, q := range queries {
		answer, err := searcher.Search(ctx, q.Query, topK)
		if err != nil {
			return fmt.Errorf("search %q: %w", q.Query, err)
		}
		results := answer.Results
		s := queryScore{Query: q, Results: results, Corrected: answer.Corrected}
		s.NDCG, s.Graded, s.Repeats = ndcg(results, grades[q.GradedAs()], stories)
		s.Bad = bad(results, grades[q.GradedAs()])
		s.MedianAge = medianAge(results, manifest.CapturedAt)
		s.Publishers = publishers(results)
		for _, r := range results {
			for _, rel := range r.Related {
				s.Folded++
				switch same, judged := stories.Same(r.URL, rel.URL); {
				case !judged:
					s.UnjudgedFolded++
				case !same:
					s.WronglyFolded++
				}
			}
		}
		everything, err := searcher.Search(ctx, q.Query, everyResult)
		if err != nil {
			return fmt.Errorf("search %q: %w", q.Query, err)
		}
		s.Returned, s.Good, s.GoodMissed, s.BadReturned = threshold(everything.Results, grades[q.GradedAs()])
		scores[i] = s
	}

	report(w, manifest, scores, grades, stories, verbose)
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
	known := queryEmbeddings{known: make(map[string][]float32, len(queries)), other: embedder}
	for i, t := range texts {
		known.known[t] = embeddings[i]
	}
	if err := db.RebuildWords(ctx, pool, db.EvalArticles, db.EvalWords); err != nil {
		return nil, err
	}
	return search.NewOver(pool, known, db.EvalArticles, db.EvalWords, func() time.Time { return manifest.CapturedAt }), nil
}

// queryEmbeddings serves the embeddings of the queries embedded up front,
// and asks other for any other text: a query the search corrected.
type queryEmbeddings struct {
	known map[string][]float32
	other ingest.Embedder
}

func (e queryEmbeddings) Embed(ctx context.Context, inputType string, inputs []string) ([][]float32, error) {
	out := make([][]float32, len(inputs))
	for i, in := range inputs {
		embedding, ok := e.known[in]
		if !ok {
			return e.other.Embed(ctx, inputType, inputs)
		}
		out[i] = embedding
	}
	return out, nil
}

// ndcg is the results' discounted cumulative gain over the best one the
// graded articles allow. A result gains its grade, divided by log2 of its
// position + 1 so it counts for less the lower it ranks; an ungraded
// result gains 0, and so does one telling a story a result above it
// already told. The best list is built the same way: the graded articles
// from best grade down, each story once. It also returns how many results
// are graded, and how many repeat a story.
func ndcg(results []search.Result, grades map[string]float64, stories Stories) (score float64, graded, repeats int) {
	var dcg float64
	var shown []string
	for i, r := range results {
		grade, ok := grades[r.URL]
		if ok {
			graded++
		}
		if tellsAgain(stories, shown, r.URL) {
			repeats++
			grade = 0
		}
		shown = append(shown, r.URL)
		dcg += grade / math.Log2(float64(i)+2)
	}

	urls := make([]string, 0, len(grades))
	for url := range grades {
		urls = append(urls, url)
	}
	sort.Slice(urls, func(i, j int) bool {
		if grades[urls[i]] != grades[urls[j]] {
			return grades[urls[i]] > grades[urls[j]]
		}
		return urls[i] < urls[j]
	})
	var ideal float64
	var best []string
	for _, url := range urls {
		if len(best) == topK {
			break
		}
		if tellsAgain(stories, best, url) {
			continue
		}
		ideal += grades[url] / math.Log2(float64(len(best))+2)
		best = append(best, url)
	}
	if ideal == 0 {
		return 0, graded, repeats
	}
	return dcg / ideal, graded, repeats
}

// bad counts the results graded under badUnder. nDCG doesn't see them: a
// result only ever adds to it, so a page loses nothing by showing one.
func bad(results []search.Result, grades map[string]float64) int {
	n := 0
	for _, r := range results {
		if grade, ok := grades[r.URL]; ok && grade < badUnder {
			n++
		}
	}
	return n
}

// threshold measures what the search lets through for a query, from all
// it returns: how many articles that is, folded ones included, how many
// graded articles are good, how many of those it doesn't return, and how
// many bad ones it does.
func threshold(results []search.Result, grades map[string]float64) (returned, good, goodMissed, badReturned int) {
	shown := make(map[string]bool)
	for _, r := range results {
		shown[r.URL] = true
		for _, rel := range r.Related {
			shown[rel.URL] = true
		}
	}
	for url, grade := range grades {
		switch {
		case grade >= goodFrom:
			good++
			if !shown[url] {
				goodMissed++
			}
		case grade < badUnder && shown[url]:
			badReturned++
		}
	}
	return len(shown), good, goodMissed, badReturned
}

// tellsAgain reports whether url tells the same story as one of above.
func tellsAgain(stories Stories, above []string, url string) bool {
	for _, a := range above {
		if same, _ := stories.Same(a, url); same {
			return true
		}
	}
	return false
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

// report writes the per-type and overall table, then, with verbose, each
// query's results.
func report(w io.Writer, manifest Manifest, scores []queryScore, grades Grades, stories Stories, verbose bool) {
	fmt.Fprintf(w, "corpus captured %s, %d queries\n\n", manifest.CapturedAt.Format(time.RFC3339), len(scores))

	byType := make(map[string][]queryScore)
	var types []string
	var answerable []queryScore
	for _, s := range scores {
		if byType[s.Query.Type] == nil {
			types = append(types, s.Query.Type)
		}
		byType[s.Query.Type] = append(byType[s.Query.Type], s)
		// A typo query repeats the query it misspells: it has its own line,
		// and stays out of the total.
		if s.Query.Type != NoAnswer && s.Query.Type != Typo {
			answerable = append(answerable, s)
		}
	}
	sort.Strings(types)

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "type\tqueries\tnDCG@10\tbad@10\tgraded@10\tempty\tmedian age\tpublishers\trepeats\tfolded\twrongly folded\tgood missed\tbad returned")
	for _, t := range types {
		if t != NoAnswer && t != Typo {
			row(tw, t, byType[t])
		}
	}
	row(tw, "all", answerable)
	row(tw, Typo, byType[Typo])
	tw.Flush()

	unjudged := 0
	for _, s := range scores {
		unjudged += s.UnjudgedFolded
	}
	if unjudged > 0 {
		fmt.Fprintf(w, "\n%d folded articles have no same-story judgment: run the judge\n", unjudged)
	}

	if none := byType[NoAnswer]; len(none) > 0 {
		empty, returned := 0, 0
		for _, s := range none {
			if s.Returned == 0 {
				empty++
			}
			returned += s.Returned
		}
		fmt.Fprintf(w, "\nno-answer queries returning nothing: %d of %d (%d articles returned in all)\n", empty, len(none), returned)
		for _, s := range none {
			if s.Good > 0 {
				fmt.Fprintf(w, "  %q has %d articles graded good: the corpus answers it\n", s.Query.Query, s.Good)
			}
		}
	}

	if !verbose {
		return
	}
	for _, s := range scores {
		fmt.Fprintf(w, "\n== %s [%s] nDCG %.2f, %d results\n", s.Query.Query, s.Query.Type, s.NDCG, len(s.Results))
		if s.Corrected != "" {
			fmt.Fprintf(w, "  corrected to %q\n", s.Corrected)
		}
		for i, r := range s.Results {
			grade := "  -"
			if g, ok := grades[s.Query.GradedAs()][r.URL]; ok {
				grade = fmt.Sprintf("%.1f", g)
			}
			fmt.Fprintf(w, "  %2d. [%s] %.2f  %s | %s\n", i+1, grade, r.Score, r.Source, r.Title)
			for _, rel := range r.Related {
				mark := "+"
				if same, judged := stories.Same(r.URL, rel.URL); judged && !same {
					mark = "x"
				}
				fmt.Fprintf(w, "        %s %s | %s\n", mark, rel.Source, rel.Title)
			}
		}
	}
}

// row writes one line over scores: averages per query (bad@10 is how
// many of a query's results are graded bad), except graded@10,
// the share of the returned results that have a grade, empty, how many
// queries returned nothing, wrongly folded, the share of the folded
// articles the judge says tell another story than their result, good
// missed, the share of the articles graded good that the search doesn't
// return at any rank, and bad returned, how many graded bad it does.
func row(tw io.Writer, name string, scores []queryScore) {
	if len(scores) == 0 {
		return
	}
	var (
		ndcgSum, publishers, repeats float64
		badSum                       float64
		graded, results, empty       int
		folded, wrong                int
		good, goodMissed, bad        int
		age                          time.Duration
	)
	for _, s := range scores {
		ndcgSum += s.NDCG
		badSum += float64(s.Bad)
		graded += s.Graded
		results += len(s.Results)
		if len(s.Results) == 0 {
			empty++
		}
		age += s.MedianAge
		publishers += float64(s.Publishers)
		repeats += float64(s.Repeats)
		folded += s.Folded
		wrong += s.WronglyFolded
		good += s.Good
		goodMissed += s.GoodMissed
		bad += s.BadReturned
	}
	n := float64(len(scores))
	gradedShare := 0.0
	if results > 0 {
		gradedShare = float64(graded) / float64(results)
	}
	wrongShare := "-"
	if folded > 0 {
		wrongShare = fmt.Sprintf("%d of %d", wrong, folded)
	}
	fmt.Fprintf(tw, "%s\t%d\t%.3f\t%.1f\t%.0f%%\t%d\t%s\t%.1f\t%.1f\t%.1f\t%s\t%d of %d\t%d\n",
		name, len(scores), ndcgSum/n, badSum/n, 100*gradedShare, empty,
		(age / time.Duration(len(scores))).Round(time.Minute), publishers/n, repeats/n, float64(folded)/n, wrongShare, goodMissed, good, bad)
}
