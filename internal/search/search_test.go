package search

import (
	"testing"
	"time"
)

func TestRank(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }

	tests := []struct {
		name       string
		candidates []candidate
		want       []string
	}{
		{
			name: "a keyword match beats an equally similar article without one",
			candidates: []candidate{
				{title: "no keyword", semantic: 0.6, publishedAt: ago(time.Hour)},
				{title: "keyword", semantic: 0.6, lexicalRank: 0.4, publishedAt: ago(time.Hour)},
			},
			want: []string{"keyword", "no keyword"},
		},
		{
			name: "of two equally relevant articles, the fresher one comes first",
			candidates: []candidate{
				{title: "old", semantic: 0.6, publishedAt: ago(72 * time.Hour)},
				{title: "new", semantic: 0.6, publishedAt: ago(time.Hour)},
			},
			want: []string{"new", "old"},
		},
		{
			name: "a much more relevant old article beats a fresh weak one",
			candidates: []candidate{
				{title: "fresh weak", semantic: 0.65, publishedAt: now},
				{title: "old strong", semantic: 0.8, lexicalRank: 1, publishedAt: ago(72 * time.Hour)},
			},
			want: []string{"old strong", "fresh weak"},
		},
		{
			name: "without a keyword match, an article needs to be near the most similar one",
			candidates: []candidate{
				{title: "best", semantic: 0.6, publishedAt: now},
				{title: "near", semantic: 0.5, publishedAt: ago(time.Hour)},
				{title: "far", semantic: 0.4, publishedAt: now},
			},
			want: []string{"best", "near"},
		},
		{
			name: "a keyword match is a result however dissimilar",
			candidates: []candidate{
				{title: "similar", semantic: 0.6, publishedAt: now},
				{title: "keyword only", semantic: 0.2, lexicalRank: 0.2, publishedAt: now},
			},
			want: []string{"keyword only", "similar"},
		},
		{
			name: "a query with no keyword match and no close article has no result",
			candidates: []candidate{
				{title: "nearest", semantic: 0.5, publishedAt: now},
				{title: "next", semantic: 0.48, publishedAt: now},
			},
			want: nil,
		},
		{
			name: "a keyword match on one article lets the others in on a low best similarity",
			candidates: []candidate{
				{title: "keyword", semantic: 0.44, lexicalRank: 1, publishedAt: now},
				{title: "near", semantic: 0.4, publishedAt: ago(time.Hour)},
				{title: "far", semantic: 0.3, publishedAt: now},
			},
			want: []string{"keyword", "near"},
		},
		{
			name: "near a low best similarity isn't enough under the minimum",
			candidates: []candidate{
				{title: "keyword", semantic: 0.32, lexicalRank: 1, publishedAt: now},
				{title: "near but dissimilar", semantic: 0.3, publishedAt: now},
			},
			want: []string{"keyword"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rank(tt.candidates, now, true, false)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d results, want %d", len(got), len(tt.want))
			}
			for i, title := range tt.want {
				if got[i].Title != title {
					t.Errorf("result %d = %q, want %q", i, got[i].Title, title)
				}
			}
		})
	}
}

func TestRankKeywordOnly(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	candidates := []candidate{
		{title: "weak match", lexicalRank: 0.2, publishedAt: now},
		{title: "best match", lexicalRank: 0.8, publishedAt: now},
	}

	got := rank(candidates, now, true, true)

	if len(got) != 2 || got[0].Title != "best match" {
		t.Fatalf("got %d results, first %q; want both, best match first", len(got), got[0].Title)
	}
	if got[0].Scores.Relevance != 1 {
		t.Errorf("best match's relevance = %.2f, want 1: its keyword score alone", got[0].Scores.Relevance)
	}
}

func TestGroup(t *testing.T) {
	// Unit vectors: a and aAgain are 0.99 similar, a and aAngle 0.6, and b
	// is unrelated to all three.
	var (
		a      = []float32{1, 0, 0}
		aAgain = []float32{0.99, 0.141, 0}
		aAngle = []float32{0.6, 0.8, 0}
		b      = []float32{0, 0, 1}
	)
	result := func(title string, embedding []float32) Result {
		return Result{Title: title, embedding: embedding}
	}

	tests := []struct {
		name    string
		results []Result
		limit   int
		want    map[string][]string // each story's title -> its related titles
		order   []string
	}{
		{
			name: "an article telling a kept story again is folded under it",
			results: []Result{
				result("match report", a),
				result("other news", b),
				result("match report, another publisher", aAgain),
			},
			limit: 10,
			order: []string{"match report", "other news"},
			want:  map[string][]string{"match report": {"match report, another publisher"}},
		},
		{
			name: "another angle on the same event stays its own result",
			results: []Result{
				result("match report", a),
				result("player ratings", aAngle),
			},
			limit: 10,
			order: []string{"match report", "player ratings"},
		},
		{
			name: "the limit counts stories, and a repeat ranked past it is still folded",
			results: []Result{
				result("match report", a),
				result("other news", b),
				result("match report, another publisher", aAgain),
			},
			limit: 1,
			order: []string{"match report"},
			want:  map[string][]string{"match report": {"match report, another publisher"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := group(tt.results, tt.limit)
			if len(got) != len(tt.order) {
				t.Fatalf("got %d stories, want %d", len(got), len(tt.order))
			}
			for i, title := range tt.order {
				if got[i].Title != title {
					t.Errorf("story %d = %q, want %q", i, got[i].Title, title)
				}
				var related []string
				for _, r := range got[i].Related {
					related = append(related, r.Title)
				}
				if want := tt.want[title]; len(related) != len(want) || (len(want) > 0 && related[0] != want[0]) {
					t.Errorf("story %q related = %v, want %v", title, related, want)
				}
			}
		})
	}
}
