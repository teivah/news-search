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
		limit      int
		want       []string
	}{
		{
			name: "a keyword match beats an equally similar article without one",
			candidates: []candidate{
				{title: "no keyword", semantic: 0.6, publishedAt: ago(time.Hour)},
				{title: "keyword", semantic: 0.6, lexicalRank: 0.4, publishedAt: ago(time.Hour)},
			},
			limit: 10,
			want:  []string{"keyword", "no keyword"},
		},
		{
			name: "of two equally relevant articles, the fresher one comes first",
			candidates: []candidate{
				{title: "old", semantic: 0.6, publishedAt: ago(72 * time.Hour)},
				{title: "new", semantic: 0.6, publishedAt: ago(time.Hour)},
			},
			limit: 10,
			want:  []string{"new", "old"},
		},
		{
			name: "a much more relevant old article beats a fresh weak one",
			candidates: []candidate{
				{title: "fresh weak", semantic: 0.45, publishedAt: now},
				{title: "old strong", semantic: 0.8, lexicalRank: 1, publishedAt: ago(72 * time.Hour)},
			},
			limit: 10,
			want:  []string{"old strong", "fresh weak"},
		},
		{
			name: "an article with no keyword match and a low similarity is left out",
			candidates: []candidate{
				{title: "unrelated", semantic: 0.3, publishedAt: now},
				{title: "keyword only", semantic: 0.3, lexicalRank: 0.2, publishedAt: now},
				{title: "similar only", semantic: 0.5, publishedAt: ago(time.Hour)},
			},
			limit: 10,
			want:  []string{"keyword only", "similar only"},
		},
		{
			name: "only the limit best are returned",
			candidates: []candidate{
				{title: "second", semantic: 0.5, publishedAt: now},
				{title: "first", semantic: 0.9, publishedAt: now},
			},
			limit: 1,
			want:  []string{"first"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rank(tt.candidates, now, tt.limit)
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
