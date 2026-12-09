package search

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestEmbeddingCacheDropsTheQuerySearchedLongestAgo(t *testing.T) {
	cache := newEmbeddingCache(2)
	cache.put("first", []float32{1})
	cache.put("second", []float32{2})
	cache.get("first")
	cache.put("third", []float32{3})

	for query, want := range map[string]bool{"first": true, "second": false, "third": true} {
		if _, ok := cache.get(query); ok != want {
			t.Errorf("%q in cache = %v, want %v", query, ok, want)
		}
	}
}

func TestEmbeddingCacheKey(t *testing.T) {
	cache := newEmbeddingCache(2)
	cache.put("interest  rates ", []float32{1})

	if _, ok := cache.get("interest rates"); !ok {
		t.Error("extra spaces make another query")
	}
	if _, ok := cache.get("Interest Rates"); ok {
		t.Error("another case is the same query")
	}
}

// fakeEmbedder answers after delay, with err if set, and counts its calls.
type fakeEmbedder struct {
	delay time.Duration
	err   error
	calls int
}

func (f *fakeEmbedder) Embed(ctx context.Context, _ string, inputs []string) ([][]float32, error) {
	f.calls++
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(f.delay):
	}
	if f.err != nil {
		return nil, f.err
	}
	return [][]float32{{1, 2, 3}}, nil
}

func TestEmbed(t *testing.T) {
	tests := []struct {
		name     string
		embedder *fakeEmbedder
		// searches is how many times the query is embedded in a row.
		searches      int
		wantEmbedding bool
		wantCalls     int
	}{
		{name: "a query is embedded once, then served from memory", embedder: &fakeEmbedder{}, searches: 3, wantEmbedding: true, wantCalls: 1},
		{name: "a failure gives no embedding and is asked again", embedder: &fakeEmbedder{err: errors.New("down")}, searches: 2, wantCalls: 2},
		{name: "an answer slower than the budget gives no embedding", embedder: &fakeEmbedder{delay: time.Second}, searches: 1, wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewOver(nil, tt.embedder, "articles", "words", time.Now)
			s.embedBudget = 20 * time.Millisecond

			var embedding []float32
			for range tt.searches {
				embedding = s.embed(context.Background(), "interest rates")
			}

			if got := embedding != nil; got != tt.wantEmbedding {
				t.Errorf("got an embedding = %v, want %v", got, tt.wantEmbedding)
			}
			if tt.embedder.calls != tt.wantCalls {
				t.Errorf("embedder called %d times, want %d", tt.embedder.calls, tt.wantCalls)
			}
		})
	}
}
