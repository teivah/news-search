package eval

import (
	"math"
	"testing"

	"github.com/teivah/news-search/internal/search"
)

func TestNDCG(t *testing.T) {
	grades := map[string]float64{"best": 3, "best again": 3, "good": 2, "poor": 0}
	// "best again" tells the same story as "best".
	stories := Stories{pairKey("best", "best again"): 0.9, pairKey("best", "good"): 0.1}
	results := func(urls ...string) []search.Result {
		out := make([]search.Result, len(urls))
		for i, u := range urls {
			out[i] = search.Result{URL: u}
		}
		return out
	}

	tests := []struct {
		name       string
		results    []search.Result
		want       float64
		wantGraded int
		wantRepeat int
	}{
		{
			name:       "the graded articles from best to worst score 1",
			results:    results("best", "good", "poor"),
			want:       1,
			wantGraded: 3,
		},
		{
			// (2 + 3/log2(3)) / (3 + 2/log2(3))
			name:       "a better article below a worse one scores less",
			results:    results("good", "best"),
			want:       0.9134,
			wantGraded: 2,
		},
		{
			// 3 / (3 + 2/log2(3))
			name:       "a missing good article scores less",
			results:    results("best"),
			want:       0.7039,
			wantGraded: 1,
		},
		{
			// (0 + 3/log2(3)) / (3 + 2/log2(3))
			name:       "an ungraded result counts as 0 and isn't counted as graded",
			results:    results("unknown", "best"),
			want:       0.4441,
			wantGraded: 1,
		},
		{
			// 3 / (3 + 2/log2(3)): the repeat gains nothing, and the best
			// list holds the story once.
			name:       "an article telling a story again gains nothing",
			results:    results("best", "best again"),
			want:       0.7039,
			wantGraded: 2,
			wantRepeat: 1,
		},
		{
			name:    "no result scores 0",
			results: nil,
			want:    0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, graded, repeats := ndcg(tt.results, grades, stories)
			if math.Abs(got-tt.want) > 0.0001 {
				t.Errorf("ndcg = %.4f, want %.4f", got, tt.want)
			}
			if graded != tt.wantGraded {
				t.Errorf("graded = %d, want %d", graded, tt.wantGraded)
			}
			if repeats != tt.wantRepeat {
				t.Errorf("repeats = %d, want %d", repeats, tt.wantRepeat)
			}
		})
	}
}

func TestThreshold(t *testing.T) {
	grades := map[string]float64{"good": 3, "folded": 2, "missed": 2.5, "mid": 1.5, "bad": 0.2, "dropped": 0}
	results := []search.Result{
		{URL: "good", Related: []search.Related{{URL: "folded"}}},
		{URL: "bad"},
		{URL: "ungraded"},
	}

	returned, good, goodMissed, badReturned := threshold(results, grades)

	if returned != 4 || good != 3 || goodMissed != 1 || badReturned != 1 {
		t.Errorf("threshold = %d returned, %d good, %d good missed, %d bad returned; want 4, 3, 1, 1", returned, good, goodMissed, badReturned)
	}
}

func TestBad(t *testing.T) {
	grades := map[string]float64{"good": 3, "mid": 1, "bad": 0.9}
	results := []search.Result{{URL: "good"}, {URL: "mid"}, {URL: "bad"}, {URL: "ungraded"}}

	if got := bad(results, grades); got != 1 {
		t.Errorf("bad = %d, want 1", got)
	}
}
