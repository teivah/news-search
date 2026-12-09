package search

import "testing"

func TestCorrectQuery(t *testing.T) {
	vocabulary := map[string]int{
		"wembanyama": 3, "jensen": 58, "benson": 1, "huang": 62,
		"league": 67, "tape": 2, "ireland": 5, "iceland": 2, "ukraine": 41,
	}
	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "a word one letter off is corrected", query: "wenbanyama", want: "wembanyama"},
		{name: "a long word two letters off is corrected", query: "wenbanyma", want: "wembanyama"},
		{name: "a shorter word two letters off isn't", query: "ukriane", want: "ukriane"},
		{name: "of two words as close, the one in most articles wins", query: "jenson huang", want: "jensen huang"},
		{name: "a short word isn't corrected", query: "tap", want: "tap"},
		{name: "a word of the corpus isn't corrected, however close to another", query: "iceland", want: "iceland"},
		{name: "a word far from any isn't corrected", query: "asdkjqwe", want: "asdkjqwe"},
		{name: "the rest of the query is kept as typed", query: "Champions Leage, results!", want: "Champions league, results!"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, changed := correctQuery(tt.query, vocabulary)
			if got != tt.want {
				t.Errorf("correctQuery(%q) = %q, want %q", tt.query, got, tt.want)
			}
			if changed != (tt.want != tt.query) {
				t.Errorf("changed = %v", changed)
			}
		})
	}
}
