package search

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

const (
	// correctFromLength is the length from which a query word the corpus
	// doesn't hold is taken for a misspelling. A shorter one has too many
	// neighbours to pick from ("tap": "tape", "taps", "top").
	correctFromLength = 5
	// A word is corrected to one a single edit away (a letter added,
	// removed or changed), or two for a word of twoEditsFromLength or
	// more, where a wrong neighbour is less likely.
	twoEditsFromLength = 8
)

// correct returns query with its misspelled words replaced by the
// corpus's spelling, and whether it changed anything. With no log of
// past queries to learn from, the corpus's own words say what a query
// word was meant to be.
func (s *Searcher) correct(ctx context.Context, query string) (string, bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT word, articles FROM `+s.words)
	if err != nil {
		return "", false, fmt.Errorf("read words: %w", err)
	}
	vocabulary := make(map[string]int)
	var (
		word     string
		articles int
	)
	if _, err := pgx.ForEachRow(rows, []any{&word, &articles}, func() error {
		vocabulary[word] = articles
		return nil
	}); err != nil {
		return "", false, fmt.Errorf("read words: %w", err)
	}
	corrected, changed := correctQuery(query, vocabulary)
	return corrected, changed, nil
}

// correctQuery replaces each word of query that vocabulary doesn't hold,
// and is long enough to be judged, with the closest word it does hold.
// vocabulary gives, for each word, how many articles hold it.
func correctQuery(query string, vocabulary map[string]int) (string, bool) {
	var (
		b       strings.Builder
		changed bool
		start   = -1
	)
	flush := func(end int) {
		if start < 0 {
			return
		}
		word := query[start:end]
		if better, ok := closest(strings.ToLower(word), vocabulary); ok {
			word, changed = better, true
		}
		b.WriteString(word)
		start = -1
	}
	for i, r := range query {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			if start < 0 {
				start = i
			}
			continue
		}
		flush(i)
		b.WriteRune(r)
	}
	flush(len(query))
	return b.String(), changed
}

// closest returns the vocabulary word nearest to word, which the
// vocabulary doesn't hold: the fewest edits away, within what its length
// allows, then the one most articles hold.
func closest(word string, vocabulary map[string]int) (string, bool) {
	length := utf8.RuneCountInString(word)
	if _, known := vocabulary[word]; known || length < correctFromLength {
		return "", false
	}
	maxEdits := 1
	if length >= twoEditsFromLength {
		maxEdits = 2
	}

	var (
		best      string
		bestEdits = maxEdits + 1
	)
	for candidate, articles := range vocabulary {
		if d := utf8.RuneCountInString(candidate) - length; d > maxEdits || -d > maxEdits {
			continue
		}
		edits := editDistance(word, candidate)
		switch {
		case edits > maxEdits || edits > bestEdits:
			continue
		case edits == bestEdits && articles < vocabulary[best]:
			continue
		case edits == bestEdits && articles == vocabulary[best] && candidate > best:
			continue
		}
		best, bestEdits = candidate, edits
	}
	return best, best != ""
}

// editDistance is the Levenshtein distance: how many letters to add,
// remove or change to turn a into b.
func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	previous := make([]int, len(rb)+1)
	for j := range previous {
		previous[j] = j
	}
	for i, x := range ra {
		current := make([]int, len(rb)+1)
		current[0] = i + 1
		for j, y := range rb {
			cost := 1
			if x == y {
				cost = 0
			}
			current[j+1] = min(previous[j+1]+1, current[j]+1, previous[j]+cost)
		}
		previous = current
	}
	return previous[len(rb)]
}
