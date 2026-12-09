// Package eval measures search quality on a frozen corpus: feeds captured
// once (Capture), queries written by hand, each query's candidate
// articles graded once by Jev (Judge), and a run that searches the corpus
// as of its capture time and scores the results (Run).
package eval

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// The files under the eval directory.
const (
	manifestFile = "manifest.json"
	queriesFile  = "queries.json"
	gradesFile   = "grades.json"
	storiesFile  = "stories.json"
	feedsDir     = "feeds"
)

// Manifest describes a capture: when it was taken, and each feed's file.
type Manifest struct {
	CapturedAt time.Time `json:"captured_at"`
	Feeds      []Feed    `json:"feeds"`
}

type Feed struct {
	Source string `json:"source"`
	URL    string `json:"url"`
	// File is the feed as served, gzipped, relative to the eval directory.
	File string `json:"file"`
}

// NoAnswer is the type of a query the corpus holds nothing on: the right
// answer is no result.
const NoAnswer = "no-answer"

// Typo is the type of a query misspelling another one: the search should
// answer it as it answers that one.
const Typo = "typo"

type Query struct {
	Query string `json:"query"`
	// Type groups queries in the report: breaking, ongoing, background,
	// paraphrase, name, broad, Typo or NoAnswer.
	Type string `json:"type"`
	// Misspells is, for a Typo query, the query it is a misspelling of:
	// its right results are that query's.
	Misspells string `json:"misspells,omitempty"`
}

// GradedAs is the query whose grades say what q's right results are: q
// itself, or the query it misspells.
func (q Query) GradedAs() string {
	if q.Misspells != "" {
		return q.Misspells
	}
	return q.Query
}

// Grade is Jev's judgment of how relevant an article is to a query, from
// 0 (irrelevant) to 3 (highly relevant). The article is named by its URL,
// which a reload of the corpus keeps.
type Grade struct {
	Query string  `json:"query"`
	URL   string  `json:"url"`
	Grade float64 `json:"grade"`
}

// Grades indexes the judgments by query, then URL.
type Grades map[string]map[string]float64

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

func writeJSON(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func readManifest(dir string) (Manifest, error) {
	var m Manifest
	err := readJSON(filepath.Join(dir, manifestFile), &m)
	return m, err
}

func readQueries(dir string) ([]Query, error) {
	var queries []Query
	err := readJSON(filepath.Join(dir, queriesFile), &queries)
	return queries, err
}

// readGrades returns the stored judgments; none if the file doesn't exist
// yet.
func readGrades(dir string) (Grades, error) {
	var list []Grade
	if err := readJSON(filepath.Join(dir, gradesFile), &list); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	grades := make(Grades)
	for _, g := range list {
		if grades[g.Query] == nil {
			grades[g.Query] = make(map[string]float64)
		}
		grades[g.Query][g.URL] = g.Grade
	}
	return grades, nil
}

// writeGrades stores the judgments sorted by query then URL, so the file
// diffs cleanly.
func writeGrades(dir string, grades Grades) error {
	var list []Grade
	for query, byURL := range grades {
		for url, grade := range byURL {
			list = append(list, Grade{Query: query, URL: url, Grade: grade})
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Query != list[j].Query {
			return list[i].Query < list[j].Query
		}
		return list[i].URL < list[j].URL
	})
	return writeJSON(filepath.Join(dir, gradesFile), list)
}

// sameStoryFrom is how sure Jev must be for two articles to count as the
// same story.
const sameStoryFrom = 0.5

// StoryPair is Jev's judgment of whether two articles tell the same news
// story, whatever the query: Same is how sure it is that they do, from 0
// to 1. A is the smaller URL.
type StoryPair struct {
	A    string  `json:"a"`
	B    string  `json:"b"`
	Same float64 `json:"same"`
}

// Stories indexes the same-story judgments by pair of URLs.
type Stories map[[2]string]float64

func pairKey(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

// Same reports whether a and b were judged the same story, and whether
// the pair was judged at all. An unjudged pair isn't the same story:
// only pairs similar enough to be are put to the judge.
func (s Stories) Same(a, b string) (same, judged bool) {
	v, judged := s[pairKey(a, b)]
	return v >= sameStoryFrom, judged
}

// readStories returns the stored same-story judgments; none if the file
// doesn't exist yet.
func readStories(dir string) (Stories, error) {
	var list []StoryPair
	if err := readJSON(filepath.Join(dir, storiesFile), &list); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	stories := make(Stories, len(list))
	for _, p := range list {
		stories[pairKey(p.A, p.B)] = p.Same
	}
	return stories, nil
}

func writeStories(dir string, stories Stories) error {
	list := make([]StoryPair, 0, len(stories))
	for key, same := range stories {
		list = append(list, StoryPair{A: key[0], B: key[1], Same: same})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].A != list[j].A {
			return list[i].A < list[j].A
		}
		return list[i].B < list[j].B
	})
	return writeJSON(filepath.Join(dir, storiesFile), list)
}
