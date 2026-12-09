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

type Query struct {
	Query string `json:"query"`
	// Type groups queries in the report: breaking, ongoing, background,
	// paraphrase, name, broad, or NoAnswer.
	Type string `json:"type"`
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
