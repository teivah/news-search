package search

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	defaultLimit   = 10
	maxLimit       = 50
	requestTimeout = 10 * time.Second
)

type response struct {
	Query string `json:"query"`
	// Degraded is true when the query couldn't be embedded: the results
	// are the keyword matches only.
	Degraded bool `json:"degraded"`
	// CorrectedQuery is the query the results answer, when the one typed
	// matched nothing and had a misspelled word. exact=1 searches the
	// query as typed.
	CorrectedQuery string   `json:"corrected_query,omitempty"`
	Results        []Result `json:"results"`
}

// searcherFor returns the searcher a request asks for: with exact=1, one
// that doesn't correct the query's spelling.
func searcherFor(s *Searcher, r *http.Request) *Searcher {
	if r.URL.Query().Get("exact") == "1" {
		return s.Exact()
	}
	return s
}

// Handler serves GET /search?q=...&limit=...&exact=1, answering with JSON.
func Handler(s *Searcher) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := strings.TrimSpace(r.URL.Query().Get("q"))
		if query == "" {
			http.Error(w, "missing q", http.StatusBadRequest)
			return
		}
		limit := defaultLimit
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 {
				http.Error(w, "limit must be a positive number", http.StatusBadRequest)
				return
			}
			limit = min(n, maxLimit)
		}

		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()

		start := time.Now()
		answer, err := searcherFor(s, r).Search(ctx, query, limit)
		if err != nil {
			slog.Error("search failed", "query", query, "err", err)
			http.Error(w, "search failed", http.StatusBadGateway)
			return
		}
		slog.Info("search", "query", query, "results", len(answer.Results), "degraded", answer.Degraded, "corrected", answer.Corrected, "took", time.Since(start).Round(time.Millisecond))

		results := answer.Results
		if results == nil {
			results = []Result{}
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(response{Query: query, Degraded: answer.Degraded, CorrectedQuery: answer.Corrected, Results: results})
	})
}
