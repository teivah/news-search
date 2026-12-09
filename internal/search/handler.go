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
	Degraded bool     `json:"degraded"`
	Results  []Result `json:"results"`
}

// Handler serves GET /search?q=...&limit=..., answering with JSON.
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
		results, degraded, err := s.Search(ctx, query, limit)
		if err != nil {
			slog.Error("search failed", "query", query, "err", err)
			http.Error(w, "search failed", http.StatusBadGateway)
			return
		}
		slog.Info("search", "query", query, "results", len(results), "degraded", degraded, "took", time.Since(start).Round(time.Millisecond))

		if results == nil {
			results = []Result{}
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(response{Query: query, Degraded: degraded, Results: results})
	})
}
