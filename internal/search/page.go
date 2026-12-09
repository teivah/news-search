package search

import (
	"context"
	_ "embed"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

//go:embed page.html
var pageHTML string

type pageData struct {
	Query   string
	Results []Result
	// Degraded is true when the results are the keyword matches only.
	Degraded bool
	// Corrected is the query the results answer, when it isn't Query.
	Corrected string
	Took      time.Duration
	Error     string
}

// Page serves the search page: GET / is the search bar, GET /?q=... the
// bar and that query's results, &exact=1 without correcting its spelling.
func Page(s *Searcher) http.Handler {
	page := template.Must(template.New("page").Funcs(template.FuncMap{
		"ago": func(t time.Time) string { return ago(s.now().Sub(t)) },
	}).Parse(pageHTML))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := pageData{Query: strings.TrimSpace(r.URL.Query().Get("q"))}
		if data.Query != "" {
			ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
			defer cancel()

			start := time.Now()
			answer, err := searcherFor(s, r).Search(ctx, data.Query, defaultLimit)
			data.Took = time.Since(start).Round(time.Millisecond)
			if err != nil {
				slog.Error("search failed", "query", data.Query, "err", err)
				data.Error = "The search failed. Try again in a moment."
				w.WriteHeader(http.StatusBadGateway)
			}
			data.Results, data.Degraded, data.Corrected = answer.Results, answer.Degraded, answer.Corrected
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := page.Execute(w, data); err != nil {
			slog.Error("render page", "err", err)
		}
	})
}

// ago words an article's age: "just now", "12 min ago", "3 h ago", "2 d ago".
func ago(age time.Duration) string {
	switch {
	case age < time.Minute:
		return "just now"
	case age < time.Hour:
		return fmt.Sprintf("%d min ago", int(age.Minutes()))
	case age < 24*time.Hour:
		return fmt.Sprintf("%d h ago", int(age.Hours()))
	default:
		return fmt.Sprintf("%d d ago", int(age.Hours()/24))
	}
}
