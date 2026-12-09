package ingest

import (
	"fmt"
	"net/url"
	"strings"
)

// canonicalize returns rawURL as the URL an article is stored and
// recognized under: host lowercased, fragment and tracking params (see
// isTrackingParam) dropped. So an article whose feed link gains, loses or
// changes its ?utm_source=rss is still one article. Every other query
// param is kept, as is: for some publishers it identifies the article
// (ABC News's story?id=).
func canonicalize(rawURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("scheme %q not http(s) in %q", u.Scheme, rawURL)
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("no hostname in %q", rawURL)
	}
	u.Host = strings.ToLower(u.Host)
	u.Fragment = ""
	u.RawFragment = ""

	// Filtered by hand rather than through url.Values, which would sort
	// and re-escape the params that stay.
	var kept []string
	for _, param := range strings.Split(u.RawQuery, "&") {
		name, _, _ := strings.Cut(param, "=")
		if param != "" && !isTrackingParam(name) {
			kept = append(kept, param)
		}
	}
	u.RawQuery = strings.Join(kept, "&")
	u.ForceQuery = false
	return u.String(), nil
}

// isTrackingParam reports whether a query param only says where a click
// came from, never which page it points to. The names are the generic
// ones plus those the feeds in Sources use.
func isTrackingParam(name string) bool {
	switch {
	case strings.HasPrefix(name, "utm_"):
		return true
	case strings.HasPrefix(name, "at_"): // BBC
		return true
	}
	switch name {
	case "fbclid", "gclid", "mc_cid", "mc_eid":
		return true
	case "maca", // Deutsche Welle
		"traffic_source", // Al Jazeera
		"icid",           // The Christian Science Monitor
		"mod":            // MarketWatch
		return true
	}
	return false
}
