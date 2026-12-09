package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// site is a publisher's server: a robots.txt and feeds, each answering as
// the test sets it.
type site struct {
	*httptest.Server

	mu          sync.Mutex
	robots      string
	robotsCode  int
	status      int
	retryAfter  string
	etag        string
	items       []string
	requests    map[string]int
	conditional int
	inFlight    int
	maxInFlight int
}

func newSite(t *testing.T) *site {
	s := &site{robotsCode: http.StatusNotFound, status: http.StatusOK, items: []string{"a"}, requests: make(map[string]int)}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.Close)
	return s
}

func (s *site) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests[r.URL.Path]++
	s.inFlight++
	s.maxInFlight = max(s.maxInFlight, s.inFlight)
	robots, robotsCode, status, retryAfter, etag, items := s.robots, s.robotsCode, s.status, s.retryAfter, s.etag, s.items
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.inFlight--
		s.mu.Unlock()
	}()

	if r.URL.Path == "/robots.txt" {
		w.WriteHeader(robotsCode)
		fmt.Fprint(w, robots)
		return
	}
	time.Sleep(5 * time.Millisecond)
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	if status != http.StatusOK {
		w.WriteHeader(status)
		return
	}
	if etag != "" {
		if r.Header.Get("If-None-Match") == etag {
			s.mu.Lock()
			s.conditional++
			s.mu.Unlock()
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", etag)
	}
	fmt.Fprint(w, `<rss version="2.0"><channel><title>feed</title>`)
	for _, item := range items {
		fmt.Fprintf(w, `<item><title>%s</title><link>https://example.com/%s</link></item>`, item, item)
	}
	fmt.Fprint(w, `</channel></rss>`)
}

func (s *site) set(change func(s *site)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s)
}

func (s *site) feed(path string) Source { return Source{Name: "site", URL: s.URL + path} }

// clock is a time the test moves.
type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestPoller(c *clock) *poller {
	return newPoller(&http.Client{Timeout: 5 * time.Second}, c.now)
}

func TestPollAsksOnlyForWhatChanged(t *testing.T) {
	s := newSite(t)
	s.set(func(s *site) { s.etag = `"v1"` })
	c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	p := newTestPoller(c)
	feeds := []Source{s.feed("/feed")}

	first, firstStats := p.poll(context.Background(), feeds)
	second, secondStats := p.poll(context.Background(), feeds)
	s.set(func(s *site) { s.etag, s.items = `"v2"`, []string{"a", "b"} })
	third, thirdStats := p.poll(context.Background(), feeds)

	if len(first) != 1 || firstStats.Downloaded != 1 {
		t.Errorf("first pass: %d articles, %+v; want 1 article downloaded", len(first), firstStats)
	}
	if len(second) != 0 || secondStats.NotModified != 1 {
		t.Errorf("unchanged feed: %d articles, %+v; want none, not modified", len(second), secondStats)
	}
	if len(third) != 2 || thirdStats.Downloaded != 1 {
		t.Errorf("changed feed: %d articles, %+v; want 2 articles downloaded", len(third), thirdStats)
	}
}

func TestPollBacksOffAFailingFeed(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		retryAfter string
		// The feed isn't requested again after waited, and is after
		// another minute.
		waited time.Duration
	}{
		{name: "a failure waits twice the base", status: http.StatusInternalServerError, waited: 3 * time.Minute},
		{name: "a longer Retry-After is obeyed", status: http.StatusTooManyRequests, retryAfter: "1800", waited: 29 * time.Minute},
		{name: "Retry-After is capped at a day", status: http.StatusServiceUnavailable, retryAfter: "9999999", waited: 24*time.Hour - time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newSite(t)
			s.set(func(s *site) { s.status, s.retryAfter = tt.status, tt.retryAfter })
			c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
			p := newTestPoller(c)
			feeds := []Source{s.feed("/feed")}

			_, stats := p.poll(context.Background(), feeds)
			if stats.Failed != 1 {
				t.Fatalf("stats = %+v, want 1 failed", stats)
			}

			c.advance(tt.waited)
			_, stats = p.poll(context.Background(), feeds)
			if stats.Waiting != 1 || s.requests["/feed"] != 1 {
				t.Errorf("after %s: %+v, %d requests; want waiting, 1 request", tt.waited, stats, s.requests["/feed"])
			}

			s.set(func(s *site) { s.status, s.retryAfter = http.StatusOK, "" })
			c.advance(2 * time.Minute)
			articles, stats := p.poll(context.Background(), feeds)
			if stats.Downloaded != 1 || len(articles) != 1 {
				t.Errorf("after the wait: %+v, %d articles; want 1 downloaded", stats, len(articles))
			}
		})
	}
}

func TestPollDoublesTheWaitUntilASuccess(t *testing.T) {
	s := newSite(t)
	s.set(func(s *site) { s.status = http.StatusInternalServerError })
	c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	p := newTestPoller(c)
	feeds := []Source{s.feed("/feed")}

	// Two failures: the second one's wait is 8 minutes, not 4.
	p.poll(context.Background(), feeds)
	c.advance(5 * time.Minute)
	p.poll(context.Background(), feeds)
	c.advance(5 * time.Minute)
	if _, stats := p.poll(context.Background(), feeds); stats.Waiting != 1 {
		t.Errorf("5 minutes after a second failure: %+v, want waiting", stats)
	}

	// A success forgets them: the next failure waits 4 minutes again.
	s.set(func(s *site) { s.status = http.StatusOK })
	c.advance(5 * time.Minute)
	p.poll(context.Background(), feeds)
	s.set(func(s *site) { s.status = http.StatusInternalServerError })
	p.poll(context.Background(), feeds)
	c.advance(5 * time.Minute)
	if _, stats := p.poll(context.Background(), feeds); stats.Failed != 1 {
		t.Errorf("5 minutes after a first failure: %+v, want a new attempt", stats)
	}
}

func TestPollObeysRobots(t *testing.T) {
	tests := []struct {
		name       string
		robots     string
		robotsCode int
		wantFeed   bool
	}{
		{name: "no robots.txt allows everything", robotsCode: http.StatusNotFound, wantFeed: true},
		{name: "a rule for another path allows the feed", robots: "User-agent: *\nDisallow: /private/", robotsCode: http.StatusOK, wantFeed: true},
		{name: "a rule for every crawler is obeyed", robots: "User-agent: *\nDisallow: /feed", robotsCode: http.StatusOK},
		{name: "a rule naming this crawler is obeyed", robots: "User-agent: news-search\nDisallow: /\n\nUser-agent: *\nAllow: /", robotsCode: http.StatusOK},
		{name: "a robots.txt the host can't serve forbids everything", robotsCode: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newSite(t)
			s.set(func(s *site) { s.robots, s.robotsCode = tt.robots, tt.robotsCode })
			c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
			p := newTestPoller(c)

			articles, stats := p.poll(context.Background(), []Source{s.feed("/feed")})

			if got := s.requests["/feed"] == 1; got != tt.wantFeed {
				t.Errorf("feed requested = %v, want %v", got, tt.wantFeed)
			}
			if tt.wantFeed && len(articles) != 1 {
				t.Errorf("got %d articles, want 1", len(articles))
			}
			if !tt.wantFeed && stats.Disallowed != 1 {
				t.Errorf("stats = %+v, want 1 disallowed", stats)
			}
		})
	}
}

func TestPollReadsRobotsAgainWhenItCouldNot(t *testing.T) {
	s := newSite(t)
	s.set(func(s *site) { s.robotsCode = http.StatusInternalServerError })
	c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	p := newTestPoller(c)
	feeds := []Source{s.feed("/feed")}

	p.poll(context.Background(), feeds)
	s.set(func(s *site) { s.robotsCode = http.StatusNotFound })
	articles, _ := p.poll(context.Background(), feeds)
	p.poll(context.Background(), feeds)

	if len(articles) != 1 {
		t.Errorf("once robots.txt answers: %d articles, want 1", len(articles))
	}
	if s.requests["/robots.txt"] != 2 {
		t.Errorf("robots.txt requested %d times, want 2: a readable one is kept", s.requests["/robots.txt"])
	}
}

func TestPollLimitsRequestsPerHost(t *testing.T) {
	s := newSite(t)
	c := &clock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	p := newTestPoller(c)
	var feeds []Source
	for i := range 8 {
		feeds = append(feeds, s.feed(fmt.Sprintf("/feed%d", i)))
	}

	_, stats := p.poll(context.Background(), feeds)

	if stats.Downloaded != 8 {
		t.Errorf("stats = %+v, want 8 downloaded", stats)
	}
	if s.maxInFlight > hostConcurrency {
		t.Errorf("%d requests at once to one host, want at most %d", s.maxInFlight, hostConcurrency)
	}
}
