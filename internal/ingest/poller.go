package ingest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/temoto/robotstxt"
)

const (
	// robotsName is the name a robots.txt addresses this crawler by.
	robotsName = "news-search"
	// robotsTTL is how long a host's robots.txt is kept before it is read
	// again.
	robotsTTL = 24 * time.Hour

	// hostConcurrency is how many requests go to one host at once, on top
	// of feedConcurrency overall: some publishers have several feeds.
	hostConcurrency = 2

	// A feed that fails waits before its next request: backoffBase
	// doubled for each failure in a row (4 minutes after the first, so it
	// misses a pass, then 8, 16...), up to maxBackoff. A 429 or 503
	// naming a longer Retry-After gets it, up to maxRetryAfter: a
	// mistaken header mustn't silence a feed for good.
	backoffBase   = 2 * time.Minute
	maxBackoff    = time.Hour
	maxRetryAfter = 24 * time.Hour

	// failingAfter is how many failures in a row make a feed worth a
	// warning, quietAfter how long without a new article does.
	failingAfter = 3
	quietAfter   = 24 * time.Hour
)

// poller downloads the feeds pass after pass, as a publisher expects of a
// client that comes back every few minutes: it obeys robots.txt, asks
// only for what changed since its last visit, limits its requests per
// host, and leaves a failing feed alone for a while. What it remembers of
// each feed lives in memory: a restart costs one full download per feed.
type poller struct {
	client  *http.Client
	now     func() time.Time
	started time.Time

	mu     sync.Mutex
	feeds  map[string]*feedState
	robots map[string]*hostRobots
}

// feedState is what the poller remembers of one feed between passes.
type feedState struct {
	// etag and lastModified are the validators of the last download that
	// parsed, sent back so an unchanged feed answers 304.
	etag, lastModified string
	// failures counts the failures in a row; the feed isn't requested
	// before notBefore.
	failures  int
	notBefore time.Time
	// urls are the article URLs of the last download, lastNew the last
	// time a download held one that the one before didn't.
	urls    map[string]bool
	lastNew time.Time
	// quietWarned and disallowedWarned keep a warning to once per spell.
	quietWarned      bool
	disallowedWarned bool
}

// hostRobots is a host's robots.txt as last read. rules is nil when the
// host has none (a 4xx), which allows everything. unreadable is a 5xx or
// a failed request: the host is off-limits until a later pass reads it.
type hostRobots struct {
	rules      *robotstxt.RobotsData
	unreadable bool
	readAt     time.Time
}

// passStats counts what happened to the feeds in one pass.
type passStats struct {
	Downloaded  int
	NotModified int
	Failed      int
	Waiting     int
	Disallowed  int
}

func newPoller(client *http.Client, now func() time.Time) *poller {
	return &poller{
		client:  client,
		now:     now,
		started: now(),
		feeds:   make(map[string]*feedState),
		robots:  make(map[string]*hostRobots),
	}
}

// poll does one pass over sources and returns the articles of the feeds
// that changed. A feed that fails, waits or is disallowed brings none.
func (p *poller) poll(ctx context.Context, sources []Source) ([]Article, passStats) {
	p.readRobots(ctx, sources)

	var (
		mu       sync.Mutex
		articles []Article
		stats    passStats
		wg       sync.WaitGroup
		sem      = make(chan struct{}, feedConcurrency)
		hosts    = make(map[string]chan struct{})
	)
	for _, src := range sources {
		host := hostOf(src.URL)
		if hosts[host] == nil {
			hosts[host] = make(chan struct{}, hostConcurrency)
		}
		hostSem := hosts[host]

		wg.Add(1)
		go func() {
			defer wg.Done()
			hostSem <- struct{}{}
			defer func() { <-hostSem }()
			sem <- struct{}{}
			defer func() { <-sem }()

			items, outcome := p.pollOne(ctx, src)
			mu.Lock()
			defer mu.Unlock()
			articles = append(articles, items...)
			switch outcome {
			case downloaded:
				stats.Downloaded++
			case notModified:
				stats.NotModified++
			case failed:
				stats.Failed++
			case waiting:
				stats.Waiting++
			case disallowed:
				stats.Disallowed++
			}
		}()
	}
	wg.Wait()
	return articles, stats
}

type outcome int

const (
	downloaded outcome = iota
	notModified
	failed
	waiting
	disallowed
)

// pollOne requests one feed, unless robots.txt forbids it or it is
// waiting after a failure, and updates what the poller remembers of it.
func (p *poller) pollOne(ctx context.Context, src Source) ([]Article, outcome) {
	now := p.now()
	state := p.state(src.URL)

	if reason, ok := p.allowed(src.URL); !ok {
		if !state.disallowedWarned {
			slog.Warn("feed skipped", "source", src.Name, "url", src.URL, "reason", reason)
			state.disallowedWarned = true
		}
		return nil, disallowed
	}
	state.disallowedWarned = false

	if now.Before(state.notBefore) {
		return nil, waiting
	}

	resp, err := get(ctx, p.client, src.URL, state.etag, state.lastModified)
	var items []Article
	if err == nil && resp.status == http.StatusOK {
		items, err = Parse(src, bytes.NewReader(resp.body), now)
	}
	if err == nil && resp.status != http.StatusOK && resp.status != http.StatusNotModified {
		err = fmt.Errorf("status %d", resp.status)
	}
	if err != nil {
		p.recordFailure(src, state, resp, err, now)
		return nil, failed
	}

	state.failures = 0
	state.notBefore = time.Time{}
	if resp.status == http.StatusNotModified {
		p.warnIfQuiet(src, state, now)
		return nil, notModified
	}

	state.etag, state.lastModified = resp.etag, resp.lastModified
	urls := make(map[string]bool, len(items))
	for _, item := range items {
		urls[item.URL] = true
		if !state.urls[item.URL] {
			state.lastNew = now
			state.quietWarned = false
		}
	}
	state.urls = urls
	p.warnIfQuiet(src, state, now)
	return items, downloaded
}

// recordFailure counts a failure and sets how long the feed waits.
func (p *poller) recordFailure(src Source, state *feedState, resp response, cause error, now time.Time) {
	state.failures++
	wait := maxBackoff
	if state.failures < 16 {
		wait = min(backoffBase<<state.failures, maxBackoff)
	}
	if resp.status == http.StatusTooManyRequests || resp.status == http.StatusServiceUnavailable {
		wait = max(wait, min(resp.retryAfter, maxRetryAfter))
	}
	state.notBefore = now.Add(wait)

	slog.Warn("feed failed", "source", src.Name, "url", src.URL, "err", cause, "failures", state.failures, "retry_in", wait)
	if state.failures == failingAfter {
		slog.Warn("feed failing", "source", src.Name, "url", src.URL, "failures", state.failures)
	}
}

// warnIfQuiet warns, once per spell, about a feed that answers but has
// brought no new article for quietAfter. A feed that never brought one is
// measured from when the poller started.
func (p *poller) warnIfQuiet(src Source, state *feedState, now time.Time) {
	since := state.lastNew
	if since.IsZero() {
		since = p.started
	}
	if !state.quietWarned && now.Sub(since) >= quietAfter {
		slog.Warn("feed gone quiet", "source", src.Name, "url", src.URL, "last_new_article", since)
		state.quietWarned = true
	}
}

func (p *poller) state(feedURL string) *feedState {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.feeds[feedURL]
	if state == nil {
		state = &feedState{}
		p.feeds[feedURL] = state
	}
	return state
}

// allowed reports whether the host's robots.txt lets this crawler request
// feedURL, and why not otherwise.
func (p *poller) allowed(feedURL string) (reason string, ok bool) {
	u, err := url.Parse(feedURL)
	if err != nil {
		return "invalid url", false
	}
	p.mu.Lock()
	robots := p.robots[u.Host]
	p.mu.Unlock()
	switch {
	case robots == nil || robots.unreadable:
		return "robots.txt couldn't be read", false
	case robots.rules == nil:
		return "", true
	case !robots.rules.FindGroup(robotsName).Test(u.RequestURI()):
		return "disallowed by robots.txt", false
	}
	return "", true
}

// readRobots reads the robots.txt of every host of sources that has none
// in memory, an unreadable one, or one older than robotsTTL.
func (p *poller) readRobots(ctx context.Context, sources []Source) {
	now := p.now()
	due := make(map[string]string)
	p.mu.Lock()
	for _, src := range sources {
		u, err := url.Parse(src.URL)
		if err != nil {
			continue
		}
		if r := p.robots[u.Host]; r == nil || r.unreadable || now.Sub(r.readAt) >= robotsTTL {
			due[u.Host] = u.Scheme
		}
	}
	p.mu.Unlock()

	var wg sync.WaitGroup
	sem := make(chan struct{}, feedConcurrency)
	for host, scheme := range due {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			robots := readHostRobots(ctx, p.client, scheme, host)
			robots.readAt = now
			p.mu.Lock()
			p.robots[host] = robots
			p.mu.Unlock()
		}()
	}
	wg.Wait()
}

// readHostRobots requests a host's robots.txt and reads it as the
// standard (RFC 9309) says: a 2xx holds the rules, a 4xx means there are
// none, and a 5xx or a failed request means the host can't say, so
// nothing may be requested from it.
func readHostRobots(ctx context.Context, client *http.Client, scheme, host string) *hostRobots {
	resp, err := get(ctx, client, scheme+"://"+host+"/robots.txt", "", "")
	switch {
	case err != nil || resp.status >= 500:
		return &hostRobots{unreadable: true}
	case resp.status >= 400:
		return &hostRobots{}
	}
	rules, err := robotstxt.FromBytes(resp.body)
	if err != nil {
		return &hostRobots{}
	}
	return &hostRobots{rules: rules}
}

// response is what a request brought back.
type response struct {
	status             int
	body               []byte
	etag, lastModified string
	// retryAfter is how long the server asks to be left alone, 0 if it
	// doesn't say.
	retryAfter time.Duration
}

// get requests url as this crawler, with the validators of an earlier
// answer if any, and returns the answer whatever its status.
func get(ctx context.Context, client *http.Client, url, etag, lastModified string) (response, error) {
	ctx, cancel := context.WithTimeout(ctx, feedTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return response{}, err
	}
	req.Header.Set("User-Agent", userAgent)
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	if lastModified != "" {
		req.Header.Set("If-Modified-Since", lastModified)
	}
	resp, err := client.Do(req)
	if err != nil {
		return response{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxFeedBytes))
	if err != nil {
		return response{}, err
	}
	return response{
		status:       resp.StatusCode,
		body:         body,
		etag:         resp.Header.Get("ETag"),
		lastModified: resp.Header.Get("Last-Modified"),
		retryAfter:   retryAfter(resp.Header.Get("Retry-After"), time.Now()),
	}, nil
}

// retryAfter reads a Retry-After header, which is a number of seconds or
// a date.
func retryAfter(header string, now time.Time) time.Duration {
	if seconds, err := strconv.Atoi(header); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return 0
}

func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Host
}
