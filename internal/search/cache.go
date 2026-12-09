package search

import (
	"container/list"
	"strings"
	"sync"
)

// embeddingCache keeps the embeddings of the queries searched last, so a
// repeated query needs no call to Voyage: it answers faster, and still
// gets a full search while Voyage is down. A query's embedding never
// changes, so an entry doesn't expire; when the cache is full, the query
// searched longest ago makes room.
type embeddingCache struct {
	size int

	mu      sync.Mutex
	order   *list.List // most recently used first
	entries map[string]*list.Element
}

type cacheEntry struct {
	key       string
	embedding []float32
}

func newEmbeddingCache(size int) *embeddingCache {
	return &embeddingCache{size: size, order: list.New(), entries: make(map[string]*list.Element)}
}

func (c *embeddingCache) get(query string) ([]float32, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[cacheKey(query)]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(e)
	return e.Value.(*cacheEntry).embedding, true
}

func (c *embeddingCache) put(query string, embedding []float32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := cacheKey(query)
	if e, ok := c.entries[key]; ok {
		c.order.MoveToFront(e)
		e.Value.(*cacheEntry).embedding = embedding
		return
	}
	c.entries[key] = c.order.PushFront(&cacheEntry{key: key, embedding: embedding})
	if c.order.Len() > c.size {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(*cacheEntry).key)
	}
}

// cacheKey is the query without the spaces that don't change it. Its case
// is kept: "Apple" and "apple" don't embed the same.
func cacheKey(query string) string {
	return strings.Join(strings.Fields(query), " ")
}
