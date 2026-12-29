// Package cache holds values that may be served for a while after their source goes down.
package cache

import (
	"context"
	"sync"
	"time"
)

type entry[V any] struct {
	v  V
	at time.Time
}

// Cache keeps values for ttl. If loading fails because the source is down, an expired value can be used for
// up to stale longer.
type Cache[K comparable, V any] struct {
	ttl, stale time.Duration
	max        int
	now        func() time.Time
	down       func(error) bool

	mu sync.Mutex
	m  map[K]entry[V]
}

// New returns a cache of at most size values. down tells an outage from a definite answer.
func New[K comparable, V any](size int, ttl, stale time.Duration, now func() time.Time, down func(error) bool) *Cache[K, V] {
	return &Cache[K, V]{ttl: ttl, stale: stale, max: size, now: now, down: down, m: map[K]entry[V]{}}
}

// Get returns the value for k, calling load if there is no fresh one.
func (c *Cache[K, V]) Get(ctx context.Context, k K, load func(context.Context) (V, error)) (V, error) {
	c.mu.Lock()
	e, ok := c.m[k]
	c.mu.Unlock()
	if ok && c.now().Sub(e.at) < c.ttl {
		return e.v, nil
	}
	v, err := load(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		if ok && c.down(err) && c.now().Sub(e.at) < c.ttl+c.stale {
			return e.v, nil
		}
		if !c.down(err) {
			delete(c.m, k) // the source gave a definite answer
		}
		var zero V
		return zero, err
	}
	if len(c.m) >= c.max {
		c.evict()
	}
	c.m[k] = entry[V]{v, c.now()}
	return v, nil
}

// evict drops unusable values, and if there are none, an arbitrary half.
func (c *Cache[K, V]) evict() {
	for k, e := range c.m {
		if c.now().Sub(e.at) >= c.ttl+c.stale {
			delete(c.m, k)
		}
	}
	for k := range c.m {
		if len(c.m) < c.max/2+1 {
			break
		}
		delete(c.m, k)
	}
}

// Delete forgets a value.
func (c *Cache[K, V]) Delete(k K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, k)
}
