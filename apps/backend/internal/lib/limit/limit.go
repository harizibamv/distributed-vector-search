// Package limit restricts how fast and how much at once a tenant and its users may call the API.
package limit

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// The script is a token bucket in its GCRA form: one timestamp per key instead of a counter and a time. It
// checks all keys before it takes from any, so a request refused for its user costs the tenant nothing.
// Redis provides the clock, so API processes need not agree on the time.
var script = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + t[2] / 1000
local new = {}
for i, key in ipairs(KEYS) do
  local gap = 1000 / tonumber(ARGV[i])
  local at = math.max(tonumber(redis.call('GET', key) or now), now)
  local wait = at + gap - 1000 - now
  if wait > 0 then return math.ceil(wait) end
  new[i] = at + gap
end
for i, key in ipairs(KEYS) do redis.call('SET', key, string.format('%.3f', new[i]), 'PX', 2000) end
return 0`)

const (
	redisTimeout = 50 * time.Millisecond
	// probeEvery is how often a request tries Redis while it is down. The others do not wait for it.
	probeEvery = 250 * time.Millisecond
)

// Bucket names a limit in requests per second. Bursts of one second's worth are allowed.
type Bucket struct {
	Key  string
	Rate int
}

// Limiter enforces rates in Redis, and in this process alone while Redis is down.
type Limiter struct {
	rdb       redis.Scripter
	instances int
	now       func() time.Time
	degraded  atomic.Bool
	onChange  func(degraded bool, err error)

	mu        sync.Mutex
	local     map[string]time.Time
	nextProbe time.Time
}

// New returns a limiter. instances is the number of API processes that share the limit during an outage.
func New(rdb redis.Scripter, instances int, now func() time.Time, onChange func(bool, error)) *Limiter {
	return &Limiter{rdb: rdb, instances: max(instances, 1), now: now, onChange: onChange, local: map[string]time.Time{}}
}

// Allow takes one request from every bucket. If it may not proceed, wait says when to try again.
func (l *Limiter) Allow(ctx context.Context, buckets ...Bucket) (ok bool, wait time.Duration) {
	if l.degraded.Load() && !l.probe() {
		return l.allowLocal(buckets)
	}
	keys, args := make([]string, len(buckets)), make([]any, len(buckets))
	for i, b := range buckets {
		keys[i], args[i] = "vectordb:rate:"+b.Key, b.Rate
	}
	rctx, cancel := context.WithTimeout(ctx, redisTimeout)
	defer cancel()
	ms, err := script.Run(rctx, l.rdb, keys, args...).Int64()
	if l.degraded.CompareAndSwap(err == nil, err != nil) && l.onChange != nil {
		l.onChange(err != nil, err)
	}
	if err != nil {
		return l.allowLocal(buckets)
	}
	return ms == 0, time.Duration(ms) * time.Millisecond
}

func (l *Limiter) probe() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Before(l.nextProbe) {
		return false
	}
	l.nextProbe = now.Add(probeEvery)
	return true
}

// Degraded reports whether the last decision was made without Redis.
func (l *Limiter) Degraded() bool { return l.degraded.Load() }

const maxLocalKeys = 100_000

func (l *Limiter) allowLocal(buckets []Bucket) (bool, time.Duration) {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.local) > maxLocalKeys {
		for k, at := range l.local {
			if at.Before(now) {
				delete(l.local, k)
			}
		}
	}
	next := make([]time.Time, len(buckets))
	for i, b := range buckets {
		gap := time.Duration(math.Ceil(float64(time.Second) * float64(l.instances) / float64(b.Rate)))
		at := l.local[b.Key]
		if at.Before(now) {
			at = now
		}
		next[i] = at.Add(gap)
		// A rate below one per second and process still allows single requests.
		if wait := next[i].Sub(now) - max(time.Second, gap); wait > 0 {
			return false, wait
		}
	}
	for i, b := range buckets {
		l.local[b.Key] = next[i]
	}
	return true, 0
}

// Concurrency limits requests in progress per key within this process.
type Concurrency struct {
	mu sync.Mutex
	m  map[string]int
}

// NewConcurrency returns an empty limiter.
func NewConcurrency() *Concurrency { return &Concurrency{m: map[string]int{}} }

// Acquire takes a slot. The caller must call release if ok.
func (c *Concurrency) Acquire(key string, limit int) (release func(), ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m[key] >= limit {
		return nil, false
	}
	c.m[key]++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.m[key]--; c.m[key] == 0 {
			delete(c.m, key)
		}
	}, true
}
