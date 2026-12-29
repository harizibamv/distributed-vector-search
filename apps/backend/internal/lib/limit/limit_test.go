package limit

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestFallsBackToAShareOfTheLimitWhenRedisIsDown(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer rdb.Close()
	now := time.Unix(100, 0)
	changes := 0
	l := New(rdb, 2, func() time.Time { return now }, func(bool, error) { changes++ })
	count := func() (n int) {
		for range 50 {
			if ok, _ := l.Allow(context.Background(), Bucket{"t", 20}); ok {
				n++
			}
		}
		return n
	}
	require.Equal(t, 10, count(), "half of 20/s, because two processes share it")
	require.True(t, l.Degraded())
	require.Equal(t, 1, changes)
	now = now.Add(time.Second)
	require.Equal(t, 10, count())
}

func TestRefusedUserCostsTheTenantNothing(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer rdb.Close()
	now := time.Unix(100, 0)
	l := New(rdb, 1, func() time.Time { return now }, nil)
	for range 30 {
		l.Allow(context.Background(), Bucket{"t", 10}, Bucket{"noisy", 2})
	}
	n := 0
	for range 30 {
		if ok, _ := l.Allow(context.Background(), Bucket{"t", 10}, Bucket{"quiet", 100}); ok {
			n++
		}
	}
	require.Equal(t, 8, n)
}

func TestConcurrency(t *testing.T) {
	c := NewConcurrency()
	r1, ok := c.Acquire("t", 1)
	require.True(t, ok)
	_, ok = c.Acquire("t", 1)
	require.False(t, ok)
	r1()
	_, ok = c.Acquire("t", 1)
	require.True(t, ok)
}
