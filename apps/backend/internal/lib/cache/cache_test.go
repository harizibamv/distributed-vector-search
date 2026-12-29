package cache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServesStaleOnlyDuringOutages(t *testing.T) {
	down, gone := errors.New("down"), errors.New("revoked")
	now := time.Unix(0, 0)
	c := New[string, int](10, time.Minute, 5*time.Minute, func() time.Time { return now }, func(e error) bool { return errors.Is(e, down) })
	var err error
	loads := 0
	get := func() (int, error) {
		return c.Get(context.Background(), "k", func(context.Context) (int, error) { loads++; return loads, err })
	}
	v, e := get()
	require.NoError(t, e)
	require.Equal(t, 1, v)
	v, _ = get()
	require.Equal(t, 1, v, "fresh values are not reloaded")

	now, err = now.Add(2*time.Minute), down
	v, e = get()
	require.NoError(t, e)
	require.Equal(t, 1, v)
	now = now.Add(5 * time.Minute)
	_, e = get()
	require.ErrorIs(t, e, down, "6 minutes is the limit")

	err = nil
	_, _ = get()
	now, err = now.Add(2*time.Minute), gone
	_, e = get()
	require.ErrorIs(t, e, gone, "a revoked key stops working even though a value is cached")
	err = down
	_, e = get()
	require.ErrorIs(t, e, down)
}

func TestSizeIsBounded(t *testing.T) {
	c := New[int, int](10, time.Hour, 0, time.Now, func(error) bool { return false })
	for i := range 1000 {
		_, _ = c.Get(context.Background(), i, func(context.Context) (int, error) { return i, nil })
	}
	require.LessOrEqual(t, len(c.m), 10)
}
