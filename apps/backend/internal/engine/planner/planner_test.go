package planner

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChoose(t *testing.T) {
	for _, c := range []struct {
		rows     int
		fraction float64
		want     Strategy
	}{
		{1_000_000, 0.001, Exact}, {1_000_000, 0.02, Filtered}, {1_000_000, 0.9, PostFilter},
		{4_000, 1, Exact}, {100_000, 0.04, Exact}, {100_000, 0.06, Filtered},
	} {
		require.Equal(t, c.want, Default.Choose(c.rows, c.fraction), "%+v", c)
	}
}

func TestEffortGrowsAsMatchesGetRarer(t *testing.T) {
	require.Equal(t, 100, FilteredEf(100, 1))
	require.Greater(t, FilteredEf(100, 0.02), 300)
	require.LessOrEqual(t, FilteredEf(900, 0.0001), 1000)
	require.Greater(t, PostFetch(10, 0.5), 20)
}
