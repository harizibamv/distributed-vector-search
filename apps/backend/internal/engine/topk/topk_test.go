package topk

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKeepsSmallestInOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	less := func(a, b int) bool { return a < b }
	for n := range 60 {
		in := make([]int, n)
		for i := range in {
			in[i] = rng.IntN(20)
		}
		h := New(10, less)
		for _, v := range in {
			h.Push(v)
		}
		slices.Sort(in)
		require.Equal(t, in[:min(10, n)], h.Sorted())
	}
}

func TestZeroCapacityKeepsNothing(t *testing.T) {
	h := New(0, func(a, b int) bool { return a < b })
	h.Push(1)
	require.Empty(t, h.Sorted())
}
