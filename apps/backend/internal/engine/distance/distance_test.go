package distance

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKnownValues(t *testing.T) {
	a, b := []float32{1, 2, 3}, []float32{4, -5, 6}
	require.InDelta(t, 9+49+9, L2.Func()(a, b), 1e-5)
	require.InDelta(t, -(4 - 10 + 18), Dot.Func()(a, b), 1e-5)

	x, y := []float32{3, 0}, []float32{0, 5}
	require.NoError(t, Cosine.Prepare(x))
	require.NoError(t, Cosine.Prepare(y))
	require.InDelta(t, 1, Cosine.Func()(x, y), 1e-6)
	require.InDelta(t, 0, Cosine.Func()(x, x), 1e-6)
}

// Every length crosses the kernel's block sizes, so the tail handling is covered.
func TestActiveKernelMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for n := range 200 {
		a, b := make([]float32, n), make([]float32, n)
		var dot, l2 float64
		for i := range a {
			a[i], b[i] = rng.Float32()*2-1, rng.Float32()*2-1
			dot += float64(a[i]) * float64(b[i])
			d := float64(a[i]) - float64(b[i])
			l2 += d * d
		}
		require.InDelta(t, -dot, Dot.Func()(a, b), 1e-4, "dot n=%d", n)
		require.InDelta(t, l2, L2.Func()(a, b), 1e-4, "l2 n=%d", n)
		require.InDelta(t, dot, dotGo(a, b), 1e-4)
		require.InDelta(t, l2, l2Go(a, b), 1e-4)
	}
}

func TestR9_ValidateRejectsBadVectors(t *testing.T) {
	good := []float32{1, 2, 3}
	require.NoError(t, Validate(good, 3))
	require.ErrorIs(t, Validate(good, 4), ErrDimension)
	require.ErrorIs(t, Validate(nil, 3), ErrDimension)
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		for pos := range 3 {
			v := []float32{1, 2, 3}
			v[pos] = float32(bad)
			require.ErrorIs(t, Validate(v, 3), ErrNotFinite)
		}
	}
}

func TestR9_CosineRejectsZeroAndOverflowingVectors(t *testing.T) {
	require.ErrorIs(t, Cosine.Prepare([]float32{0, 0}), ErrZeroVector)
	require.NoError(t, L2.Prepare([]float32{0, 0}))

	// The squared norm overflows float32, but the vector is finite and must normalise cleanly.
	huge := []float32{math.MaxFloat32, math.MaxFloat32}
	require.NoError(t, Cosine.Prepare(huge))
	require.InDelta(t, math.Sqrt2/2, huge[0], 1e-6)

	tiny := []float32{math.SmallestNonzeroFloat32, 0}
	require.NoError(t, Cosine.Prepare(tiny))
	require.InDelta(t, 1, tiny[0], 1e-6)
}

func TestParse(t *testing.T) {
	for _, m := range []Metric{Cosine, Dot, L2} {
		got, err := Parse(m.String())
		require.NoError(t, err)
		require.Equal(t, m, got)
	}
	_, err := Parse("manhattan")
	require.ErrorIs(t, err, ErrUnknownMetric)
}

func BenchmarkDistance384(b *testing.B) {
	x, y := make([]float32, 384), make([]float32, 384)
	for i := range x {
		x[i], y[i] = float32(i), float32(384-i)
	}
	for name, f := range map[string]func(a, b []float32) float32{
		"dot/go": dotGo, "dot/active": dotKernel, "l2/go": l2Go, "l2/active": l2Kernel,
	} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				f(x, y)
			}
		})
	}
}
