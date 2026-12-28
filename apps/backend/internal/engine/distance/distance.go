// Package distance implements the vector metrics. Lower is always closer.
package distance

import (
	"errors"
	"fmt"
	"math"
)

// Metric identifies a distance function. Its numeric value is stored on disk; never renumber it.
type Metric uint8

// Supported metrics.
const (
	Cosine Metric = 1
	Dot    Metric = 2
	L2     Metric = 3
)

// Validation errors.
var (
	ErrDimension     = errors.New("vector has the wrong number of dimensions")
	ErrNotFinite     = errors.New("vector contains NaN or an infinite value")
	ErrZeroVector    = errors.New("a zero vector has no direction, so cosine distance is undefined")
	ErrUnknownMetric = errors.New("unknown metric")
)

// Func returns the distance between two vectors of equal length.
type Func func(a, b []float32) float32

// Kernels, replaced at start-up when the CPU supports a faster version.
var (
	dotKernel  = dotGo
	l2Kernel   = l2Go
	kernelName = "go"
)

// KernelName identifies the active implementation. Replicas must agree on it, because different
// kernels round differently and would break ties differently.
func KernelName() string { return kernelName }

// Parse converts a metric name.
func Parse(s string) (Metric, error) {
	switch s {
	case "cosine":
		return Cosine, nil
	case "dot":
		return Dot, nil
	case "l2":
		return L2, nil
	}
	return 0, fmt.Errorf("%w: %q", ErrUnknownMetric, s)
}

func (m Metric) String() string {
	switch m {
	case Cosine:
		return "cosine"
	case Dot:
		return "dot"
	case L2:
		return "l2"
	}
	return fmt.Sprintf("metric(%d)", uint8(m))
}

// Func returns the distance function. Cosine expects vectors already normalised by Prepare.
func (m Metric) Func() Func {
	switch m {
	case Cosine:
		return func(a, b []float32) float32 { return 1 - dotKernel(a, b) }
	case Dot:
		return func(a, b []float32) float32 { return -dotKernel(a, b) }
	case L2:
		return l2Kernel
	}
	panic("distance: " + m.String())
}

// Prepare converts v, in place, to the form the metric's function expects.
func (m Metric) Prepare(v []float32) error {
	if m != Cosine {
		return nil
	}
	// float64 holds the squared norm of any finite float32 vector without overflow or underflow.
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return ErrZeroVector
	}
	inv := 1 / math.Sqrt(sum)
	for i, x := range v {
		v[i] = float32(float64(x) * inv)
	}
	return nil
}

// Validate rejects vectors that would corrupt an index or give meaningless distances.
func Validate(v []float32, dim int) error {
	if len(v) != dim {
		return fmt.Errorf("%w: got %d, want %d", ErrDimension, len(v), dim)
	}
	for i, x := range v {
		if f := float64(x); math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("%w at position %d", ErrNotFinite, i)
		}
	}
	return nil
}

// Four independent sums let the CPU run the additions in parallel.

func dotGo(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		x, y := a[i:i+4:i+4], b[i:i+4:i+4]
		s0 += x[0] * y[0]
		s1 += x[1] * y[1]
		s2 += x[2] * y[2]
		s3 += x[3] * y[3]
	}
	for ; i < len(a); i++ {
		s0 += a[i] * b[i]
	}
	return s0 + s1 + s2 + s3
}

func l2Go(a, b []float32) float32 {
	b = b[:len(a)]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		x, y := a[i:i+4:i+4], b[i:i+4:i+4]
		d0, d1, d2, d3 := x[0]-y[0], x[1]-y[1], x[2]-y[2], x[3]-y[3]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	for ; i < len(a); i++ {
		d := a[i] - b[i]
		s0 += d * d
	}
	return s0 + s1 + s2 + s3
}
