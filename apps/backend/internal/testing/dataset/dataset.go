// Package dataset generates deterministic, clustered vectors for tests and load tests.
//
// Uniform random vectors in high dimensions are almost equidistant, which makes recall numbers
// meaningless. Real embeddings form clusters on a much lower-dimensional surface, so each vector here
// is a cluster centre plus noise in a small number of latent directions.
package dataset

import "math/rand/v2"

const (
	latentDims  = 16
	spread      = 0.6
	isotropic   = 0.02
	pcgSequence = 0x9e3779b97f4a7c15
)

// Clustered is a seeded generator. It is not safe for concurrent use.
type Clustered struct {
	dim     int
	centres [][]float32
	basis   [][]float32
	rng     *rand.Rand
}

// NewClustered returns a generator whose centres depend only on seed, dim and clusters.
func NewClustered(seed uint64, dim, clusters int) *Clustered {
	c := &Clustered{dim: dim, rng: newRand(seed, pcgSequence)}
	c.centres = c.gaussians(clusters)
	c.basis = c.gaussians(latentDims)
	return c
}

func newRand(seed, seq uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seq)) //nolint:gosec // synthetic data must be repeatable
}

// Fork returns a generator with the same clusters but an independent stream of vectors.
func (c *Clustered) Fork(seed uint64) *Clustered {
	cp := *c
	cp.rng = newRand(seed, pcgSequence+1)
	return &cp
}

func (c *Clustered) gaussians(n int) [][]float32 {
	out := make([][]float32, n)
	for i := range out {
		out[i] = make([]float32, c.dim)
		for d := range out[i] {
			out[i][d] = float32(c.rng.NormFloat64())
		}
	}
	return out
}

// Next fills dst with one vector.
func (c *Clustered) Next(dst []float32) {
	copy(dst, c.centres[c.rng.IntN(len(c.centres))])
	for _, dir := range c.basis {
		w := float32(c.rng.NormFloat64() * spread)
		for d := range dst {
			dst[d] += w * dir[d]
		}
	}
	for d := range dst {
		dst[d] += float32(c.rng.NormFloat64() * isotropic)
	}
}

// Vectors returns n vectors stored one after another.
func (c *Clustered) Vectors(n int) []float32 {
	out := make([]float32, n*c.dim)
	for i := range n {
		c.Next(out[i*c.dim : (i+1)*c.dim])
	}
	return out
}
