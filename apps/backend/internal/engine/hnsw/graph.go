// Package hnsw implements Hierarchical Navigable Small World graphs, following Malkov and Yashunin,
// "Efficient and robust approximate nearest neighbor search using HNSW graphs" (arXiv:1603.09320).
//
// A graph is built once over a fixed set of vectors and is then read-only, so searches need no locks.
// It stores only links; the caller owns the vectors.
package hnsw

import (
	"sync"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/topk"
)

// Candidate is a row and its distance to the query.
type Candidate struct {
	Dist float32
	Row  uint32
}

func closer(a, b Candidate) bool {
	return a.Dist < b.Dist || (a.Dist == b.Dist && a.Row < b.Row)
}

// Graph is a finished index over n rows.
type Graph struct {
	m     int
	n     int
	entry uint32

	// base holds layer 0: for each row, a link count and then room for 2M links.
	base []uint32
	// upper holds the layers above 0: for each row and level, a count and then room for M links.
	upper []uint32
	// upperAt[row] is the row's first block in upper; upperAt[row+1] is where it ends.
	upperAt []uint32

	states sync.Pool
}

// SearchOptions controls one search.
type SearchOptions struct {
	// Ef is the size of the candidate list. It is raised to k if smaller.
	Ef int
	// Allow limits results. Rows it rejects are still walked through, which keeps the graph connected.
	Allow func(row uint32) bool
	// MaxVisits stops the walk after about this many distance computations. Zero means no limit.
	MaxVisits int
}

// Stats describes the work one search did.
type Stats struct {
	Visited        int
	BudgetExceeded bool
}

// Len returns the number of rows.
func (g *Graph) Len() int { return g.n }

// SizeBytes returns the memory used by the links.
func (g *Graph) SizeBytes() int { return 4 * (len(g.base) + len(g.upper) + len(g.upperAt)) }

func (g *Graph) maxLinks(level int) int {
	if level == 0 {
		return 2 * g.m
	}
	return g.m
}

func (g *Graph) level(row uint32) int {
	return int(g.upperAt[row+1]-g.upperAt[row]) / (g.m + 1)
}

// block returns the count and link slots of a row at a level.
func (g *Graph) block(row uint32, level int) []uint32 {
	if level == 0 {
		w := 2*g.m + 1
		at := int(row) * w
		return g.base[at : at+w : at+w]
	}
	w := g.m + 1
	at := int(g.upperAt[row]) + (level-1)*w
	return g.upper[at : at+w : at+w]
}

func (g *Graph) links(row uint32, level int) []uint32 {
	b := g.block(row, level)
	return b[1 : 1+b[0]]
}

// Search returns up to k rows nearest to q, nearest first.
func (g *Graph) Search(dist distance.Func, data, q []float32, k int, o SearchOptions) ([]Candidate, Stats) {
	var st Stats
	if g.n == 0 || k <= 0 {
		return nil, st
	}
	dim := len(q)
	at := func(row uint32) []float32 { i := int(row) * dim; return data[i : i+dim : i+dim] }

	s, _ := g.states.Get().(*state)
	if s == nil {
		s = &state{}
	}
	defer g.states.Put(s)
	s.reset(g.n)

	cur := Candidate{dist(q, at(g.entry)), g.entry}
	st.Visited++
	for level := g.level(g.entry); level > 0; level-- {
		for moved := true; moved; {
			moved = false
			for _, nb := range g.links(cur.Row, level) {
				st.Visited++
				if c := (Candidate{dist(q, at(nb)), nb}); closer(c, cur) {
					cur, moved = c, true
				}
			}
		}
	}

	ef := max(o.Ef, k)
	s.visit(cur.Row)
	s.frontier.push(cur)
	if o.Allow == nil || o.Allow(cur.Row) {
		s.found.push(cur)
	}
	for len(s.frontier) > 0 {
		c := s.frontier.pop()
		if len(s.found) >= ef && closer(s.found[0], c) {
			break
		}
		if o.MaxVisits > 0 && st.Visited >= o.MaxVisits {
			st.BudgetExceeded = true
			break
		}
		for _, nb := range g.links(c.Row, 0) {
			if !s.visit(nb) {
				continue
			}
			st.Visited++
			n := Candidate{dist(q, at(nb)), nb}
			if len(s.found) >= ef && !closer(n, s.found[0]) {
				continue
			}
			s.frontier.push(n)
			if o.Allow == nil || o.Allow(nb) {
				s.found.push(n)
				if len(s.found) > ef {
					s.found.pop()
				}
			}
		}
	}
	return s.found.drain(k), st
}

// Exact returns the k nearest rows by comparing the query with every allowed row. It is the
// reference that recall is measured against.
func Exact(dist distance.Func, dim int, data, q []float32, k int, allow func(uint32) bool) []Candidate {
	h := topk.New(k, closer)
	for i := range len(data) / dim {
		if row := uint32(i); allow == nil || allow(row) {
			h.Push(Candidate{dist(q, data[i*dim:(i+1)*dim]), row})
		}
	}
	return h.Sorted()
}
