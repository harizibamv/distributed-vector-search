package hnsw

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"vectordb/internal/engine/distance"
)

// Limits on the settings. MaxM keeps a corrupt file from asking for huge allocations.
const (
	MinM     = 2
	MaxM     = 128
	maxLevel = 30
)

// Config holds the build settings from the paper.
type Config struct {
	M              int
	EfConstruction int
	// Seed makes level assignment repeatable.
	Seed uint64
	// Workers is the number of goroutines. Zero means one per CPU.
	Workers int
}

// ErrConfig reports unusable settings.
var ErrConfig = errors.New("hnsw: M must be 2 to 128 and efConstruction at least 1")

type builder struct {
	*Graph
	cfg   Config
	dist  distance.Func
	dim   int
	data  []float32
	locks []sync.Mutex
}

// Build indexes data, which holds vectors of length dim one after another.
//
// All levels are drawn before the first insertion. That gives two simplifications: the arrays never
// grow, and the row with the highest level goes in first, so the entry point never changes and needs
// no lock.
func Build(ctx context.Context, dist distance.Func, dim int, data []float32, cfg Config) (*Graph, error) {
	if cfg.M < MinM || cfg.M > MaxM || cfg.EfConstruction < 1 {
		return nil, ErrConfig
	}
	n := len(data) / dim
	g := &Graph{m: cfg.M, n: n, base: make([]uint32, n*(2*cfg.M+1)), upperAt: make([]uint32, n+1)}
	rng := rand.New(rand.NewPCG(cfg.Seed, 0x6e617669)) //nolint:gosec // level choice is not a secret
	mult := 1 / math.Log(float64(cfg.M))
	top, offset := 0, uint32(0)
	for row := range n {
		level := min(int(-math.Log(1-rng.Float64())*mult), maxLevel)
		if level > top {
			top, g.entry = level, uint32(row)
		}
		offset += uint32(level * (cfg.M + 1))
		g.upperAt[row+1] = offset
	}
	g.upper = make([]uint32, offset)

	b := &builder{Graph: g, cfg: cfg, dist: dist, dim: dim, data: data, locks: make([]sync.Mutex, n)}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	workers = min(workers, n/64+1)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			ins := &inserter{builder: b}
			for ctx.Err() == nil {
				row := next.Add(1) - 1
				if row >= int64(n) {
					return
				}
				if r := uint32(row); r != g.entry {
					ins.insert(r)
				}
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return g, b.repair(ctx)
}

// repair makes every row reachable on layer 0. Pruning keeps only links that improve the search, so it
// can drop the last link to a row or to a group of near-identical rows.
//
// Each step links one unreachable row u from its nearest reachable row v. If v is full, u takes the
// place of v's farthest neighbour x and links to x itself, so x stays reachable through u. The set of
// reachable rows therefore only grows, and one pass is enough.
func (b *builder) repair(ctx context.Context) error {
	if b.n == 0 {
		return nil
	}
	seen := make([]bool, b.n)
	seen[b.entry] = true
	b.markReachable(seen, b.entry)
	in := &inserter{builder: b}
	for row := range uint32(b.n) {
		if seen[row] {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		q := b.vec(row)
		near := in.searchLayer(q, []Candidate{{b.dist(q, b.vec(b.entry)), b.entry}}, 0)
		from := near[0].Row
		for _, c := range near {
			if len(b.links(c.Row, 0)) < b.maxLinks(0) {
				from = c.Row
				break
			}
		}
		b.linkReachable(from, row)
		seen[row] = true
		b.markReachable(seen, row)
	}
	return nil
}

func (b *builder) linkReachable(from, row uint32) {
	fb, limit := b.block(from, 0), uint32(b.maxLinks(0))
	if fb[0] < limit {
		fb[0]++
		fb[fb[0]] = row
		return
	}
	v, far, farDist := b.vec(from), uint32(1), float32(math.Inf(-1))
	for i, l := range b.links(from, 0) {
		if d := b.dist(v, b.vec(l)); d > farDist {
			far, farDist = uint32(i+1), d
		}
	}
	displaced := fb[far]
	fb[far] = row
	if slices.Contains(b.links(row, 0), displaced) {
		return
	}
	rb := b.block(row, 0)
	if rb[0] < limit {
		rb[0]++
	}
	rb[rb[0]] = displaced
}

func (g *Graph) markReachable(seen []bool, from uint32) {
	stack := []uint32{from}
	for len(stack) > 0 {
		row := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, l := range g.links(row, 0) {
			if !seen[l] {
				seen[l] = true
				stack = append(stack, l)
			}
		}
	}
}

func (b *builder) vec(row uint32) []float32 {
	i := int(row) * b.dim
	return b.data[i : i+b.dim : i+b.dim]
}

// inserter is one worker and its scratch memory.
type inserter struct {
	*builder
	st       state
	linkBuf  []uint32
	selected [maxLevel + 1][]Candidate
	pruneBuf []Candidate
}

func (in *inserter) copyLinks(row uint32, level int) []uint32 {
	in.locks[row].Lock()
	in.linkBuf = append(in.linkBuf[:0], in.links(row, level)...)
	in.locks[row].Unlock()
	return in.linkBuf
}

func (in *inserter) insert(row uint32) {
	q := in.vec(row)
	cur := Candidate{in.dist(q, in.vec(in.entry)), in.entry}
	level := in.level(row)
	for l := in.level(in.entry); l > level; l-- {
		for moved := true; moved; {
			moved = false
			for _, nb := range in.copyLinks(cur.Row, l) {
				if c := (Candidate{in.dist(q, in.vec(nb)), nb}); closer(c, cur) {
					cur, moved = c, true
				}
			}
		}
	}
	entry := []Candidate{cur}
	for l := level; l >= 0; l-- {
		entry = in.searchLayer(q, entry, l)
		in.selected[l] = in.choose(in.selected[l][:0], row, entry, in.cfg.M)
	}

	// The row's own links are complete on every level before any other row can point to it. Otherwise
	// a parallel insertion could walk into a row with no way out.
	in.locks[row].Lock()
	for l := 0; l <= level; l++ {
		b := in.block(row, l)
		for i, c := range in.selected[l] {
			b[i+1] = c.Row
		}
		b[0] = uint32(len(in.selected[l]))
	}
	in.locks[row].Unlock()
	for l := 0; l <= level; l++ {
		for _, c := range in.selected[l] {
			in.addLink(c.Row, row, c.Dist, l)
		}
	}
}

// searchLayer is algorithm 2 of the paper. It returns up to efConstruction rows, nearest first.
func (in *inserter) searchLayer(q []float32, entry []Candidate, level int) []Candidate {
	s, ef := &in.st, in.cfg.EfConstruction
	s.reset(in.n)
	for _, c := range entry {
		s.visit(c.Row)
		s.frontier.push(c)
		s.found.push(c)
	}
	for len(s.frontier) > 0 {
		c := s.frontier.pop()
		if len(s.found) >= ef && closer(s.found[0], c) {
			break
		}
		for _, nb := range in.copyLinks(c.Row, level) {
			if !s.visit(nb) {
				continue
			}
			n := Candidate{in.dist(q, in.vec(nb)), nb}
			if len(s.found) >= ef && !closer(n, s.found[0]) {
				continue
			}
			s.frontier.push(n)
			s.found.push(n)
			if len(s.found) > ef {
				s.found.pop()
			}
		}
	}
	return s.found.drain(ef)
}

// choose is the neighbour heuristic (algorithm 4): take candidates from near to far, and skip one that
// is closer to a neighbour already taken than to the row itself. The links then point in different
// directions, which keeps separate clusters connected. candidates must be sorted.
func (in *inserter) choose(out []Candidate, row uint32, candidates []Candidate, m int) []Candidate {
	self := in.dist(in.vec(row), in.vec(row))
	copies := 0
next:
	for _, c := range candidates {
		if len(out) >= m {
			break
		}
		if c.Row == row {
			continue
		}
		v := in.vec(c.Row)
		// Exact copies could fill every slot and cut a group of duplicates off from the rest.
		if c.Dist == self && in.dist(v, v) == self {
			if copies >= m/2 {
				continue
			}
			copies++
		}
		for _, taken := range out {
			if in.dist(v, in.vec(taken.Row)) < c.Dist {
				continue next
			}
		}
		out = append(out, c)
	}
	return out
}

// addLink adds a link from one row to another, and prunes the row's links if they are full.
func (in *inserter) addLink(from, to uint32, d float32, level int) {
	in.locks[from].Lock()
	defer in.locks[from].Unlock()
	b := in.block(from, level)
	count, limit := int(b[0]), in.maxLinks(level)
	if count < limit {
		b[count+1] = to
		b[0]++
		return
	}
	v := in.vec(from)
	all := append(in.pruneBuf[:0], Candidate{d, to})
	for _, nb := range b[1 : 1+count] {
		all = append(all, Candidate{in.dist(v, in.vec(nb)), nb})
	}
	sortCandidates(all)
	kept := in.choose(nil, from, all, limit)
	for i, c := range kept {
		b[i+1] = c.Row
	}
	b[0] = uint32(len(kept))
	in.pruneBuf = all
}
