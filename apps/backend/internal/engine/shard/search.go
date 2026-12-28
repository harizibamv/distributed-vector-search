package shard

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/topk"
)

// Search limits.
const (
	MaxK  = 100
	MaxEf = 1000

	defaultEf = 100
	// spare candidates cover rows that are deleted or patched while the search runs.
	spare        = 8
	maxAttempts  = 3
	checkEvery   = 1024 // rows between checks of the deadline
	postAttempts = 2
)

// Query is one search.
type Query struct {
	Vector []float32
	K      int
	Ef     int
	Filter *filter.Expr
	// Strategy forces a plan. Exact gives the true nearest neighbours.
	Strategy planner.Strategy
}

// Hit is one result.
type Hit struct {
	ID       string
	Distance float32
	Attrs    *schema.Attrs
}

// Plans counts the segments searched with each strategy, indexed by planner.Strategy.
type Plans [4]int

// SearchResult is the answer of one shard.
type SearchResult struct {
	Hits    []Hit
	Applied uint64
	Plans   Plans
}

type candidate struct {
	dist float32
	in   container
	row  uint32
}

// nearer breaks ties by ID, so that the order never depends on where a row is stored (rule R5).
func nearer(a, b candidate) bool {
	if a.dist != b.dist {
		return a.dist < b.dist
	}
	return a.in.id(a.row) < b.in.id(b.row)
}

type segmentView struct {
	*segment
	state *colState
}

// Search returns the nearest items that match the filter.
func (s *Shard) Search(ctx context.Context, q Query) (SearchResult, error) {
	if q.K < 1 || q.K > MaxK || q.Ef < 0 || q.Ef > MaxEf || q.Strategy > planner.PostFilter {
		return SearchResult{}, fmt.Errorf("%w: k must be 1 to %d and ef at most %d", ErrBadQuery, MaxK, MaxEf)
	}
	if err := distance.Validate(q.Vector, s.opts.Dim); err != nil {
		return SearchResult{}, err
	}
	q.Vector = slices.Clone(q.Vector)
	if err := s.opts.Metric.Prepare(q.Vector); err != nil {
		return SearchResult{}, err
	}
	if q.Ef == 0 {
		q.Ef = defaultEf
	}

	s.mu.RLock()
	if s.err != nil || s.closing {
		err := s.err
		s.mu.RUnlock()
		if err == nil {
			err = ErrClosed
		}
		return SearchResult{}, err
	}
	mems := append(slices.Clone(s.sealed), s.active)
	segs := make([]segmentView, len(s.segments))
	for i, g := range s.segments {
		g.retain()
		segs[i] = segmentView{g, g.state}
	}
	res := SearchResult{Applied: s.applied}
	s.mu.RUnlock()
	defer func() {
		for _, g := range segs {
			g.release()
		}
	}()

	want := q.K + spare
	for attempt := 1; ; attempt++ {
		best := topk.New(want, nearer)
		for _, m := range mems {
			if err := s.scanMemtable(ctx, m, &q, best); err != nil {
				return SearchResult{}, err
			}
		}
		res.Plans = Plans{}
		for _, g := range segs {
			plan, err := s.searchSegment(ctx, g, &q, want, best)
			if err != nil {
				return SearchResult{}, err
			}
			res.Plans[plan]++
		}
		if s.opts.beforeConfirm != nil {
			s.opts.beforeConfirm()
		}
		var dropped int
		res.Hits, dropped = s.confirm(best.Sorted(), &q)
		if len(res.Hits) == q.K || dropped == 0 || attempt == maxAttempts {
			return res, nil
		}
		want *= 4 // many rows changed during the search
	}
}

// confirm re-checks candidates against the current state. A candidate counts only if it is still the
// current version of its item and its current attributes match. This closes the race with writes that
// happened during the search (rules R4 and R6).
func (s *Shard) confirm(list []candidate, q *Query) ([]Hit, int) {
	hits := make([]Hit, 0, min(q.K, len(list)))
	dropped := 0
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, c := range list {
		if len(hits) == q.K {
			break
		}
		id := c.in.id(c.row)
		cur, ok := s.items[id]
		if !ok || cur.lsn != c.in.lsn(c.row) {
			dropped++
			continue
		}
		a := cur.in.attrs(cur.row)
		if !q.Filter.Match(a) {
			dropped++
			continue
		}
		hits = append(hits, Hit{ID: strings.Clone(id), Distance: c.dist, Attrs: a})
	}
	return hits, dropped
}

func (s *Shard) scanMemtable(ctx context.Context, m *memtable, q *Query, best *topk.Heap[candidate]) error {
	for row := range m.count.Load() {
		if row%checkEvery == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if !m.isDeleted(row) && q.Filter.Match(m.attrs(row)) {
			best.Push(candidate{s.dist(q.Vector, m.vector(row)), m, row})
		}
	}
	return nil
}

func (s *Shard) searchSegment(ctx context.Context, g segmentView, q *Query, want int, best *topk.Heap[candidate]) (planner.Strategy, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	plan, forced := q.Strategy, q.Strategy != planner.Auto
	fraction := g.state.cols.Estimate(q.Filter)
	if g.graph == nil {
		plan = planner.Exact
	} else if !forced {
		plan = s.opts.Planner.Choose(g.n, fraction)
	}
	alive := func(row uint32) bool { return !g.isDeleted(row) }
	push := func(found []hnsw.Candidate) {
		for _, c := range found {
			best.Push(candidate{c.Dist, g.segment, c.Row})
		}
	}

	if plan == planner.PostFilter {
		if found, ok := s.postFilter(g, q, want, fraction, alive); ok {
			push(found)
			return planner.PostFilter, nil
		}
		plan = planner.Exact
	}

	rows := s.evalFilter(g.segment, g.state, q.Filter)
	matches := int(rows.GetCardinality())
	if plan == planner.Filtered && (forced || s.opts.Planner.Choose(g.n, float64(matches)/float64(g.n)) != planner.Exact) {
		dense := make([]uint64, (g.n+63)/64)
		copy(dense, rows.ToDense())
		opts := hnsw.SearchOptions{
			Ef:    max(planner.FilteredEf(q.Ef, float64(matches)/float64(g.n)), want),
			Allow: func(row uint32) bool { return dense[row/64]&(1<<(row%64)) != 0 && alive(row) },
		}
		if !forced {
			opts.MaxVisits = max(matches, q.Ef) // past this, comparing every match would have been cheaper
		}
		found, st := g.graph.Search(s.dist, g.vecs, q.Vector, want, opts)
		if !st.BudgetExceeded && len(found) >= min(want, matches-g.deleted.Count()) {
			push(found)
			return planner.Filtered, nil
		}
	}

	it, n := rows.Iterator(), 0
	for it.HasNext() {
		if n++; n%checkEvery == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if row := it.Next(); alive(row) {
			best.Push(candidate{s.dist(q.Vector, g.vector(row)), g.segment, row})
		}
	}
	return planner.Exact, nil
}

// postFilter searches without the filter and then drops rows. It reports false if too few remain.
func (s *Shard) postFilter(g segmentView, q *Query, want int, fraction float64, alive func(uint32) bool) ([]hnsw.Candidate, bool) {
	fetch := planner.PostFetch(want, fraction)
	for range postAttempts {
		found, _ := g.graph.Search(s.dist, g.vecs, q.Vector, fetch, hnsw.SearchOptions{Ef: q.Ef, Allow: alive})
		all := len(found) < fetch // the walk ran out of rows, so there is nothing more to fetch
		kept := found[:0]
		for _, c := range found {
			if s.matchRow(g, q.Filter, c.Row) {
				kept = append(kept, c)
			}
		}
		if len(kept) >= want || all {
			return kept[:min(len(kept), want)], true
		}
		fetch = min(fetch*4, math.MaxInt32)
	}
	return nil, false
}

func (s *Shard) matchRow(g segmentView, e *filter.Expr, row uint32) bool {
	if g.state.changed.Has(row) {
		s.mu.RLock()
		a := g.state.overlay[row]
		s.mu.RUnlock()
		if a != nil {
			return e.Match(a)
		}
	}
	return g.state.cols.Match(e, row)
}
