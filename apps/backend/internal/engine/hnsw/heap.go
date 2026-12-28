package hnsw

import "slices"

// state is the scratch memory of one search. It is pooled, because clearing or allocating the visited
// set for every query would cost more than a small search.
type state struct {
	// seen[row] == round means the row was visited in this search.
	seen     []uint32
	round    uint32
	frontier nearHeap
	found    farHeap
}

func (s *state) reset(n int) {
	if len(s.seen) < n {
		s.seen = make([]uint32, n)
		s.round = 0
	}
	s.round++
	if s.round == 0 { // wrapped around: old marks would look current
		clear(s.seen)
		s.round = 1
	}
	s.frontier = s.frontier[:0]
	s.found = s.found[:0]
}

// visit marks a row and reports whether this was the first visit.
func (s *state) visit(row uint32) bool {
	if s.seen[row] == s.round {
		return false
	}
	s.seen[row] = s.round
	return true
}

// The two heaps are written out by hand: they are the hottest code after the distance function, and
// a comparison callback costs a call that the compiler cannot inline.

// nearHeap has the closest candidate at the root.
type nearHeap []Candidate

func (h *nearHeap) push(c Candidate) {
	*h = append(*h, c)
	s := *h
	i := len(s) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !closer(s[i], s[p]) {
			break
		}
		s[i], s[p] = s[p], s[i]
		i = p
	}
}

func (h *nearHeap) pop() Candidate {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s = s[:last]
	*h = s
	for i := 0; ; {
		c := 2*i + 1
		if c >= last {
			break
		}
		if c+1 < last && closer(s[c+1], s[c]) {
			c++
		}
		if !closer(s[c], s[i]) {
			break
		}
		s[i], s[c] = s[c], s[i]
		i = c
	}
	return top
}

// farHeap has the farthest candidate at the root.
type farHeap []Candidate

func (h *farHeap) push(c Candidate) {
	*h = append(*h, c)
	s := *h
	i := len(s) - 1
	for i > 0 {
		p := (i - 1) / 2
		if !closer(s[p], s[i]) {
			break
		}
		s[i], s[p] = s[p], s[i]
		i = p
	}
}

func (h *farHeap) pop() Candidate {
	s := *h
	top := s[0]
	last := len(s) - 1
	s[0] = s[last]
	s = s[:last]
	*h = s
	for i := 0; ; {
		c := 2*i + 1
		if c >= last {
			break
		}
		if c+1 < last && closer(s[c], s[c+1]) {
			c++
		}
		if !closer(s[i], s[c]) {
			break
		}
		s[i], s[c] = s[c], s[i]
		i = c
	}
	return top
}

// drain returns a sorted copy of the nearest k entries.
func (h *farHeap) drain(k int) []Candidate {
	for len(*h) > k {
		h.pop()
	}
	out := slices.Clone(*h)
	sortCandidates(out)
	return out
}

func sortCandidates(c []Candidate) {
	slices.SortFunc(c, func(a, b Candidate) int {
		if closer(a, b) {
			return -1
		}
		if closer(b, a) {
			return 1
		}
		return 0
	})
}
