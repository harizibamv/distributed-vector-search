// Package planner chooses how to search one segment under a filter.
package planner

import "math"

// Strategy is a way to search a segment.
type Strategy uint8

// Strategies. Auto lets the planner choose.
const (
	Auto       Strategy = 0
	Exact      Strategy = 1 // compare every matching row
	Filtered   Strategy = 2 // walk the graph through all rows, keep only matches
	PostFilter Strategy = 3 // search without the filter, then drop non-matches
)

func (s Strategy) String() string {
	return [...]string{"auto", "exact", "filtered", "post_filter"}[s]
}

// Thresholds are the points where the planner switches.
type Thresholds struct {
	// Below ExactFraction of the rows, or below ExactRows matches, every match is compared.
	ExactFraction float64
	ExactRows     int
	// Above PostFraction, results are filtered after the search.
	PostFraction float64
}

// Default thresholds: starting points from the design, not yet confirmed by a benchmark.
var Default = Thresholds{ExactFraction: 0.01, ExactRows: 5000, PostFraction: 0.5}

// Choose picks a strategy from the estimated fraction of rows that match.
func (t Thresholds) Choose(rows int, fraction float64) Strategy {
	switch {
	case fraction < t.ExactFraction || fraction*float64(rows) < float64(t.ExactRows):
		return Exact
	case fraction > t.PostFraction:
		return PostFilter
	}
	return Filtered
}

// maxEf bounds the work of one graph walk.
const maxEf = 1000

// FilteredEf raises efSearch as matches get rarer. The walk collects only matches, so it already looks
// further; the square root adds margin for matches that lie apart from each other.
func FilteredEf(ef int, fraction float64) int {
	return min(max(ef, int(float64(ef)/math.Sqrt(math.Max(fraction, 0.01))/2)), max(ef, maxEf))
}

// PostFetch returns how many rows to fetch so that about k remain after filtering.
func PostFetch(k int, fraction float64) int {
	return int(float64(k)/math.Max(fraction, 0.01)*1.3) + 8
}
