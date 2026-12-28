// Package bitset provides a fixed-size set of bits that can be read while other goroutines set bits.
package bitset

import (
	"math/bits"
	"sync/atomic"
)

// Atomic is a set of row numbers.
type Atomic struct {
	words []atomic.Uint64
	count atomic.Int64
}

// New returns an empty set for rows 0 to n-1.
func New(n int) *Atomic { return &Atomic{words: make([]atomic.Uint64, (n+63)/64)} }

// FromWords restores a set. Missing words are empty and extra ones are ignored.
func FromWords(n int, words []uint64) *Atomic {
	s := New(n)
	for i := range min(len(words), len(s.words)) {
		s.words[i].Store(words[i])
		s.count.Add(int64(bits.OnesCount64(words[i])))
	}
	return s
}

// Set adds a row and reports whether it was new.
func (s *Atomic) Set(row uint32) bool {
	mask := uint64(1) << (row % 64)
	if s.words[row/64].Or(mask)&mask != 0 {
		return false
	}
	s.count.Add(1)
	return true
}

// Has reports whether a row is in the set.
func (s *Atomic) Has(row uint32) bool { return s.words[row/64].Load()&(1<<(row%64)) != 0 }

// Count returns the number of rows in the set.
func (s *Atomic) Count() int { return int(s.count.Load()) }

// Words returns a copy of the set.
func (s *Atomic) Words() []uint64 {
	out := make([]uint64, len(s.words))
	for i := range out {
		out[i] = s.words[i].Load()
	}
	return out
}
