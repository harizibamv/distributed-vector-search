package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	codecVersion = 1
	headerWords  = 6
)

// ErrCorrupt reports a graph file that cannot be used. The graph can be rebuilt from the vectors.
var ErrCorrupt = errors.New("hnsw: corrupt graph")

// Encode writes the graph. The caller adds checksums.
func (g *Graph) Encode(w io.Writer) error {
	header := []uint32{codecVersion, uint32(g.m), uint32(g.n), g.entry, uint32(len(g.upper)), 0}
	for _, part := range [][]uint32{header, g.upperAt, g.base, g.upper} {
		if err := binary.Write(w, binary.LittleEndian, part); err != nil {
			return fmt.Errorf("hnsw: write graph: %w", err)
		}
	}
	return nil
}

// Decode reads a graph and checks every link, so that a damaged file cannot cause a panic later.
func Decode(b []byte) (*Graph, error) {
	if len(b) < headerWords*4 || len(b)%4 != 0 {
		return nil, fmt.Errorf("%w: bad length", ErrCorrupt)
	}
	word := func(i int) uint32 { return binary.LittleEndian.Uint32(b[i*4:]) }
	if word(0) != codecVersion {
		return nil, fmt.Errorf("%w: unknown version %d", ErrCorrupt, word(0))
	}
	m, n, entry, upperLen := int(word(1)), int(word(2)), word(3), int(word(4))
	if m < MinM || m > MaxM {
		return nil, fmt.Errorf("%w: M = %d", ErrCorrupt, m)
	}
	want := uint64(headerWords) + uint64(n) + 1 + uint64(n)*uint64(2*m+1) + uint64(upperLen)
	if want != uint64(len(b)/4) || (n > 0 && int(entry) >= n) {
		return nil, fmt.Errorf("%w: sizes do not match", ErrCorrupt)
	}
	at := headerWords
	read := func(count int) []uint32 {
		out := make([]uint32, count)
		for i := range out {
			out[i] = word(at + i)
		}
		at += count
		return out
	}
	g := &Graph{m: m, n: n, entry: entry}
	g.upperAt, g.base, g.upper = read(n+1), read(n*(2*m+1)), read(upperLen)
	return g, g.check()
}

func (g *Graph) check() error {
	if g.upperAt[0] != 0 || int(g.upperAt[g.n]) != len(g.upper) {
		return fmt.Errorf("%w: upper layers", ErrCorrupt)
	}
	for row := range g.n {
		lo, hi := g.upperAt[row], g.upperAt[row+1]
		if hi < lo || int(hi) > len(g.upper) || int(hi-lo)%(g.m+1) != 0 {
			return fmt.Errorf("%w: level of row %d", ErrCorrupt, row)
		}
	}
	for row := range uint32(g.n) {
		for level := range g.level(row) + 1 {
			if int(g.block(row, level)[0]) > g.maxLinks(level) {
				return fmt.Errorf("%w: link count of row %d", ErrCorrupt, row)
			}
			for _, l := range g.links(row, level) {
				if int(l) >= g.n || g.level(l) < level {
					return fmt.Errorf("%w: link of row %d", ErrCorrupt, row)
				}
			}
		}
	}
	return nil
}
