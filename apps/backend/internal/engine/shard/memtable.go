package shard

import (
	"sync/atomic"

	"vectordb/internal/engine/bin"
	"vectordb/internal/engine/bitset"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/wal"
)

const memtableChunk = 1024

// container is a place where rows live: a memtable or a segment.
type container interface {
	id(row uint32) string // valid only while the container is retained
	lsn(row uint32) uint64
	isDeleted(row uint32) bool
	markDeleted(row uint32)
	// attrs, patched and setAttrs need the shard's lock.
	attrs(row uint32) *schema.Attrs
	patched(row uint32) *schema.Attrs // nil if the row still has the attributes it was stored with
	setAttrs(row uint32, a *schema.Attrs)
	vector(row uint32) []float32
}

// memtable holds the newest rows. It is searched exactly, so writes are searchable at once.
//
// One goroutine appends while many search. A row becomes visible when count passes it; everything
// except its attributes and delete mark is fixed from then on, so scans need no lock.
type memtable struct {
	dim     int
	count   atomic.Uint32
	ids     []string
	lsns    []uint64
	chunks  [][]float32
	current []atomic.Pointer[schema.Attrs]
	deleted *bitset.Atomic
	end     wal.Pos // set when sealed: the last operation this memtable covers
}

func newMemtable(dim, rows int) *memtable {
	return &memtable{
		dim: dim, ids: make([]string, rows), lsns: make([]uint64, rows),
		chunks:  make([][]float32, (rows+memtableChunk-1)/memtableChunk),
		current: make([]atomic.Pointer[schema.Attrs], rows), deleted: bitset.New(rows),
	}
}

func (m *memtable) full() bool { return int(m.count.Load()) == len(m.ids) }

func (m *memtable) add(id string, lsn uint64, rawVector []byte, a *schema.Attrs) uint32 {
	row := m.count.Load()
	if row%memtableChunk == 0 {
		m.chunks[row/memtableChunk] = make([]float32, min(memtableChunk, len(m.ids)-int(row))*m.dim)
	}
	m.ids[row], m.lsns[row] = id, lsn
	copy(bin.AsBytes(m.vector(row)), rawVector)
	m.current[row].Store(a)
	m.count.Store(row + 1)
	return row
}

func (m *memtable) vector(row uint32) []float32 {
	i := int(row%memtableChunk) * m.dim
	return m.chunks[row/memtableChunk][i : i+m.dim : i+m.dim]
}

func (m *memtable) id(row uint32) string                 { return m.ids[row] }
func (m *memtable) lsn(row uint32) uint64                { return m.lsns[row] }
func (m *memtable) isDeleted(row uint32) bool            { return m.deleted.Has(row) }
func (m *memtable) markDeleted(row uint32)               { m.deleted.Set(row) }
func (m *memtable) attrs(row uint32) *schema.Attrs       { return m.current[row].Load() }
func (m *memtable) patched(row uint32) *schema.Attrs     { return m.current[row].Load() }
func (m *memtable) setAttrs(row uint32, a *schema.Attrs) { m.current[row].Store(a) }
