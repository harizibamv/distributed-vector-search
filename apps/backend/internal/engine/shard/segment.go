package shard

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"unsafe"

	"github.com/RoaringBitmap/roaring/v2"

	"vectordb/internal/engine/bin"
	"vectordb/internal/engine/bitset"
	"vectordb/internal/engine/blockfile"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/fsutil"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/schema"
)

const (
	kindVectors blockfile.Kind = iota + 1
	kindRows
	kindGraph
	kindColumns
	kindManifest
)

const (
	vectorsFile = "vectors"
	rowsFile    = "rows"
	graphFile   = "graph"
)

func columnsFile(gen uint64) string { return fmt.Sprintf("columns-%06d", gen) }
func segmentDir(id uint64) string   { return fmt.Sprintf("seg-%012d", id) }

// colState is a segment's attributes: immutable columns plus an overlay of rows patched since.
type colState struct {
	gen     uint64
	cols    *filter.Columns
	overlay map[uint32]*schema.Attrs // guarded by the shard's lock
	changed *bitset.Atomic           // rows present in overlay, readable without the lock
}

func newColState(gen uint64, cols *filter.Columns) *colState {
	return &colState{gen: gen, cols: cols, overlay: map[uint32]*schema.Attrs{}, changed: bitset.New(cols.Len())}
}

// segment is an immutable set of rows on disk. Only delete marks and patches change, and those live in
// memory and in the manifest.
type segment struct {
	segID uint64
	dir   string
	n     int
	dim   int

	vectorsMap, rowsMap *blockfile.Mapped
	vecs                []float32
	lsns                []byte // n × uint64
	idEnd               []byte // n × uint32
	idBlob              []byte
	graph               *hnsw.Graph // nil for small segments, which are always searched exactly
	deleted             *bitset.Atomic
	state               *colState // replaced under the shard's lock

	refs    atomic.Int64 // the shard's list holds one reference, and each search holds one
	dropped atomic.Bool  // delete the files when the last reference goes
}

func (g *segment) vector(row uint32) []float32 {
	i := int(row) * g.dim
	return g.vecs[i : i+g.dim : i+g.dim]
}

func (g *segment) lsn(row uint32) uint64 { return binary.LittleEndian.Uint64(g.lsns[8*row:]) }

func (g *segment) id(row uint32) string {
	start := uint32(0)
	if row > 0 {
		start = binary.LittleEndian.Uint32(g.idEnd[4*(row-1):])
	}
	b := g.idBlob[start:binary.LittleEndian.Uint32(g.idEnd[4*row:])]
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b)) // a view into the mapped file, valid while retained
}

func (g *segment) isDeleted(row uint32) bool { return g.deleted.Has(row) }
func (g *segment) markDeleted(row uint32)    { g.deleted.Set(row) }

func (g *segment) attrs(row uint32) *schema.Attrs {
	if a := g.state.overlay[row]; a != nil {
		return a
	}
	return g.state.cols.Attrs(row)
}
func (g *segment) patched(row uint32) *schema.Attrs { return g.state.overlay[row] }
func (g *segment) setAttrs(row uint32, a *schema.Attrs) {
	g.state.overlay[row] = a
	g.state.changed.Set(row)
}

func (g *segment) live() int { return g.n - g.deleted.Count() }

func (g *segment) retain() { g.refs.Add(1) }

func (g *segment) release() {
	if g.refs.Add(-1) > 0 {
		return
	}
	g.unmap()
	if g.dropped.Load() {
		_ = os.RemoveAll(g.dir) // a leftover directory is removed at the next start
	}
}

func (g *segment) unmap() {
	for _, m := range []*blockfile.Mapped{g.vectorsMap, g.rowsMap} {
		if m != nil {
			_ = m.Close()
		}
	}
}

// evalFilter returns the matching rows, with patched rows judged by their current attributes. It may
// include deleted rows.
func (s *Shard) evalFilter(g *segment, st *colState, e *filter.Expr) *roaring.Bitmap {
	rows := st.cols.Eval(e)
	if st.changed.Count() == 0 {
		return rows
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for row, a := range st.overlay {
		if e.Match(a) {
			rows.Add(row)
		} else {
			rows.Remove(row)
		}
	}
	return rows
}

// sourceRow is a row to copy into a new segment, with the attributes it had when it was read.
type sourceRow struct {
	from  container
	row   uint32
	patch *schema.Attrs
}

// sourceRows supplies attributes to filter.BuildColumns.
type sourceRows struct {
	rows []sourceRow
	cols map[container]*filter.Columns
}

func (r sourceRows) Value(row, field int) schema.Value {
	src := &r.rows[row]
	if src.patch != nil {
		return src.patch.Values[field]
	}
	return r.cols[src.from].Value(int(src.row), field)
}

func (r sourceRows) Payload(row int) []byte {
	src := &r.rows[row]
	if src.patch != nil {
		return src.patch.Payload
	}
	return r.cols[src.from].Payload(int(src.row))
}

// writeSegment creates a segment from rows. The graph is built from the finished vector file, so the
// vectors are never held in memory twice.
func (s *Shard) writeSegment(ctx context.Context, id uint64, src sourceRows) (*segment, error) {
	dir := filepath.Join(s.dir, segmentDir(id))
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("shard: create segment: %w", err)
	}
	err := blockfile.Write(filepath.Join(dir, vectorsFile), kindVectors, func(w io.Writer) error {
		for i := range src.rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := w.Write(bin.AsBytes(src.rows[i].from.vector(src.rows[i].row))); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	n := len(src.rows)
	head := binary.LittleEndian.AppendUint32(make([]byte, 0, 4+12*n), uint32(n))
	var ends, blob []byte
	for i := range src.rows {
		r := &src.rows[i]
		head = binary.LittleEndian.AppendUint64(head, r.from.lsn(r.row))
		blob = append(blob, r.from.id(r.row)...)
		ends = binary.LittleEndian.AppendUint32(ends, uint32(len(blob)))
	}
	err = blockfile.WriteBytes(filepath.Join(dir, rowsFile), kindRows, append(append(head, ends...), blob...))
	if err != nil {
		return nil, err
	}
	cols := filter.BuildColumns(s.opts.Schema, n, src)
	if err := blockfile.WriteBytes(filepath.Join(dir, columnsFile(1)), kindColumns, cols.Encode()); err != nil {
		return nil, err
	}
	g, err := s.openSegmentData(id, 1, cols)
	if err != nil {
		return nil, err
	}
	if err := s.buildGraph(ctx, g); err != nil {
		g.unmap()
		return nil, err
	}
	if err := errors.Join(fsutil.SyncDir(dir), fsutil.SyncDir(s.dir)); err != nil {
		g.unmap()
		return nil, err
	}
	return g, nil
}

func (s *Shard) buildGraph(ctx context.Context, g *segment) error {
	if g.n < s.opts.MinGraphRows {
		return nil
	}
	cfg := s.opts.HNSW
	cfg.Seed = g.segID
	graph, err := hnsw.Build(ctx, s.dist, g.dim, g.vecs, cfg)
	if err != nil {
		return fmt.Errorf("shard: build graph: %w", err)
	}
	g.graph = graph
	return blockfile.Write(filepath.Join(g.dir, graphFile), kindGraph, graph.Encode)
}

// openSegmentData maps the vectors and rows. It loads the columns if cols is nil.
func (s *Shard) openSegmentData(id, gen uint64, cols *filter.Columns) (_ *segment, err error) {
	g := &segment{segID: id, dir: filepath.Join(s.dir, segmentDir(id)), dim: s.opts.Dim}
	g.refs.Store(1)
	defer func() {
		if err != nil {
			g.unmap()
		}
	}()
	if g.rowsMap, err = blockfile.Map(filepath.Join(g.dir, rowsFile), kindRows); err != nil {
		return nil, err
	}
	r := bin.NewReader(g.rowsMap.Data)
	g.n = int(r.U32())
	g.lsns, g.idEnd = r.Bytes(8*g.n), r.Bytes(4*g.n)
	g.idBlob = r.Bytes(r.Len())
	last := uint32(0)
	for i := range len(g.idEnd) / 4 {
		end := binary.LittleEndian.Uint32(g.idEnd[4*i:])
		if end < last || int(end) > len(g.idBlob) {
			return nil, fmt.Errorf("%w: row IDs", blockfile.ErrCorrupt)
		}
		last = end
	}
	if g.vectorsMap, err = blockfile.Map(filepath.Join(g.dir, vectorsFile), kindVectors); err != nil {
		return nil, err
	}
	if r.Err() != nil || len(g.vectorsMap.Data) != 4*g.n*g.dim {
		return nil, fmt.Errorf("%w: segment sizes", blockfile.ErrCorrupt)
	}
	if g.n > 0 {
		// blockfile places data at a multiple of 64 bytes from the page start.
		g.vecs = unsafe.Slice((*float32)(unsafe.Pointer(&g.vectorsMap.Data[0])), g.n*g.dim) // aligned, see above
	}
	if cols == nil {
		data, err := blockfile.Read(filepath.Join(g.dir, columnsFile(gen)), kindColumns)
		if err != nil {
			return nil, err
		}
		if cols, err = filter.DecodeColumns(s.opts.Schema, data); err != nil {
			return nil, fmt.Errorf("%w: %w", blockfile.ErrCorrupt, err)
		}
	}
	if cols.Len() != g.n {
		return nil, fmt.Errorf("%w: column length", blockfile.ErrCorrupt)
	}
	g.state = newColState(gen, cols)
	g.deleted = bitset.New(g.n)
	return g, nil
}

// openSegment loads a segment at start-up. A damaged graph is rebuilt, because it is derived data; damage
// to anything else is an error.
func (s *Shard) openSegment(ctx context.Context, m *manifestSegment) (*segment, error) {
	g, err := s.openSegmentData(m.ID, m.Columns, nil)
	if err != nil {
		return nil, fmt.Errorf("segment %d: %w", m.ID, err)
	}
	g.deleted = bitset.FromWords(g.n, m.Deleted)
	for _, o := range m.Overlay {
		a, err := s.opts.Schema.ReadAttrs(bin.NewReader(o.Attrs))
		if err != nil || int(o.Row) >= g.n {
			g.unmap()
			return nil, fmt.Errorf("segment %d: %w: overlay", m.ID, blockfile.ErrCorrupt)
		}
		g.setAttrs(o.Row, a)
	}
	if g.n < s.opts.MinGraphRows {
		return g, nil
	}
	data, err := blockfile.Read(filepath.Join(g.dir, graphFile), kindGraph)
	if err == nil {
		g.graph, err = hnsw.Decode(data)
	}
	if err == nil && g.graph.Len() == g.n {
		return g, nil
	}
	s.opts.Logger.Warn().Err(err).Uint64("segment", m.ID).Msg("graph unusable, rebuilding it from the vectors")
	s.graphRebuilds.Add(1)
	if err := s.buildGraph(ctx, g); err != nil {
		g.unmap()
		return nil, err
	}
	return g, nil
}
