package shard

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"vectordb/internal/engine/blockfile"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/fsutil"
	"vectordb/internal/engine/wal"
)

const (
	moveBatch       = 4096 // rows moved to a new segment per lock
	tierGrowth      = 4    // segments of similar size that are merged together
	deletedFraction = 0.3  // a segment with more deleted rows than this is rewritten
)

func (s *Shard) wakeCompactor() {
	select {
	case s.compact <- struct{}{}:
	default:
	}
}

// flusher turns sealed memtables into segments, oldest first.
func (s *Shard) flusher() {
	for {
		s.mu.Lock()
		for len(s.sealed) == 0 && !s.closing && s.err == nil {
			s.changed.Wait()
		}
		if s.closing || s.err != nil {
			s.mu.Unlock()
			return
		}
		m := s.sealed[0]
		s.mu.Unlock()
		if err := s.flush(m); err != nil {
			if s.ctx.Err() == nil {
				_ = s.fail(fmt.Errorf("flush: %w", err))
			}
			return
		}
		s.wakeCompactor()
	}
}

func (s *Shard) flush(m *memtable) error {
	rows := s.collect(m, int(m.count.Load()), nil)
	err := s.replace(rows, nil, func() {
		s.sealed = s.sealed[1:]
		s.checkpoint = m.end
		s.changed.Broadcast()
	})
	if err == nil {
		s.mu.Lock()
		s.flushed = m.end.LSN
		s.changed.Broadcast()
		s.mu.Unlock()
	}
	return err
}

// collect lists the live rows of a container with their current attributes.
func (s *Shard) collect(c container, n int, into []sourceRow) []sourceRow {
	for start := 0; start < n; start += moveBatch {
		s.mu.RLock()
		for row := uint32(start); int(row) < min(start+moveBatch, n); row++ {
			if !c.isDeleted(row) {
				into = append(into, sourceRow{c, row, c.patched(row)})
			}
		}
		s.mu.RUnlock()
	}
	return into
}

// replace builds a segment from rows and swaps it in for the old segments. finish runs under mu at the
// moment of the swap.
//
// Writes continue while the segment is built. A row may therefore be deleted, replaced or patched in its
// old place meanwhile. The swap compares every row with the current location of its item, so such a change
// carries over. Without that step, a deleted item would come back (rule R4).
func (s *Shard) replace(rows []sourceRow, old []*segment, finish func()) error {
	var g *segment
	if len(rows) > 0 {
		s.mu.Lock()
		id := s.nextID
		s.nextID++
		s.mu.Unlock()
		src := sourceRows{rows: rows, cols: map[container]*filter.Columns{}}
		for _, o := range old {
			src.cols[o] = o.state.cols // only the compactor replaces state, and it is the caller
		}
		var err error
		if g, err = s.writeSegment(s.ctx, id, src); err != nil {
			return err
		}
	}
	if s.opts.beforeSwap != nil {
		s.opts.beforeSwap()
	}

	// No other manifest may be written while items are between two places: a delete could then be recorded
	// in neither.
	s.maint.Lock()
	defer s.maint.Unlock()
	for start := 0; start < len(rows); start += moveBatch {
		s.mu.Lock()
		for i := start; i < min(start+moveBatch, len(rows)); i++ {
			r, row := &rows[i], uint32(i)
			id := g.id(row)
			cur, ok := s.items[id]
			if !ok || cur.lsn != g.lsn(row) {
				g.markDeleted(row)
				continue
			}
			if p := r.from.patched(r.row); p != r.patch {
				g.setAttrs(row, p)
			}
			// The key must not point into the mapped file, so reuse the one already in the map.
			s.items[id] = location{g, cur.lsn, row}
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	s.segments = slices.DeleteFunc(slices.Clone(s.segments), func(x *segment) bool { return slices.Contains(old, x) })
	if g != nil {
		s.segments = append(s.segments, g)
	}
	finish()
	s.mu.Unlock()
	if err := s.commitManifest(); err != nil {
		return err
	}
	for _, o := range old {
		o.dropped.Store(true)
		o.release()
	}
	return nil
}

// commitManifest saves the current state and frees log files that are no longer needed. The caller holds
// maint.
func (s *Shard) commitManifest() error {
	m := s.currentManifest()
	if err := writeManifest(s.dir, m); err != nil {
		return err
	}
	upTo := m.Checkpoint.LSN
	if s.opts.RetainLSN != nil && s.log.SizeBytes() < s.opts.MaxLogBytes {
		upTo = min(upTo, s.opts.RetainLSN())
	}
	if err := s.log.TruncateBefore(upTo); err != nil {
		return err
	}
	return nil
}

func (s *Shard) compactor() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.compact:
		}
		for {
			did, err := s.maintainOnce()
			if err != nil {
				if s.ctx.Err() == nil {
					_ = s.fail(fmt.Errorf("compaction: %w", err))
				}
				return
			}
			if !did {
				break
			}
		}
	}
}

func (s *Shard) maintainOnce() (bool, error) {
	fold, merge := s.pick()
	if fold == nil && merge == nil {
		return false, nil
	}
	select {
	case s.opts.Gate <- struct{}{}:
	case <-s.ctx.Done():
		return false, s.ctx.Err()
	}
	defer func() { <-s.opts.Gate }()
	if fold != nil {
		return true, s.fold(fold)
	}
	return true, s.merge(merge)
}

// pick returns the next job: a segment to fold, or segments to merge.
func (s *Shard) pick() (*segment, []*segment) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, g := range s.segments {
		if len(g.state.overlay) >= s.opts.FoldRows {
			return g, nil
		}
	}
	tiers := map[int][]*segment{}
	for _, g := range s.segments {
		if g.live() == 0 || float64(g.deleted.Count()) > deletedFraction*float64(g.n) {
			return nil, []*segment{g}
		}
		tier := 0
		for size := s.opts.MemtableRows * 2; g.live() > size; size *= tierGrowth {
			tier++
		}
		tiers[tier] = append(tiers[tier], g)
	}
	for tier := range 16 {
		list, rows := tiers[tier], 0
		if len(list) < tierGrowth {
			continue
		}
		for i, g := range list {
			if rows += g.live(); rows > s.opts.MaxSegment {
				list = list[:i]
				break
			}
		}
		if len(list) > 1 {
			return nil, list
		}
	}
	return nil, nil
}

func (s *Shard) merge(list []*segment) error {
	var rows []sourceRow
	for _, g := range list {
		rows = s.collect(g, g.n, rows)
	}
	s.compactions.Add(1)
	return s.replace(rows, list, func() {})
}

// fold rewrites a segment's columns with its patches applied. Vectors and graph stay as they are.
func (s *Shard) fold(g *segment) error {
	st := g.state
	src := sourceRows{cols: map[container]*filter.Columns{g: st.cols}, rows: make([]sourceRow, g.n)}
	s.mu.RLock()
	for row := range src.rows {
		src.rows[row] = sourceRow{g, uint32(row), st.overlay[uint32(row)]}
	}
	s.mu.RUnlock()
	cols := filter.BuildColumns(s.opts.Schema, g.n, src)
	next := newColState(st.gen+1, cols)
	if err := blockfile.WriteBytes(filepath.Join(g.dir, columnsFile(next.gen)), kindColumns, cols.Encode()); err != nil {
		return err
	}
	if err := fsutil.SyncDir(g.dir); err != nil {
		return err
	}
	if s.opts.beforeSwap != nil {
		s.opts.beforeSwap()
	}
	s.maint.Lock()
	defer s.maint.Unlock()
	s.mu.Lock()
	for row, a := range st.overlay {
		if a != src.rows[row].patch { // patched again while the columns were written
			next.overlay[row] = a
			next.changed.Set(row)
		}
	}
	g.state = next
	s.mu.Unlock()
	if err := s.commitManifest(); err != nil {
		return err
	}
	s.folds.Add(1)
	_ = os.Remove(filepath.Join(g.dir, columnsFile(st.gen))) // otherwise removed at the next start
	return nil
}

// Flush writes everything applied so far into segments. It returns once the manifest names them.
func (s *Shard) Flush() error {
	s.applyMu.Lock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.applied > s.checkpoint.LSN && (s.active.count.Load() > 0 || len(s.sealed) == 0 || s.sealed[len(s.sealed)-1].end.LSN < s.applied) {
		epoch, _ := s.log.EpochAt(s.applied)
		s.seal(wal.Pos{Epoch: epoch, LSN: s.applied})
	}
	target := s.applied
	s.applyMu.Unlock()
	for s.flushed < target && s.err == nil && !s.closing {
		s.changed.Wait()
	}
	if s.err == nil && s.closing {
		return ErrClosed
	}
	return s.err
}

// Compact merges all segments into one. It must not run together with background compaction, so it is
// only available in manual mode.
func (s *Shard) Compact() error {
	if !s.opts.Manual {
		return errors.New("shard: Compact needs manual mode")
	}
	s.mu.RLock()
	list := slices.Clone(s.segments)
	s.mu.RUnlock()
	if len(list) == 0 {
		return nil
	}
	return s.merge(list)
}

// Fold applies the patches of every segment. It needs manual mode, like Compact.
func (s *Shard) Fold() error {
	if !s.opts.Manual {
		return errors.New("shard: Fold needs manual mode")
	}
	s.mu.RLock()
	list := slices.Clone(s.segments)
	s.mu.RUnlock()
	for _, g := range list {
		if err := s.fold(g); err != nil {
			return err
		}
	}
	return nil
}

// Snapshot writes a complete copy of the shard to dst, which must not exist. Segment files are hard links,
// so it is quick and uses little space. Opening dst gives the state at the returned LSN.
func (s *Shard) Snapshot(dst string) (uint64, error) {
	s.maint.Lock()
	defer s.maint.Unlock()
	if _, err := os.Stat(dst); err == nil {
		return 0, fmt.Errorf("shard: snapshot %s exists", filepath.Base(dst))
	}
	m := s.currentManifest()
	tmp := dst + ".tmp"
	if err := os.RemoveAll(tmp); err != nil {
		return 0, fmt.Errorf("shard: clear old snapshot: %w", err)
	}
	for _, ms := range m.Segments {
		from, to := filepath.Join(s.dir, segmentDir(ms.ID)), filepath.Join(tmp, segmentDir(ms.ID))
		if err := os.MkdirAll(to, 0o750); err != nil {
			return 0, fmt.Errorf("shard: snapshot: %w", err)
		}
		for _, f := range []string{vectorsFile, rowsFile, graphFile, columnsFile(ms.Columns)} {
			err := os.Link(filepath.Join(from, f), filepath.Join(to, f))
			if f == graphFile && errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("shard: link: %w", err)
			}
		}
		if err := fsutil.SyncDir(to); err != nil {
			return 0, err
		}
	}
	// The log between the checkpoint and the applied LSN completes the state. maint is held, so the shard
	// cannot delete it meanwhile.
	l, err := wal.Open(filepath.Join(tmp, "wal"), wal.Options{})
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }() // a second Close does nothing
	if err := l.Reset(m.Checkpoint); err != nil {
		return 0, err
	}
	for next := m.Checkpoint.LSN + 1; next <= m.Applied; {
		recs, err := s.log.Read(next, 4<<20)
		if err != nil {
			return 0, err
		}
		if n := m.Applied - next + 1; uint64(len(recs)) > n {
			recs = recs[:n]
		}
		if err := l.AppendSync(recs); err != nil {
			return 0, err
		}
		next += uint64(len(recs))
	}
	if err := l.Close(); err != nil {
		return 0, err
	}
	if err := writeManifest(tmp, m); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, dst); err != nil {
		return 0, fmt.Errorf("shard: finish snapshot: %w", err)
	}
	return m.Applied, fsutil.SyncDir(filepath.Dir(dst))
}

var _ container = (*segment)(nil)
var _ container = (*memtable)(nil)
var _ filter.Source = sourceRows{}
