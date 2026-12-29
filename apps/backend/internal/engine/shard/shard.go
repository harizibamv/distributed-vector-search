// Package shard is the storage engine for one shard replica: a log, memtables, immutable segments and
// their indexes. It knows nothing about networks, SQL or other replicas.
//
// Writing has two steps. Append adds records to the log; CommitTo applies them once the caller knows that
// they are committed. Only applied operations are visible to searches.
package shard

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/wal"
)

// Options configures a shard.
type Options struct {
	Dim    int
	Metric distance.Metric
	Schema *schema.Schema
	HNSW   hnsw.Config

	// AutoCommit applies the whole log on open. Use it only when this is the only copy.
	AutoCommit bool

	MemtableRows int // rows before a memtable is sealed
	MaxSealed    int // sealed memtables before writes are refused
	MinGraphRows int // smaller segments are searched exactly and get no graph
	FoldRows     int // patched rows in a segment before its columns are rewritten
	MaxSegment   int // rows in the largest segment that compaction creates

	// Gate limits compactions running at the same time on one machine.
	Gate chan struct{}
	// RetainLSN returns the newest LSN that no follower still needs. Nil means no followers.
	RetainLSN func() uint64
	// MaxLogBytes is the log size at which followers stop holding the log back.
	MaxLogBytes int64

	Planner planner.Thresholds
	WAL     wal.Options
	Logger  zerolog.Logger

	// Manual turns off background compaction and folding, for tests.
	Manual bool
	// beforeSwap runs after a new segment is built and before it replaces its sources.
	beforeSwap func()
	// beforeConfirm runs after candidates are collected and before they are re-checked.
	beforeConfirm func()
}

func (o *Options) defaults() error {
	if o.Dim <= 0 || o.Schema == nil {
		return errors.New("shard: dimensions and schema are required")
	}
	for _, d := range []struct {
		v   *int
		def int
	}{
		{&o.MemtableRows, 8192}, {&o.MaxSealed, 4}, {&o.MinGraphRows, 2048}, {&o.FoldRows, 10_000},
		{&o.MaxSegment, 1_000_000}, {&o.HNSW.M, 16}, {&o.HNSW.EfConstruction, 200},
	} {
		if *d.v == 0 {
			*d.v = d.def
		}
	}
	if o.MaxLogBytes == 0 {
		o.MaxLogBytes = 1 << 30
	}
	if o.Gate == nil {
		o.Gate = make(chan struct{}, 1)
	}
	if o.Planner == (planner.Thresholds{}) {
		o.Planner = planner.Default
	}
	return nil
}

// Errors.
var (
	ErrOverloaded = errors.New("shard: too many writes are waiting to be indexed")
	ErrClosed     = errors.New("shard: closed")
	ErrBadQuery   = errors.New("invalid query")
)

// location says where the current version of an item is.
type location struct {
	in  container
	lsn uint64
	row uint32
}

// Result is the outcome of an applied operation.
type Result struct {
	// Found is false for a patch or delete of an item that does not exist.
	Found bool
}

// Shard is safe for concurrent use.
//
// Lock order: maint, then applyMu, then mu.
type Shard struct {
	dir  string
	opts Options
	dist distance.Func
	log  *wal.Log

	// maint serialises changes to the segment list and manifest writes.
	maint sync.Mutex
	// applyMu serialises CommitTo.
	applyMu sync.Mutex

	mu         sync.RWMutex
	changed    *sync.Cond // on mu: a memtable was sealed or flushed, or the shard is stopping
	items      map[string]location
	active     *memtable
	sealed     []*memtable // oldest first
	segments   []*segment
	applied    uint64
	checkpoint wal.Pos
	flushed    uint64 // the checkpoint in the manifest on disk
	nextID     uint64
	err        error
	closing    bool

	ctx     context.Context //nolint:containedctx // ends background work on Close
	cancel  context.CancelFunc
	workers sync.WaitGroup
	compact chan struct{}

	graphRebuilds atomic.Int64
	compactions   atomic.Int64
	folds         atomic.Int64
}

// Open recovers the shard in dir, or creates an empty one. It returns wal.ErrCorrupt or
// blockfile.ErrCorrupt if durable data is damaged; the replica must then be rebuilt from a peer.
func Open(dir string, opts Options) (_ *Shard, err error) {
	if err := opts.defaults(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("shard: create directory: %w", err)
	}
	m, err := readManifest(dir)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Shard{
		dir: dir, opts: opts, dist: opts.Metric.Func(), items: map[string]location{},
		active: newMemtable(opts.Dim, opts.MemtableRows), nextID: m.NextID, checkpoint: m.Checkpoint,
		applied: m.Checkpoint.LSN, flushed: m.Checkpoint.LSN, ctx: ctx, cancel: cancel, compact: make(chan struct{}, 1),
	}
	s.changed = sync.NewCond(&s.mu)
	defer func() {
		if err != nil {
			cancel()
			for _, g := range s.segments {
				g.unmap()
			}
			if s.log != nil {
				_ = s.log.Close()
			}
		}
	}()
	if err := s.loadSegments(m); err != nil {
		return nil, err
	}
	if s.log, err = wal.Open(filepath.Join(dir, "wal"), opts.WAL); err != nil {
		return nil, err
	}
	if s.log.Last().LSN == 0 && m.Checkpoint.LSN > 0 {
		// A snapshot without later records, or a log that was reset just before a crash.
		if err := s.log.Reset(m.Checkpoint); err != nil {
			return nil, err
		}
	}
	if s.log.First() > m.Checkpoint.LSN+1 || s.log.Last().LSN < m.Applied {
		return nil, fmt.Errorf("%w: it holds %d to %d, but the manifest needs %d to %d",
			wal.ErrCorrupt, s.log.First(), s.log.Last().LSN, m.Checkpoint.LSN+1, m.Applied)
	}
	s.workers.Go(s.flusher)
	if !opts.Manual {
		s.workers.Go(s.compactor)
	}
	target := m.Applied
	if opts.AutoCommit {
		target = s.log.Last().LSN
	}
	if err := s.CommitTo(target, nil); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Shard) loadSegments(m *manifest) error {
	keep := map[string]uint64{}
	for i := range m.Segments {
		g, err := s.openSegment(s.ctx, &m.Segments[i])
		if err != nil {
			return err
		}
		s.segments = append(s.segments, g)
		keep[segmentDir(g.segID)] = g.state.gen
		for row := range uint32(g.n) {
			if g.isDeleted(row) {
				continue
			}
			id := strings.Clone(g.id(row))
			if old, ok := s.items[id]; ok {
				return fmt.Errorf("%w: item stored twice, at LSN %d and %d", wal.ErrCorrupt, old.lsn, g.lsn(row))
			}
			s.items[id] = location{g, g.lsn(row), row}
		}
	}
	// Remove what an interrupted flush, fold or compaction left behind.
	dirs, err := filepath.Glob(filepath.Join(s.dir, "seg-*"))
	if err != nil {
		return fmt.Errorf("shard: list segments: %w", err)
	}
	for _, d := range dirs {
		gen, ok := keep[filepath.Base(d)]
		if !ok {
			if err := os.RemoveAll(d); err != nil {
				return fmt.Errorf("shard: remove unused segment: %w", err)
			}
			continue
		}
		files, _ := filepath.Glob(filepath.Join(d, "columns-*"))
		for _, f := range files {
			if filepath.Base(f) != columnsFile(gen) {
				_ = os.Remove(f)
			}
		}
	}
	return nil
}

// Log gives the replication layer access to the log.
func (s *Shard) Log() *wal.Log { return s.log }

// Overloaded returns ErrOverloaded while indexing cannot keep up. Callers check it before Append, because
// a logged write can no longer be refused.
func (s *Shard) Overloaded() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.err != nil {
		return s.err
	}
	if len(s.sealed) >= s.opts.MaxSealed {
		return ErrOverloaded
	}
	return nil
}

// Records turns operations into log records that follow the end of the log. The operations must have been
// prepared.
func Records(epoch, last uint64, ops []Op) []wal.Record {
	recs := make([]wal.Record, len(ops))
	for i := range ops {
		recs[i] = wal.Record{Pos: wal.Pos{Epoch: epoch, LSN: last + uint64(i) + 1}, Type: ops[i].Type, Payload: ops[i].Encode()}
	}
	return recs
}

// Write logs, commits and applies operations on a single copy. Replicated shards use the log directly.
func (s *Shard) Write(epoch uint64, ops []Op) ([]Result, error) {
	for i := range ops {
		if err := ops[i].Prepare(s.opts.Dim, s.opts.Metric); err != nil {
			return nil, err
		}
	}
	if err := s.Overloaded(); err != nil {
		return nil, err
	}
	recs := Records(epoch, s.log.Last().LSN, ops)
	if err := s.log.AppendSync(recs); err != nil {
		return nil, err
	}
	out := make([]Result, len(ops))
	first := recs[0].LSN
	return out, s.CommitTo(recs[len(recs)-1].LSN, func(lsn uint64, r Result) {
		if lsn >= first {
			out[lsn-first] = r
		}
	})
}

// applyBatch bounds how long one batch holds the lock.
const applyBatch = 64

// CommitTo applies records up to lsn, but never beyond what is durable here. It calls on for each one,
// in order. It waits if indexing is far behind.
func (s *Shard) CommitTo(lsn uint64, on func(uint64, Result)) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	lsn = min(lsn, s.log.Durable())
	for next := s.Applied() + 1; next <= lsn; {
		recs, err := s.log.Read(next, 1<<20)
		if err != nil {
			return s.fail(err)
		}
		if n := lsn - next + 1; uint64(len(recs)) > n {
			recs = recs[:n]
		}
		for batch := range slices.Chunk(recs, applyBatch) {
			if err := s.applyRecords(batch, on); err != nil {
				return err
			}
		}
		next += uint64(len(recs))
	}
	return nil
}

func (s *Shard) applyRecords(recs []wal.Record, on func(uint64, Result)) error {
	ops := make([]Op, len(recs))
	for i, r := range recs {
		var err error
		if ops[i], err = decodeOp(s.opts.Schema, s.opts.Dim, r.Type, r.Payload); err != nil {
			// The checksum was right, so this record was written wrongly. Never skip it.
			return s.fail(fmt.Errorf("%w: LSN %d: %w", wal.ErrCorrupt, r.LSN, err))
		}
	}
	results := make([]Result, len(recs))
	s.mu.Lock()
	for i := range ops {
		for len(s.sealed) > s.opts.MaxSealed && s.err == nil && !s.closing {
			s.changed.Wait()
		}
		if s.err != nil || s.closing {
			err := s.err
			s.mu.Unlock()
			if err == nil {
				err = ErrClosed
			}
			return err
		}
		results[i] = s.apply(&ops[i], recs[i].Pos)
	}
	s.mu.Unlock()
	if on != nil {
		for i, r := range recs {
			on(r.LSN, results[i])
		}
	}
	return nil
}

// apply changes the state. The caller holds mu.
func (s *Shard) apply(op *Op, pos wal.Pos) Result {
	old, found := s.items[op.ID]
	switch op.Type {
	case OpUpsert:
		if found {
			old.in.markDeleted(old.row)
		}
		row := s.active.add(op.ID, pos.LSN, op.rawVector, op.Attrs)
		s.items[op.ID] = location{s.active, pos.LSN, row}
		found = true
	case OpPatch:
		if found {
			old.in.setAttrs(old.row, old.in.attrs(old.row).Apply(op.Patch))
			if g, ok := old.in.(*segment); ok && len(g.state.overlay) == s.opts.FoldRows {
				s.wakeCompactor()
			}
		}
	case OpDelete:
		if found {
			old.in.markDeleted(old.row)
			delete(s.items, op.ID)
		}
	}
	s.applied = pos.LSN
	if s.active.full() {
		s.seal(pos)
	}
	return Result{Found: found}
}

// seal hands the active memtable to the flusher. The caller holds mu.
func (s *Shard) seal(end wal.Pos) {
	s.active.end = end
	s.sealed = append(s.sealed, s.active)
	s.active = newMemtable(s.opts.Dim, s.opts.MemtableRows)
	s.changed.Broadcast()
}

// Applied returns the LSN up to which operations are visible.
func (s *Shard) Applied() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}

func (s *Shard) fail(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil && !s.closing {
		s.err = err
		s.opts.Logger.Error().Err(err).Msg("shard stopped")
	}
	s.changed.Broadcast()
	return err
}

// Err returns the error that stopped the shard, if any.
func (s *Shard) Err() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.err != nil {
		return s.err
	}
	return s.log.Err()
}

// Stats describes a shard.
type Stats struct {
	Items          int     `json:"items"`
	Segments       int     `json:"segments"`
	Sealed         int     `json:"sealed_memtables"`
	MemtableRows   int     `json:"memtable_rows"`
	DeletedRows    int     `json:"deleted_rows"`
	PatchedRows    int     `json:"patched_rows"`
	Applied        uint64  `json:"applied_lsn"`
	Checkpoint     uint64  `json:"checkpoint_lsn"`
	Last           wal.Pos `json:"last"`
	LogBytes       int64   `json:"log_bytes"`
	TornBytes      int64   `json:"torn_bytes"`
	Compactions    int64   `json:"compactions"`
	Folds          int64   `json:"folds"`
	GraphsRebuilt  int64   `json:"graphs_rebuilt"`
	LargestSegment int     `json:"largest_segment"`
}

// Stats returns current numbers.
func (s *Shard) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{
		Items: len(s.items), Segments: len(s.segments), Sealed: len(s.sealed), MemtableRows: int(s.active.count.Load()),
		Applied: s.applied, Checkpoint: s.checkpoint.LSN, Last: s.log.Last(), LogBytes: s.log.SizeBytes(),
		TornBytes: s.log.TornBytes(), Compactions: s.compactions.Load(), Folds: s.folds.Load(), GraphsRebuilt: s.graphRebuilds.Load(),
	}
	for _, g := range s.segments {
		st.DeletedRows += g.deleted.Count()
		st.PatchedRows += len(g.state.overlay)
		st.LargestSegment = max(st.LargestSegment, g.n)
	}
	return st
}

// Item is one stored item.
type Item struct {
	ID     string
	LSN    uint64
	Vector []float32
	Attrs  *schema.Attrs
}

// Get returns an item by ID.
func (s *Shard) Get(id string) (Item, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	l, ok := s.items[id]
	if !ok {
		return Item{}, false
	}
	return Item{ID: id, LSN: l.lsn, Vector: slices.Clone(l.in.vector(l.row)), Attrs: l.in.attrs(l.row)}, true
}

// Close stops background work and closes the files. Unflushed rows are in the log.
func (s *Shard) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	s.cancel()
	s.changed.Broadcast()
	s.mu.Unlock()
	s.workers.Wait()
	s.applyMu.Lock() // wait for an apply in progress
	defer s.applyMu.Unlock()
	err := s.log.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.segments {
		g.release()
	}
	s.segments, s.items = nil, map[string]location{}
	return err
}
