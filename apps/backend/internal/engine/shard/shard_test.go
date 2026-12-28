package shard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/blockfile"
	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/planner"
	"vectordb/internal/engine/schema"
	"vectordb/internal/engine/wal"
)

const testDim = 8

var testSchema = func() *schema.Schema {
	s, err := schema.New([]schema.Field{
		{Name: "city", Kind: schema.Keyword}, {Name: "price", Kind: schema.Int}, {Name: "open", Kind: schema.Bool},
	})
	if err != nil {
		panic(err)
	}
	return s
}()

func testOptions() Options {
	return Options{
		Dim: testDim, Metric: distance.L2, Schema: testSchema, HNSW: hnsw.Config{M: 8, EfConstruction: 60},
		AutoCommit: true, Manual: true, MemtableRows: 64, MinGraphRows: 32, Logger: zerolog.Nop(),
		Planner: planner.Thresholds{ExactFraction: 0.01, ExactRows: 5, PostFraction: 0.5},
	}
}

func openShard(t testing.TB, dir string, o Options) *Shard {
	t.Helper()
	s, err := Open(dir, o)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func attrs(city string, price int) *schema.Attrs {
	a, err := testSchema.ParseAttrs("t1", json.RawMessage(fmt.Sprintf(`{"city":%q,"price":%d,"open":true,"name":"x"}`, city, price)))
	if err != nil {
		panic(err)
	}
	return a
}

func patchPrice(price int) *schema.Patch {
	p, err := testSchema.ParsePatch(json.RawMessage(fmt.Sprintf(`{"price":%d}`, price)))
	if err != nil {
		panic(err)
	}
	return p
}

func parse(t testing.TB, raw string) *filter.Expr {
	t.Helper()
	e, err := filter.Parse(testSchema, json.RawMessage(raw))
	require.NoError(t, err)
	return filter.And(filter.Tenant("t1"), e)
}

func vec(rng *rand.Rand) []float32 {
	v := make([]float32, testDim)
	for i := range v {
		v[i] = float32(rng.IntN(6)) // few distinct values, so ties are common
	}
	return v
}

func write(t testing.TB, s *Shard, ops ...Op) []Result {
	t.Helper()
	r, err := s.Write(1, ops)
	for errors.Is(err, ErrOverloaded) { // correct behaviour when a test writes faster than indexing
		require.NoError(t, s.Flush())
		r, err = s.Write(1, ops)
	}
	require.NoError(t, err)
	return r
}

// model is the obviously correct version of a shard.
type model map[string]modelItem

type modelItem struct {
	vec   []float32
	attrs *schema.Attrs
}

func (m model) apply(op Op) {
	switch op.Type {
	case OpUpsert:
		m[op.ID] = modelItem{slices.Clone(op.Vector), op.Attrs}
	case OpDelete:
		delete(m, op.ID)
	case OpPatch:
		if it, ok := m[op.ID]; ok {
			m[op.ID] = modelItem{it.vec, it.attrs.Apply(op.Patch)}
		}
	}
}

func (m model) search(q []float32, k int, e *filter.Expr) []Hit {
	var all []Hit
	for id, it := range m {
		if e.Match(it.attrs) {
			all = append(all, Hit{id, distance.L2.Func()(q, it.vec), it.attrs})
		}
	}
	slices.SortFunc(all, func(a, b Hit) int {
		if a.Distance != b.Distance {
			if a.Distance < b.Distance {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return all[:min(k, len(all))]
}

func requireSame(t testing.TB, m model, s *Shard, rng *rand.Rand) {
	t.Helper()
	require.Equal(t, len(m), s.Stats().Items)
	for id, want := range m {
		got, ok := s.Get(id)
		require.True(t, ok, id)
		require.Equal(t, want.vec, got.Vector, id)
		require.Equal(t, want.attrs, got.Attrs, id)
	}
	for _, raw := range []string{``, `{"field":"price","lt":10}`, `{"field":"city","eq":"c1"}`} {
		e, q := parse(t, raw), vec(rng)
		want := m.search(q, 10, e)
		got, err := s.Search(context.Background(), Query{Vector: q, K: 10, Filter: e, Strategy: planner.Exact})
		require.NoError(t, err)
		require.Len(t, got.Hits, len(want))
		for i := range want {
			require.Equal(t, want[i].ID, got.Hits[i].ID)
			require.InDelta(t, want[i].Distance, got.Hits[i].Distance, 0)
			require.JSONEq(t, string(testSchema.JSON(want[i].Attrs)), string(testSchema.JSON(got.Hits[i].Attrs)))
		}
	}
}

func randomOp(rng *rand.Rand) Op {
	id := fmt.Sprintf("dish-%d", rng.IntN(300))
	switch rng.IntN(10) {
	case 0, 1:
		return Op{Type: OpDelete, ID: id}
	case 2, 3, 4:
		return Op{Type: OpPatch, ID: id, Patch: patchPrice(rng.IntN(20))}
	}
	return Op{Type: OpUpsert, ID: id, Vector: vec(rng), Attrs: attrs(fmt.Sprintf("c%d", rng.IntN(3)), rng.IntN(20))}
}

// A crash is a copy of the directory taken while the shard is open: nothing gets a chance to clean up.
func crashCopy(t testing.TB, dir string) string {
	t.Helper()
	dst := filepath.Join(t.TempDir(), "crash")
	require.NoError(t, os.CopyFS(dst, os.DirFS(dir)))
	return dst
}

func TestR4_RandomHistoryMatchesModelAcrossCrashes(t *testing.T) {
	t.Parallel()
	for seed := range uint64(6) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 42))
			o := testOptions()
			o.WAL.Sync = func(*os.File) error { return nil }
			o.WAL.FileSize = 4 << 10
			dir := t.TempDir()
			s, m := openShard(t, dir, o), model{}
			for range 60 {
				ops := make([]Op, 1+rng.IntN(20))
				for i := range ops {
					ops[i] = randomOp(rng)
					m.apply(ops[i])
				}
				write(t, s, ops...)
				switch rng.IntN(8) {
				case 0:
					require.NoError(t, s.Flush())
				case 1:
					require.NoError(t, s.Flush())
					require.NoError(t, s.Compact())
				case 2:
					require.NoError(t, s.Fold())
				case 3:
					require.NoError(t, s.Flush()) // let background flushes finish, so the copy is consistent
					write(t, s, Op{Type: OpNoop})
					dir = crashCopy(t, dir)
					require.NoError(t, s.Close())
					s = openShard(t, dir, o)
				}
				requireSame(t, m, s, rng)
			}
		})
	}
}

func fill(t testing.TB, s *Shard, m model, rng *rand.Rand, from, to int) {
	t.Helper()
	var ops []Op
	for i := from; i < to; i++ {
		op := Op{Type: OpUpsert, ID: fmt.Sprintf("dish-%d", i), Vector: vec(rng), Attrs: attrs("c1", 5)}
		m.apply(op)
		ops = append(ops, op)
	}
	write(t, s, ops...)
}

// Items change while a flush, compaction or fold is between building and swapping.
func TestR4_ChangesDuringMaintenanceAreKept(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"flush", "compact", "fold"} {
		t.Run(step, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(5, 6))
			o := testOptions()
			dir := t.TempDir()
			var s *Shard
			m := model{}
			var hook atomic.Bool
			o.beforeSwap = func() {
				if !hook.CompareAndSwap(true, false) {
					return
				}
				for _, op := range []Op{
					{Type: OpDelete, ID: "dish-1"},
					{Type: OpPatch, ID: "dish-2", Patch: patchPrice(99)},
					{Type: OpUpsert, ID: "dish-3", Vector: vec(rng), Attrs: attrs("c2", 1)},
					{Type: OpDelete, ID: "dish-4"},
					{Type: OpUpsert, ID: "dish-4", Vector: vec(rng), Attrs: attrs("c0", 2)},
					{Type: OpPatch, ID: "dish-5", Patch: patchPrice(1)},
					{Type: OpDelete, ID: "dish-5"},
				} {
					m.apply(op)
					_, err := s.Write(1, []Op{op})
					require.NoError(t, err)
				}
			}
			s = openShard(t, dir, o)
			fill(t, s, m, rng, 0, 50)
			if step != "flush" {
				require.NoError(t, s.Flush())
				fill(t, s, m, rng, 50, 100)
				write(t, s, Op{Type: OpPatch, ID: "dish-2", Patch: patchPrice(50)})
				m.apply(Op{Type: OpPatch, ID: "dish-2", Patch: patchPrice(50)})
				require.NoError(t, s.Flush())
			}
			hook.Store(true)
			switch step {
			case "flush":
				require.NoError(t, s.Flush())
			case "compact":
				require.NoError(t, s.Compact())
			case "fold":
				require.NoError(t, s.Fold())
			}
			require.False(t, hook.Load(), "the hook must have run")
			requireSame(t, m, s, rng)

			crashed := openShard(t, crashCopy(t, dir), o)
			requireSame(t, m, crashed, rng)
			require.NoError(t, crashed.Flush())
			require.NoError(t, crashed.Compact())
			requireSame(t, m, crashed, rng)
		})
	}
}

// Writes land after the candidates are chosen and before the answer is built.
func TestR4_ChangesDuringASearchAreRespected(t *testing.T) {
	t.Parallel()
	for _, flushed := range []bool{false, true} {
		var s *Shard
		var hook atomic.Bool
		far := slices.Repeat([]float32{100}, testDim)
		o := testOptions()
		o.beforeConfirm = func() {
			if hook.CompareAndSwap(true, false) {
				_, err := s.Write(1, []Op{
					{Type: OpDelete, ID: "deleted"},
					{Type: OpUpsert, ID: "moved", Vector: slices.Clone(far), Attrs: attrs("c1", 5)},
					{Type: OpPatch, ID: "repriced", Patch: patchPrice(500)},
				})
				require.NoError(t, err)
			}
		}
		s = openShard(t, t.TempDir(), o)
		near := make([]float32, testDim)
		for _, id := range []string{"deleted", "moved", "repriced", "kept"} {
			write(t, s, Op{Type: OpUpsert, ID: id, Vector: slices.Clone(near), Attrs: attrs("c1", 5)})
		}
		if flushed {
			require.NoError(t, s.Flush())
		}
		hook.Store(true)
		res, err := s.Search(context.Background(), Query{Vector: near, K: 2, Filter: parse(t, `{"field":"price","lt":100}`)})
		require.NoError(t, err)
		require.False(t, hook.Load())
		for _, h := range res.Hits {
			require.Contains(t, []string{"kept", "moved"}, h.ID)
			if h.ID == "moved" {
				require.InDelta(t, 100*100*testDim, h.Distance, 1, "the replaced vector must not be returned")
			}
		}
	}
}

func TestR2_ShardRecoversFromEveryCutOfTheLastWrite(t *testing.T) {
	t.Parallel()
	o := testOptions()
	dir := t.TempDir()
	s := openShard(t, dir, o)
	rng := rand.New(rand.NewPCG(1, 1))
	m := model{}
	fill(t, s, m, rng, 0, 5)
	files, err := filepath.Glob(filepath.Join(dir, "wal", "*.log"))
	require.NoError(t, err)
	st, err := os.Stat(files[0])
	require.NoError(t, err)
	acked := st.Size()
	write(t, s, Op{Type: OpDelete, ID: "dish-0"})
	st, err = os.Stat(files[0])
	require.NoError(t, err)
	for cut := acked; cut <= st.Size(); cut++ {
		c := crashCopy(t, dir)
		require.NoError(t, os.Truncate(filepath.Join(c, "wal", filepath.Base(files[0])), cut))
		r := openShard(t, c, o)
		_, found := r.Get("dish-0")
		require.Equal(t, cut < st.Size(), found, "cut at %d", cut)
		_, found = r.Get("dish-4")
		require.True(t, found)
		require.NoError(t, r.Close())
	}
}

func TestDamagedFilesAreDetectedOrRebuilt(t *testing.T) {
	t.Parallel()
	o := testOptions()
	dir := t.TempDir()
	s := openShard(t, dir, o)
	rng := rand.New(rand.NewPCG(1, 1))
	m := model{}
	fill(t, s, m, rng, 0, 60)
	require.NoError(t, s.Flush())
	for _, name := range []string{vectorsFile, rowsFile, columnsFile(1), graphFile, manifestFile} {
		c := crashCopy(t, dir)
		pattern := filepath.Join(c, "seg-*", name)
		if name == manifestFile {
			pattern = filepath.Join(c, name)
		}
		files, err := filepath.Glob(pattern)
		require.NoError(t, err)
		require.Len(t, files, 1)
		b, err := os.ReadFile(files[0])
		require.NoError(t, err)
		b[len(b)/2] ^= 4
		require.NoError(t, os.WriteFile(files[0], b, 0o600))
		r, err := Open(c, o)
		if name != graphFile {
			require.ErrorIs(t, err, blockfile.ErrCorrupt, name)
			continue
		}
		require.NoError(t, err, "a graph is derived data")
		require.Equal(t, int64(1), r.Stats().GraphsRebuilt)
		requireSame(t, m, r, rng)
		require.NoError(t, r.Close())
	}
}

func TestR9_ShardRejectsBadVectors(t *testing.T) {
	t.Parallel()
	s := openShard(t, t.TempDir(), testOptions())
	bad := map[string][]float32{
		"short": make([]float32, testDim-1), "long": make([]float32, testDim+1),
		"nan": {0, 0, 0, float32(math.NaN()), 0, 0, 0, 0}, "inf": {0, 0, 0, 0, 0, 0, 0, float32(math.Inf(-1))},
	}
	for name, v := range bad {
		_, err := s.Write(1, []Op{{Type: OpUpsert, ID: "x", Vector: v, Attrs: attrs("c", 1)}})
		require.Error(t, err, name)
		_, err = s.Search(context.Background(), Query{Vector: v, K: 1})
		require.Error(t, err, name)
	}
	require.Zero(t, s.Stats().Items)
	require.Zero(t, s.Log().Last().LSN, "nothing may reach the log")
}

func TestSnapshotOpensAtItsLSN(t *testing.T) {
	t.Parallel()
	o := testOptions()
	dir := t.TempDir()
	s := openShard(t, filepath.Join(dir, "live"), o)
	rng := rand.New(rand.NewPCG(1, 1))
	m := model{}
	fill(t, s, m, rng, 0, 100)
	require.NoError(t, s.Flush())
	fill(t, s, m, rng, 90, 120)
	for _, op := range []Op{{Type: OpDelete, ID: "dish-7"}, {Type: OpPatch, ID: "dish-8", Patch: patchPrice(77)}} {
		m.apply(op)
		write(t, s, op)
	}
	snap := filepath.Join(dir, "snap")
	lsn, err := s.Snapshot(snap)
	require.NoError(t, err)
	require.Equal(t, s.Applied(), lsn)

	write(t, s, Op{Type: OpDelete, ID: "dish-9"}) // after the snapshot
	require.NoError(t, s.Flush())
	require.NoError(t, s.Compact()) // removes the original files

	r := openShard(t, snap, o)
	require.Equal(t, lsn, r.Applied())
	requireSame(t, m, r, rng)
}

func TestR6_EveryStrategyReturnsOnlyMatchesDuringPatches(t *testing.T) {
	t.Parallel()
	o := testOptions()
	o.Manual = false
	o.FoldRows = 100
	o.WAL.Sync = func(*os.File) error { return nil }
	s := openShard(t, t.TempDir(), o)
	rng := rand.New(rand.NewPCG(1, 1))
	fill(t, s, model{}, rng, 0, 1000)

	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		rng := rand.New(rand.NewPCG(2, 2))
		for ctx.Err() == nil {
			_, err := s.Write(1, []Op{{Type: OpPatch, ID: fmt.Sprintf("dish-%d", rng.IntN(1000)), Patch: patchPrice(rng.IntN(20))}})
			if err != nil {
				require.ErrorIs(t, err, ErrOverloaded)
			}
		}
	})
	e := parse(t, `{"field":"price","lt":10}`)
	for i := range 600 {
		strategy := planner.Strategy(i % 4)
		res, err := s.Search(ctx, Query{Vector: vec(rng), K: 10, Filter: e, Strategy: strategy})
		require.NoError(t, err)
		require.Len(t, res.Hits, 10, strategy)
		for _, h := range res.Hits {
			require.Less(t, h.Attrs.Values[2].I, int64(10))
			require.Equal(t, "t1", h.Attrs.Tenant())
		}
	}
	stop()
	wg.Wait()
	none, err := s.Search(context.Background(), Query{Vector: vec(rng), K: 10, Filter: filter.Tenant("other")})
	require.NoError(t, err)
	require.Empty(t, none.Hits)
}

// Everything at once, for the race detector. An item that was deleted and never written again must not
// come back at any point.
func TestR4_CompactSnapshotUpdateAndSearchTogether(t *testing.T) {
	t.Parallel()
	o := testOptions()
	o.Manual = false
	o.FoldRows = 50
	o.WAL.Sync = func(*os.File) error { return nil }
	dir := t.TempDir()
	s := openShard(t, filepath.Join(dir, "live"), o)
	const items = 2000
	var deleted [items]atomic.Bool
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		rng := rand.New(rand.NewPCG(1, 1))
		for i := 0; ctx.Err() == nil; i++ {
			n := rng.IntN(items)
			id := fmt.Sprintf("dish-%d", n)
			op := Op{Type: OpUpsert, ID: id, Vector: vec(rng), Attrs: attrs("c1", i%20)}
			if n%5 == 0 && i > items {
				op = Op{Type: OpDelete, ID: id}
			} else if deleted[n].Load() {
				continue
			} else if i%3 == 0 {
				op = Op{Type: OpPatch, ID: id, Patch: patchPrice(i % 20)}
			}
			if _, err := s.Write(1, []Op{op}); err != nil {
				require.ErrorIs(t, err, ErrOverloaded)
				continue
			}
			if op.Type == OpDelete {
				deleted[n].Store(true) // acknowledged
			}
		}
	})
	for w := range 3 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 9))
			for ctx.Err() == nil {
				var before [items]bool
				for i := range before {
					before[i] = deleted[i].Load()
				}
				res, err := s.Search(context.Background(), Query{Vector: vec(rng), K: 50, Strategy: planner.Strategy(rng.IntN(4))})
				require.NoError(t, err)
				for _, h := range res.Hits {
					var n int
					_, err := fmt.Sscanf(h.ID, "dish-%d", &n)
					require.NoError(t, err)
					require.False(t, before[n], "%s was deleted before the search began", h.ID)
				}
			}
		})
	}
	snaps := 0
	wg.Go(func() {
		for ; ctx.Err() == nil; snaps++ {
			_, err := s.Snapshot(filepath.Join(dir, fmt.Sprintf("snap-%d", snaps)))
			require.NoError(t, err)
			time.Sleep(50 * time.Millisecond) // pacing only; the test does not depend on it
		}
	})
	wg.Wait()
	st := s.Stats()
	require.Positive(t, st.Compactions)
	require.Positive(t, snaps)
	require.NoError(t, s.Close())
	r := openShard(t, filepath.Join(dir, "live"), o)
	require.Equal(t, st.Items, r.Stats().Items)
	for i := range deleted {
		if deleted[i].Load() {
			_, ok := r.Get(fmt.Sprintf("dish-%d", i))
			require.False(t, ok)
		}
	}
	last := openShard(t, filepath.Join(dir, fmt.Sprintf("snap-%d", snaps-1)), o)
	require.Positive(t, last.Stats().Items)
}

func TestR5_ManyShardsAgreeWithOne(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(8, 8))
	o := testOptions()
	o.WAL.Sync = func(*os.File) error { return nil }
	one := openShard(t, t.TempDir(), o)
	parts := make([]*Shard, 4)
	for i := range parts {
		parts[i] = openShard(t, t.TempDir(), o)
	}
	for i := range 1000 {
		op := Op{Type: OpUpsert, ID: fmt.Sprintf("dish-%d", i), Vector: vec(rng), Attrs: attrs("c1", i%20)}
		cp := op
		cp.Vector = slices.Clone(op.Vector)
		write(t, one, op)
		write(t, parts[rng.IntN(len(parts))], cp)
	}
	for range 50 {
		q := Query{Vector: vec(rng), K: 20, Filter: parse(t, `{"field":"price","lt":15}`), Strategy: planner.Exact}
		want, err := one.Search(context.Background(), q)
		require.NoError(t, err)
		var got []Hit
		for _, p := range parts {
			r, err := p.Search(context.Background(), q)
			require.NoError(t, err)
			got = append(got, r.Hits...)
		}
		slices.SortFunc(got, func(a, b Hit) int {
			if a.Distance != b.Distance {
				if a.Distance < b.Distance {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})
		for i := range want.Hits {
			require.Equal(t, want.Hits[i].ID, got[i].ID)
			require.InDelta(t, want.Hits[i].Distance, got[i].Distance, 0)
		}
	}
}

func TestSearchHonoursDeadline(t *testing.T) {
	t.Parallel()
	s := openShard(t, t.TempDir(), testOptions())
	fill(t, s, model{}, rand.New(rand.NewPCG(1, 1)), 0, 100)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.Search(ctx, Query{Vector: make([]float32, testDim), K: 1})
	require.ErrorIs(t, err, context.Canceled)
}

func TestLogIsTruncatedAfterFlushButKeptForFollowers(t *testing.T) {
	t.Parallel()
	var retain atomic.Uint64
	o := testOptions()
	o.WAL.FileSize = 2 << 10
	o.RetainLSN = retain.Load
	s := openShard(t, t.TempDir(), o)
	fill(t, s, model{}, rand.New(rand.NewPCG(1, 1)), 0, 200)
	require.NoError(t, s.Flush())
	require.Equal(t, uint64(1), s.Log().First(), "a follower still needs the log")
	retain.Store(200)
	write(t, s, Op{Type: OpDelete, ID: "dish-1"})
	require.NoError(t, s.Flush())
	require.Greater(t, s.Log().First(), uint64(150))
}

func TestCorruptRecordStopsTheShard(t *testing.T) {
	t.Parallel()
	o := testOptions()
	s := openShard(t, t.TempDir(), o)
	require.NoError(t, s.Log().AppendSync([]wal.Record{{Pos: wal.Pos{Epoch: 1, LSN: 1}, Type: OpUpsert, Payload: []byte("junk")}}))
	require.ErrorIs(t, s.CommitTo(1, nil), wal.ErrCorrupt)
	require.Error(t, s.Err())
	_, err := s.Search(context.Background(), Query{Vector: make([]float32, testDim), K: 1})
	require.Error(t, err)
}

func FuzzDecodeOp(f *testing.F) {
	op := Op{Type: OpUpsert, ID: "a", Vector: make([]float32, testDim), Attrs: attrs("c", 1)}
	f.Add(OpUpsert, op.Encode())
	op = Op{Type: OpPatch, ID: "a", Patch: patchPrice(3)}
	f.Add(OpPatch, op.Encode())
	f.Fuzz(func(_ *testing.T, typ uint8, b []byte) { _, _ = decodeOp(testSchema, testDim, typ, b) })
}
