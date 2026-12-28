package hnsw

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/distance"
	"vectordb/internal/testing/dataset"
)

const dim = 32

func build(t testing.TB, metric distance.Metric, n int, cfg Config) (*Graph, []float32, *dataset.Clustered) {
	t.Helper()
	gen := dataset.NewClustered(7, dim, 40)
	data := gen.Vectors(n)
	if metric == distance.Cosine {
		for i := range n {
			require.NoError(t, metric.Prepare(data[i*dim:(i+1)*dim]))
		}
	}
	g, err := Build(context.Background(), metric.Func(), dim, data, cfg)
	require.NoError(t, err)
	return g, data, gen
}

func recall(t testing.TB, g *Graph, metric distance.Metric, data []float32, queries []float32, ef int, allow func(uint32) bool) float64 {
	t.Helper()
	const k = 10
	hits, total := 0, 0
	for q := 0; q < len(queries); q += dim {
		query := queries[q : q+dim]
		if metric == distance.Cosine {
			require.NoError(t, metric.Prepare(query))
		}
		want := map[uint32]bool{}
		for _, c := range Exact(metric.Func(), dim, data, query, k, allow) {
			want[c.Row] = true
		}
		got, _ := g.Search(metric.Func(), data, query, k, SearchOptions{Ef: ef, Allow: allow})
		for _, c := range got {
			if want[c.Row] {
				hits++
			}
		}
		total += len(want)
	}
	return float64(hits) / float64(total)
}

func TestRecallAtLeast95ForEveryMetric(t *testing.T) {
	for _, m := range []distance.Metric{distance.Cosine, distance.Dot, distance.L2} {
		t.Run(m.String(), func(t *testing.T) {
			g, data, gen := build(t, m, 10_000, Config{M: 16, EfConstruction: 200, Seed: 1})
			r := recall(t, g, m, data, gen.Vectors(100), 100, nil)
			t.Logf("recall@10 = %.4f", r)
			require.GreaterOrEqual(t, r, 0.95)
		})
	}
}

func TestFilteredSearchReturnsOnlyAllowedRows(t *testing.T) {
	g, data, gen := build(t, distance.L2, 5_000, Config{M: 16, EfConstruction: 100, Seed: 1})
	allow := func(r uint32) bool { return r%10 == 3 }
	require.GreaterOrEqual(t, recall(t, g, distance.L2, data, gen.Vectors(50), 100, allow), 0.9)
	res, st := g.Search(distance.L2.Func(), data, gen.Vectors(1), 10, SearchOptions{Ef: 50, Allow: allow})
	require.Len(t, res, 10)
	require.False(t, st.BudgetExceeded)
	for _, c := range res {
		require.True(t, allow(c.Row))
	}
}

func TestVisitBudgetIsReported(t *testing.T) {
	g, data, gen := build(t, distance.L2, 5_000, Config{M: 16, EfConstruction: 100, Seed: 1})
	_, st := g.Search(distance.L2.Func(), data, gen.Vectors(1), 10,
		SearchOptions{Ef: 50, MaxVisits: 200, Allow: func(uint32) bool { return false }})
	require.True(t, st.BudgetExceeded)
	require.LessOrEqual(t, st.Visited, 200+2*16)
}

func TestSmallAndDegenerateGraphs(t *testing.T) {
	d := distance.L2.Func()
	for n := range 6 {
		data := make([]float32, n*dim) // every vector identical
		g, err := Build(context.Background(), d, dim, data, Config{M: 4, EfConstruction: 10})
		require.NoError(t, err)
		res, _ := g.Search(d, data, make([]float32, dim), 10, SearchOptions{Ef: 10})
		require.Len(t, res, n)
	}
	// Many duplicates must not disconnect the graph from the few distinct points. One worker: rows
	// inserted at the same moment may not link to each other, so a parallel build guarantees that every
	// row is reachable (TestEveryRowIsReachable) but not that a given efSearch finds it.
	n := 2000
	data := make([]float32, n*dim)
	for i := n - 5; i < n; i++ {
		data[i*dim] = float32(i)
	}
	g, err := Build(context.Background(), d, dim, data, Config{M: 8, EfConstruction: 64, Seed: 9, Workers: 1})
	require.NoError(t, err)
	q := make([]float32, dim)
	q[0] = float32(n)
	res, _ := g.Search(d, data, q, 1, SearchOptions{Ef: 64})
	require.Equal(t, uint32(n-1), res[0].Row)
}

func TestGraphInvariants(t *testing.T) {
	g, _, _ := build(t, distance.L2, 3_000, Config{M: 8, EfConstruction: 60, Seed: 2})
	for row := range uint32(g.Len()) {
		for level := 0; level <= g.level(row); level++ {
			links := g.links(row, level)
			require.LessOrEqual(t, len(links), g.maxLinks(level))
			seen := map[uint32]bool{}
			for _, l := range links {
				require.NotEqual(t, row, l, "self link")
				require.False(t, seen[l], "duplicate link")
				require.GreaterOrEqual(t, g.level(l), level)
				seen[l] = true
			}
		}
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	g, data, gen := build(t, distance.L2, 1_000, Config{M: 8, EfConstruction: 60, Seed: 2})
	var buf bytes.Buffer
	require.NoError(t, g.Encode(&buf))
	g2, err := Decode(buf.Bytes())
	require.NoError(t, err)
	q := gen.Vectors(1)
	a, _ := g.Search(distance.L2.Func(), data, q, 10, SearchOptions{Ef: 50})
	b, _ := g2.Search(distance.L2.Func(), data, q, 10, SearchOptions{Ef: 50})
	require.Equal(t, a, b)
}

func FuzzDecodeGraph(f *testing.F) {
	data := dataset.NewClustered(1, 4, 2).Vectors(20)
	g, err := Build(context.Background(), distance.L2.Func(), 4, data, Config{M: 4, EfConstruction: 10})
	require.NoError(f, err)
	var buf bytes.Buffer
	require.NoError(f, g.Encode(&buf))
	f.Add(buf.Bytes())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		g, err := Decode(b)
		if err != nil || g.Len() > 20 {
			return
		}
		// A graph that decodes must be safe to search.
		g.Search(distance.L2.Func(), data, data[:4], 5, SearchOptions{Ef: 10})
	})
}

func TestBuildStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	data := dataset.NewClustered(1, dim, 2).Vectors(500)
	_, err := Build(ctx, distance.L2.Func(), dim, data, Config{M: 8, EfConstruction: 50})
	require.ErrorIs(t, err, context.Canceled)
}

func TestLevelDistributionMatchesPaper(t *testing.T) {
	g, _, _ := build(t, distance.L2, 20_000, Config{M: 16, EfConstruction: 20, Seed: 5})
	upper := 0
	for r := range uint32(g.Len()) {
		upper += g.level(r)
	}
	// Expected levels above zero per node: 1/(M-1).
	require.InDelta(t, 1.0/15, float64(upper)/float64(g.Len()), 0.01)
}

// Parallel insertions do not see each other, and pruning can remove the last link to a row. A row that
// cannot be reached can never be found, whatever efSearch is.
func TestEveryRowIsReachable(t *testing.T) {
	for seed := range uint64(5) {
		data := make([]float32, 3000*dim)
		copy(data, dataset.NewClustered(seed, dim, 5).Vectors(500))
		for i := 2990; i < 3000; i++ { // a few outliers, inserted last and at the same time
			data[i*dim] = float32(100 * i)
		}
		g, err := Build(context.Background(), distance.L2.Func(), dim, data, Config{M: 4, EfConstruction: 40, Seed: seed, Workers: 16})
		require.NoError(t, err)
		require.Zero(t, len(g.unreachable()), "seed %d", seed) //nolint:testifylint // a list of thousands of rows is unreadable
	}
}

// unreachable lists the rows that cannot be reached from the entry point on layer 0.
func (g *Graph) unreachable() []uint32 {
	if g.n == 0 {
		return nil
	}
	seen := make([]bool, g.n)
	seen[g.entry] = true
	g.markReachable(seen, g.entry)
	var out []uint32
	for row, ok := range seen {
		if !ok {
			out = append(out, uint32(row))
		}
	}
	return out
}
