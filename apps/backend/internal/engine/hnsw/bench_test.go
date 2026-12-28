package hnsw

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/distance"
	"vectordb/internal/testing/dataset"
)

const benchDim, benchRows = 384, 50_000

var benchIndex = sync.OnceValues(func() (*Graph, []float32) {
	data := dataset.NewClustered(7, benchDim, 500).Vectors(benchRows)
	for i := range benchRows {
		if err := distance.Cosine.Prepare(data[i*benchDim : (i+1)*benchDim]); err != nil {
			panic(err)
		}
	}
	start := time.Now()
	g, err := Build(context.Background(), distance.Cosine.Func(), benchDim, data, Config{M: 16, EfConstruction: 200, Seed: 1})
	if err != nil {
		panic(err)
	}
	fmt.Printf("built %d rows in %s, %.1f link bytes/row, kernel %s\n",
		benchRows, time.Since(start).Round(time.Millisecond), float64(g.SizeBytes())/benchRows, distance.KernelName())
	return g, data
})

// BenchmarkSearch reports latency, recall@10 and distance computations for several efSearch values.
func BenchmarkSearch(b *testing.B) {
	g, data := benchIndex()
	const queries = 200
	d := distance.Cosine.Func()
	qs := dataset.NewClustered(7, benchDim, 500).Fork(99).Vectors(queries)
	truth := make([]map[uint32]bool, queries)
	for i := range queries {
		q := qs[i*benchDim : (i+1)*benchDim]
		require.NoError(b, distance.Cosine.Prepare(q))
		truth[i] = map[uint32]bool{}
		for _, c := range Exact(d, benchDim, data, q, 10, nil) {
			truth[i][c.Row] = true
		}
	}
	for _, ef := range []int{20, 50, 100, 200, 400} {
		b.Run(fmt.Sprintf("ef=%d", ef), func(b *testing.B) {
			hits, visited, i := 0, 0, 0
			for b.Loop() {
				q := i % queries
				res, st := g.Search(d, data, qs[q*benchDim:(q+1)*benchDim], 10, SearchOptions{Ef: ef})
				visited += st.Visited
				for _, c := range res {
					if truth[q][c.Row] {
						hits++
					}
				}
				i++
			}
			b.ReportMetric(float64(hits)/float64(10*i), "recall@10")
			b.ReportMetric(float64(visited)/float64(i), "distances/op")
		})
	}
}
