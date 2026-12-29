// Command annbench measures the index alone on a public dataset in the fvecs format, such as SIFT1M. It uses one
// thread for searches, like bench/hnswlib/main.cpp does with hnswlib.
//
//	annbench -base sift_base.fvecs -queries sift_query.fvecs -truth sift_groundtruth.ivecs
package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/hnsw"
	"vectordb/internal/engine/planner"
)

const k = 10

func main() {
	base := flag.String("base", "", "vectors to index")
	queries := flag.String("queries", "", "queries")
	truth := flag.String("truth", "", "true neighbours of each query")
	m := flag.Int("m", 16, "links per vector")
	efc := flag.Int("ef-construction", 200, "search width while building")
	workers := flag.Int("workers", 8, "threads for building")
	filters := flag.Int("filters", 0, "instead compare the filter strategies on a segment with this many vectors")
	flag.Parse()
	if *filters > 0 {
		if err := selectivity(*base, *queries, *filters, hnsw.Config{M: *m, EfConstruction: *efc, Workers: *workers, Seed: 1}); err != nil {
			fmt.Fprintln(os.Stderr, "annbench:", err)
			os.Exit(1)
		}
		return
	}
	if err := run(*base, *queries, *truth, hnsw.Config{M: *m, EfConstruction: *efc, Workers: *workers, Seed: 1}); err != nil {
		fmt.Fprintln(os.Stderr, "annbench:", err)
		os.Exit(1)
	}
}

// read loads a file in which every row is its length followed by that many 4-byte values. It reads row by row,
// because a large file and its values would not fit in memory together.
func read[T any](path string, convert func(uint32) T) (dim int, out []T, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, nil, err
	}
	r := bufio.NewReaderSize(f, 1<<20)
	head, err := r.Peek(4)
	if err != nil {
		return 0, nil, fmt.Errorf("%s: %w", path, err)
	}
	dim = int(binary.LittleEndian.Uint32(head))
	size := int64(4) * (int64(dim) + 1)
	if dim <= 0 || dim > 1<<16 || info.Size()%size != 0 {
		return 0, nil, errors.New(path + " is not in the fvecs format")
	}
	row := make([]byte, size)
	out = make([]T, 0, info.Size()/size*int64(dim))
	for range info.Size() / size {
		if _, err := io.ReadFull(r, row); err != nil {
			return 0, nil, err
		}
		for i := 4; i < len(row); i += 4 {
			out = append(out, convert(binary.LittleEndian.Uint32(row[i:])))
		}
	}
	return dim, out, nil
}

func run(base, queries, truth string, c hnsw.Config) error {
	dim, data, err := read(base, math.Float32frombits)
	if err != nil {
		return err
	}
	qdim, q, err := read(queries, math.Float32frombits)
	if err != nil {
		return err
	}
	width, want, err := read(truth, func(v uint32) uint32 { return v })
	if err != nil {
		return err
	}
	if qdim != dim || width < k || len(want)/width != len(q)/dim {
		return errors.New("the files do not belong together")
	}
	dist := distance.L2.Func()
	start := time.Now()
	g, err := hnsw.Build(context.Background(), dist, dim, data, c)
	if err != nil {
		return err
	}
	fmt.Printf("%d vectors, %d dimensions, M=%d, efConstruction=%d, kernel %s\nbuild: %.1f s with %d threads\n",
		len(data)/dim, dim, c.M, c.EfConstruction, distance.KernelName(), time.Since(start).Seconds(), c.Workers)
	fmt.Println("| ef | recall@10 | queries/s (1 thread) |\n|---|---|---|")
	n := len(q) / dim
	for _, ef := range []int{10, 20, 50, 100, 200, 400} {
		found := 0
		start := time.Now()
		for i := range n {
			res, _ := g.Search(dist, data, q[i*dim:(i+1)*dim], k, hnsw.SearchOptions{Ef: ef})
			for _, r := range res {
				for _, w := range want[i*width : i*width+k] {
					if r.Row == w {
						found++
						break
					}
				}
			}
		}
		fmt.Printf("| %d | %.4f | %.0f |\n", ef, float64(found)/float64(n*k), float64(n)/time.Since(start).Seconds())
	}
	return nil
}

// selectivity finds the point where walking the graph becomes cheaper than comparing every match.
func selectivity(base, queries string, rows int, c hnsw.Config) error {
	const efSearch, count = 100, 300
	dim, data, err := read(base, math.Float32frombits)
	if err != nil {
		return err
	}
	_, q, err := read(queries, math.Float32frombits)
	if err != nil {
		return err
	}
	if rows*dim > len(data) || count*dim > len(q) {
		return errors.New("the files have too few vectors")
	}
	data = slices.Clone(data[:rows*dim])
	dist := distance.L2.Func()
	g, err := hnsw.Build(context.Background(), dist, dim, data, c)
	if err != nil {
		return err
	}
	fmt.Println("| Vectors | Matching | exact ms | filtered ms | recall | post-filter ms | recall |\n|---|---|---|---|---|---|---|")
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // must be repeatable
	for _, share := range []float64{0.001, 0.01, 0.02, 0.05, 0.1, 0.15, 0.2, 0.3, 0.5} {
		match, list := make([]bool, rows), []uint32{}
		for i := range match {
			if r.Float64() < share {
				match[i], list = true, append(list, uint32(i)) //nolint:gosec // rows fit in 32 bits
			}
		}
		allow := func(row uint32) bool { return match[row] }
		truth := make([][]hnsw.Candidate, count)
		vec := func(i int) []float32 { return q[i*dim : (i+1)*dim] }
		exact := timed(func(i int) {
			best := make([]hnsw.Candidate, 0, k+1)
			for _, row := range list {
				d := dist(vec(i), data[int(row)*dim:(int(row)+1)*dim])
				if len(best) == k && d >= best[k-1].Dist {
					continue
				}
				at, _ := slices.BinarySearchFunc(best, d, func(c hnsw.Candidate, d float32) int { return cmp.Compare(c.Dist, d) })
				best = slices.Insert(best, at, hnsw.Candidate{Dist: d, Row: row})
				best = best[:min(k, len(best))]
			}
			truth[i] = best
		}, count)
		found := make([][]hnsw.Candidate, count)
		filtered := timed(func(i int) {
			found[i], _ = g.Search(dist, data, vec(i), k, hnsw.SearchOptions{Ef: planner.FilteredEf(efSearch, share), Allow: allow})
		}, count)
		fr := recallOf(truth, found)
		post := timed(func(i int) {
			all, _ := g.Search(dist, data, vec(i), planner.PostFetch(k, share), hnsw.SearchOptions{Ef: efSearch})
			found[i] = slices.DeleteFunc(all, func(c hnsw.Candidate) bool { return !match[c.Row] })
			found[i] = found[i][:min(k, len(found[i]))]
		}, count)
		fmt.Printf("| %d | %.1f%% | %.3f | %.3f | %.4f | %.3f | %.4f |\n", rows, share*100, exact, filtered, fr, post, recallOf(truth, found))
	}
	return nil
}

// timed returns the mean time of a search in milliseconds. The clock of Windows is too coarse for single ones.
func timed(f func(int), n int) float64 {
	start := time.Now()
	for i := range n {
		f(i)
	}
	return time.Since(start).Seconds() * 1000 / float64(n)
}

func recallOf(want, got [][]hnsw.Candidate) float64 {
	hit, all := 0, 0
	for i := range want {
		all += len(want[i])
		for _, c := range got[i] {
			if len(want[i]) > 0 && c.Dist <= want[i][len(want[i])-1].Dist {
				hit++
			}
		}
	}
	return float64(hit) / float64(max(all, 1))
}
