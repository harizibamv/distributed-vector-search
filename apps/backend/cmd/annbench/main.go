// Command annbench measures the index alone on a public dataset in the fvecs format, such as SIFT1M. It uses one
// thread for searches, like bench/hnswlib/main.cpp does with hnswlib.
//
//	annbench -base sift_base.fvecs -queries sift_query.fvecs -truth sift_groundtruth.ivecs
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"time"

	"vectordb/internal/engine/distance"
	"vectordb/internal/engine/hnsw"
)

const k = 10

func main() {
	base := flag.String("base", "", "vectors to index")
	queries := flag.String("queries", "", "queries")
	truth := flag.String("truth", "", "true neighbours of each query")
	m := flag.Int("m", 16, "links per vector")
	efc := flag.Int("ef-construction", 200, "search width while building")
	workers := flag.Int("workers", 8, "threads for building")
	flag.Parse()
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
