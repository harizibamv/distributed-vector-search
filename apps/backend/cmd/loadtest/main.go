// Command loadtest measures a running cluster through its public API. Its data is synthetic and repeatable.
//
//	loadtest load     stores the vectors
//	loadtest recall   recall@10 against latency for several ef_search values, with exact search as the reference
//	loadtest filters  latency and recall of each strategy at several filter selectivities
//	loadtest updates  search latency at a fixed rate, without and with updates
//	loadtest peak     throughput with a growing number of clients
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vectordb/internal/client"
	"vectordb/internal/model"
	"vectordb/internal/server"
	"vectordb/internal/vector"
)

const (
	k         = 10
	clusters  = 1000
	noise     = 0.6 // of each vector's length that is random instead of the cluster's centre
	buckets   = 1000
	batchSize = 250
	dataSeed  = 42
	querySeed = 43
	warmup    = 100
)

var synthetic = model.EmbeddingModel{Name: "synthetic-clusters", Version: "1"}

type test struct {
	*client.Client
	collection string
	dim, count int
	centres    [][]float32
	seconds    time.Duration
	queries    int
	report     *report
}

// report is written as JSON, so that graphs can be drawn from it.
type report struct {
	Command string           `json:"command"`
	Started time.Time        `json:"started"`
	Seconds float64          `json:"seconds"`
	Vectors int              `json:"vectors"`
	Dim     int              `json:"dim"`
	Rows    []map[string]any `json:"rows"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: loadtest load|recall|filters|updates|peak [flags]")
		os.Exit(2)
	}
	ctx, stop := server.SignalContext(context.Background())
	err := run(ctx, os.Args[1], os.Args[2:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, mode string, args []string) error {
	f := flag.NewFlagSet(mode, flag.ContinueOnError)
	api := f.String("api", "http://localhost:19200", "address of the API")
	keyFile := f.String("key-file", "", "file with an API key that has the admin scope")
	out := f.String("out", "", "write the results as JSON to this file")
	t := &test{}
	f.StringVar(&t.collection, "collection", "bench", "collection")
	f.IntVar(&t.count, "count", 500_000, "number of vectors")
	f.IntVar(&t.dim, "dim", 384, "dimensions")
	f.IntVar(&t.queries, "queries", 200, "queries for each measured point of recall and filters")
	f.DurationVar(&t.seconds, "duration", 20*time.Second, "length of each phase of updates and peak")
	shards := f.Int("shards", 4, "shards of a new collection")
	replicas := f.Int("replicas", 3, "copies of each shard")
	writers := f.Int("writers", 6, "batches sent at the same time")
	rate := f.Int("rate", 100, "searches per second in updates")
	updates := f.Int("updates", 500, "updates per second in updates")
	if err := f.Parse(args); err != nil {
		return err
	}
	key, err := os.ReadFile(*keyFile) //nolint:gosec // the path is an argument of whoever runs this tool
	if err != nil {
		return fmt.Errorf("read the API key (-key-file): %w", err)
	}
	t.Client = client.New(*api, strings.TrimSpace(string(key)))
	t.report = &report{Command: "loadtest " + mode + " " + strings.Join(args, " "), Started: time.Now().UTC(), Vectors: t.count, Dim: t.dim}
	r := rand.New(rand.NewPCG(dataSeed, 0)) //nolint:gosec // must be repeatable
	for range clusters {
		t.centres = append(t.centres, unit(r, t.dim))
	}
	start := time.Now()
	switch mode {
	case "load":
		err = t.load(ctx, *shards, *replicas, *writers)
	case "recall":
		err = t.recall(ctx)
	case "filters":
		err = t.filters(ctx)
	case "updates":
		err = t.updates(ctx, *rate, *updates)
	case "peak":
		err = t.peak(ctx)
	default:
		err = errors.New("unknown mode " + mode)
	}
	if err != nil {
		return err
	}
	t.report.Seconds = time.Since(start).Seconds()
	fmt.Printf("(%d vectors, %d dimensions, %.0f s)\n", t.count, t.dim, t.report.Seconds)
	if *out == "" {
		return nil
	}
	b, err := json.MarshalIndent(t.report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(*out, append(b, '\n'), 0o600) //nolint:gosec // as above
}

func unit(r *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = float32(r.NormFloat64())
	}
	return normalise(v)
}

func normalise(v []float32) []float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	for i := range v {
		v[i] = float32(float64(v[i]) / math.Sqrt(sum))
	}
	return v
}

// vector returns the i-th vector of a stream: a random cluster centre plus noise.
func (t *test) vector(seed, i uint64) []float32 {
	r := rand.New(rand.NewPCG(seed, i)) //nolint:gosec // must be repeatable
	c, v := t.centres[r.IntN(clusters)], unit(r, t.dim)
	for d := range v {
		v[d] = float32(1-noise)*c[d] + noise*v[d]
	}
	return normalise(v)
}

func (t *test) point(i int, version uint64) model.Point {
	bucket := rand.New(rand.NewPCG(dataSeed+2, uint64(i))).IntN(buckets) //nolint:gosec // must be repeatable
	return model.Point{
		ID: fmt.Sprintf("v%d", i), Vector: t.vector(dataSeed+version<<8, uint64(i)),
		Attributes: json.RawMessage(fmt.Sprintf(`{"bucket":%d}`, bucket)),
	}
}

func (t *test) load(ctx context.Context, shards, replicas, writers int) error {
	err := t.Create(ctx, map[string]any{
		"name": t.collection, "dimensions": t.dim, "metric": "cosine", "model": synthetic, "shards": shards, "replicas": replicas,
		"fields": []model.Field{{Name: "bucket", Type: "int"}},
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next, stored atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for ctx.Err() == nil {
				from := int(next.Add(batchSize)) - batchSize
				if from >= t.count {
					return
				}
				points := make([]model.Point, 0, batchSize)
				for i := from; i < min(from+batchSize, t.count); i++ {
					points = append(points, t.point(i, 0))
				}
				if err := t.Upsert(ctx, t.collection, synthetic, points); err != nil {
					cancel(err)
					return
				}
				if n := stored.Add(int64(len(points))); n%50_000 < batchSize {
					fmt.Printf("  %d stored, %.0f/s\n", n, float64(n)/time.Since(start).Seconds())
				}
			}
		})
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	took := time.Since(start).Seconds()
	t.report.Rows = append(t.report.Rows, map[string]any{"stored": t.count, "seconds": took, "per_second": float64(t.count) / took})
	fmt.Printf("stored %d vectors in %.0f s: %.0f/s\n", t.count, took, float64(t.count)/took)
	return nil
}

type query struct {
	vector   []float32
	filter   json.RawMessage
	strategy string
	ef       int
}

func (t *test) search(ctx context.Context, q *query) (*model.SearchResponse, time.Duration, error) {
	o := model.SearchOptions{K: k, Ef: q.ef, Partial: "deny", TimeoutMS: 10_000}
	r := model.Search{Model: synthetic, Vector: q.vector, Filter: q.filter, Strategy: q.strategy, SearchOptions: o}
	var res model.SearchResponse
	start := time.Now()
	_, err := t.Once(ctx, http.MethodPost, "/api/v1/collections/"+t.collection+"/search", r, &res)
	return &res, time.Since(start), err
}

type latencies []time.Duration

func (l latencies) ms(p float64) float64 {
	if len(l) == 0 {
		return 0
	}
	slices.Sort(l)
	return float64(l[min(len(l)-1, int(p*float64(len(l))))].Microseconds()) / 1000
}

func (t *test) row(r map[string]any) { t.report.Rows = append(t.report.Rows, r) }

// truth returns the exact answers, a few at a time.
func (t *test) truth(ctx context.Context, filter json.RawMessage) ([][]vector.Hit, error) {
	const parallel = 4
	out, errs := make([][]vector.Hit, t.queries), make([]error, parallel)
	var wg sync.WaitGroup
	for w := range parallel {
		wg.Go(func() {
			for i := w; i < t.queries && errs[w] == nil; i += parallel {
				res, _, err := t.search(ctx, &query{vector: t.vector(querySeed, uint64(i)), filter: filter, strategy: "exact"})
				out[i], errs[w] = res.Results, err
			}
		})
	}
	wg.Wait()
	return out, errors.Join(errs...)
}

// measure sends the queries one after another and compares the answers with the truth.
func (t *test) measure(ctx context.Context, truth [][]vector.Hit, q query) (recall float64, l latencies, plans map[string]int, err error) {
	plans = map[string]int{}
	for i := range warmup {
		q.vector = t.vector(querySeed+1, uint64(i))
		if _, _, err := t.search(ctx, &q); err != nil {
			return 0, nil, nil, err
		}
	}
	for i := range t.queries {
		q.vector = t.vector(querySeed, uint64(i))
		res, took, err := t.search(ctx, &q)
		if err != nil {
			return 0, nil, nil, err
		}
		l = append(l, took)
		recall += client.Recall(truth[i], res.Results)
		for p, n := range res.Plans {
			plans[p] += n
		}
	}
	return recall / float64(t.queries), l, plans, nil
}

func (t *test) recall(ctx context.Context) error {
	truth, err := t.truth(ctx, nil)
	if err != nil {
		return err
	}
	fmt.Println("| ef_search | recall@10 | p50 ms | p95 ms | p99 ms |\n|---|---|---|---|---|")
	line := func(name string, q query) error {
		r, l, _, err := t.measure(ctx, truth, q)
		if err != nil {
			return err
		}
		fmt.Printf("| %s | %.4f | %.2f | %.2f | %.2f |\n", name, r, l.ms(.5), l.ms(.95), l.ms(.99))
		t.row(map[string]any{"ef": q.ef, "strategy": q.strategy, "recall": r, "p50_ms": l.ms(.5), "p95_ms": l.ms(.95), "p99_ms": l.ms(.99)})
		return nil
	}
	for _, ef := range []int{10, 20, 50, 100, 200, 400} {
		if err := line(fmt.Sprint(ef), query{ef: ef}); err != nil {
			return err
		}
	}
	return line("exact", query{strategy: "exact"})
}

func (t *test) filters(ctx context.Context) error {
	fmt.Println("| Matching | Strategy | recall@10 | p50 ms | p95 ms | Segments: exact / filtered / post |\n|---|---|---|---|---|---|")
	for _, below := range []int{1, 10, 50, 100, 200, 500} {
		f := json.RawMessage(fmt.Sprintf(`{"field":"bucket","lt":%d}`, below))
		truth, err := t.truth(ctx, f)
		if err != nil {
			return err
		}
		for _, s := range []string{"exact", "filtered", "post_filter", "auto"} {
			r, l, p, err := t.measure(ctx, truth, query{filter: f, strategy: s, ef: 100})
			if err != nil {
				return err
			}
			share := float64(below) / buckets
			fmt.Printf("| %.1f%% | %s | %.4f | %.2f | %.2f | %d / %d / %d |\n", share*100, s, r, l.ms(.5), l.ms(.95), p["exact"], p["filtered"], p["post_filter"])
			t.row(map[string]any{"matching": share, "strategy": s, "recall": r, "p50_ms": l.ms(.5), "p95_ms": l.ms(.95), "plans": p})
		}
	}
	return nil
}

// updates searches at a fixed rate. Latency counts from the moment a search was due, so a stall also shows in the
// searches that had to wait for it.
func (t *test) updates(ctx context.Context, rate, updates int) error {
	fmt.Println("| Updates/s asked | Updates/s done | Searches/s | p50 ms | p95 ms | p99 ms | Errors |\n|---|---|---|---|---|---|---|")
	for _, u := range []int{0, updates} {
		phase, cancel := context.WithTimeout(ctx, t.seconds)
		var done, failed atomic.Int64
		var wg sync.WaitGroup
		if u > 0 {
			wg.Go(func() { t.keepUpdating(phase, u, &done, &failed) })
		}
		start := time.Now()
		var mu sync.Mutex
		var l latencies
		for i := 0; phase.Err() == nil; i++ {
			due := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
			time.Sleep(time.Until(due))
			wg.Go(func() {
				if _, _, err := t.search(ctx, &query{vector: t.vector(querySeed, uint64(i)), ef: 100}); err != nil {
					failed.Add(1)
					return
				}
				mu.Lock()
				l = append(l, time.Since(due))
				mu.Unlock()
			})
		}
		wg.Wait()
		cancel()
		s := t.seconds.Seconds()
		fmt.Printf("| %d | %.0f | %.0f | %.2f | %.2f | %.2f | %d |\n", u, float64(done.Load())/s, float64(len(l))/s, l.ms(.5), l.ms(.95), l.ms(.99), failed.Load())
		t.row(map[string]any{
			"updates_asked": u, "updates": float64(done.Load()) / s, "searches": float64(len(l)) / s,
			"p50_ms": l.ms(.5), "p95_ms": l.ms(.95), "p99_ms": l.ms(.99), "errors": failed.Load(),
		})
	}
	return ctx.Err()
}

func (t *test) keepUpdating(ctx context.Context, perSecond int, done, failed *atomic.Int64) {
	const size = 25
	r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1)) //nolint:gosec // any items will do
	start := time.Now()
	version := uint64(start.Unix())
	limit := make(chan struct{}, 32)
	var wg sync.WaitGroup
	defer wg.Wait()
	for n := 0; ctx.Err() == nil; n += size {
		time.Sleep(time.Until(start.Add(time.Duration(n) * time.Second / time.Duration(perSecond))))
		points := make([]model.Point, size)
		for i := range points {
			points[i] = t.point(r.IntN(t.count), version)
		}
		limit <- struct{}{}
		wg.Go(func() {
			defer func() { <-limit }()
			var res model.WriteResponse
			_, err := t.Once(context.WithoutCancel(ctx), http.MethodPost, "/api/v1/collections/"+t.collection+"/points",
				map[string]any{"model": synthetic, "points": points}, &res)
			if err != nil {
				failed.Add(size)
				return
			}
			for _, it := range res.Items {
				if it.Status == "ok" {
					done.Add(1)
				} else {
					failed.Add(1)
				}
			}
		})
	}
}

func (t *test) peak(ctx context.Context) error {
	fmt.Println("| Clients | Searches/s | p50 ms | p95 ms | p99 ms | Errors |\n|---|---|---|---|---|---|")
	for _, clients := range []int{1, 4, 16, 32} {
		phase, cancel := context.WithTimeout(ctx, t.seconds)
		var mu sync.Mutex
		var l latencies
		var failed atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		for c := range clients {
			wg.Go(func() {
				var mine latencies
				for i := uint64(c) << 32; phase.Err() == nil; i++ {
					_, took, err := t.search(ctx, &query{vector: t.vector(querySeed, i), ef: 100})
					if err != nil {
						failed.Add(1)
						continue
					}
					mine = append(mine, took)
				}
				mu.Lock()
				l = append(l, mine...)
				mu.Unlock()
			})
		}
		wg.Wait()
		cancel()
		rate := float64(len(l)) / time.Since(start).Seconds()
		fmt.Printf("| %d | %.0f | %.2f | %.2f | %.2f | %d |\n", clients, rate, l.ms(.5), l.ms(.95), l.ms(.99), failed.Load())
		t.row(map[string]any{"clients": clients, "searches": rate, "p50_ms": l.ms(.5), "p95_ms": l.ms(.95), "p99_ms": l.ms(.99), "errors": failed.Load()})
	}
	return ctx.Err()
}
