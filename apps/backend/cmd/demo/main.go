// Command demo shows a failover on the local Compose stack: it searches dishes with filters, kills the primary of a
// shard while writers are busy, waits for the new one, and compares the data with every acknowledged write.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"vectordb/internal/client"
	"vectordb/internal/config"
	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
	"vectordb/internal/model"
	"vectordb/internal/server"
	"vectordb/internal/vector"
)

const (
	dishes     = 20_000
	writers    = 4
	perBatch   = 5
	steady     = 3 * time.Second // of normal writes before and after the failure
	patience   = 60 * time.Second
	queries    = 100
	verifiers  = 16
	collection = "dishes"
)

func main() {
	api := flag.String("api", "http://localhost:19200", "address of the API")
	file := flag.String("compose", "docker-compose.yml", "Compose file of the running stack")
	flag.Parse()
	ctx, stop := server.SignalContext(context.Background())
	err := run(ctx, *api, *file)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "\nFAILED:", err)
		os.Exit(1)
	}
	fmt.Println("\nPASSED")
}

type demo struct {
	*client.Client
	compose string
	embed   embed.Fake
}

func (d *demo) docker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", d.compose}, args...)...) //nolint:gosec // fixed commands
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("docker compose %s: %w: %s", args[0], err, stderr.String())
	}
	return strings.TrimSpace(string(out)), nil
}

func run(ctx context.Context, api, compose string) error {
	c, err := config.Load(func() []string { return nil })
	if err != nil {
		return err
	}
	d := &demo{compose: compose, embed: embed.Fake{Dim: c.Embedding.Dim}}
	step("Create a tenant and %d synthetic dishes", dishes)
	key, err := d.docker(ctx, "run", "--rm", "-T", "seed", "tenant", "-org", "org_failover_demo", "-scopes", "admin,operator")
	if err != nil {
		return err
	}
	d.Client = client.New(api, key)
	if err := d.CreateDishes(ctx, collection, d.embed.Model(), 4, 3); err != nil {
		return err
	}
	if err := d.LoadDishes(ctx, collection, d.embed, dish.NewSynthetic(1, dishes), writers); err != nil {
		return err
	}
	if err := d.search(ctx); err != nil {
		return err
	}
	before, err := d.recall(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("  recall@10 against exact search: %.4f\n", before)

	w, err := d.failover(ctx)
	if err != nil {
		return err
	}
	step("Compare the data with every acknowledged write")
	if err := d.verify(ctx, w); err != nil {
		return err
	}
	after, err := d.recall(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("  recall@10 against exact search: %.4f before, %.4f after\n", before, after)
	if after < before-0.01 {
		return errors.New("recall fell")
	}
	return nil
}

func step(format string, args ...any) { fmt.Printf("\n== "+format+"\n", args...) }

func (d *demo) search(ctx context.Context) error {
	step("Search dishes with filters")
	for _, q := range []model.DishSearch{
		{Query: "something light and hot for a cold", City: "bengaluru", Diet: []string{"veg", "vegan"}, MaxPrice: 30000, IncludeClosed: true},
		{Query: "spicy biryani", City: "chennai", MinRating: 4.5, IncludeClosed: true},
		{Query: "crisp dosa", Near: &model.Near{Lat: 12.9716, Lon: 77.5946, RadiusM: 5000}},
	} {
		q.K = 3
		var res struct {
			Results []struct {
				Distance   float32         `json:"distance"`
				Attributes dish.Attributes `json:"attributes"`
			} `json:"results"`
			Complete bool `json:"complete"`
			TookMS   int  `json:"took_ms"`
		}
		if _, err := d.Call(ctx, http.MethodPost, "/api/v1/dishes/search", q, &res); err != nil {
			return err
		}
		filters := q
		filters.Query, filters.SearchOptions = "", model.SearchOptions{}
		b, err := json.Marshal(filters)
		if err != nil {
			return err
		}
		fmt.Printf("  %q %s: complete=%v, %d ms\n", q.Query, strings.Replace(string(b), `"query":"",`, "", 1), res.Complete, res.TookMS)
		for _, r := range res.Results {
			a := r.Attributes
			fmt.Printf("    %.3f  %-24s ₹%-4d %.1f★  %-8s %s\n", r.Distance, a.Name, a.PricePaise/100, a.Rating, a.Diet, a.Restaurant)
		}
	}
	return nil
}

func (d *demo) one(ctx context.Context, v []float32, k int, strategy string) (*model.SearchResponse, error) {
	m := d.embed.Model()
	r := model.Search{
		Model: model.EmbeddingModel{Name: m.Name, Version: m.Version}, Vector: v, Strategy: strategy,
		SearchOptions: model.SearchOptions{K: k, TimeoutMS: 5000, Partial: "deny"},
	}
	var res model.SearchResponse
	_, err := d.Call(ctx, http.MethodPost, "/api/v1/collections/"+collection+"/search", r, &res)
	return &res, err
}

// recall compares normal searches with exact ones. The queries are random, so that the answer is not simply a group
// of identical dishes.
func (d *demo) recall(ctx context.Context) (float64, error) {
	r, sum := rand.New(rand.NewPCG(9, 9)), 0.0 //nolint:gosec // must be repeatable
	for range queries {
		v := make([]float32, d.embed.Dim)
		for i := range v {
			v[i] = float32(r.NormFloat64())
		}
		want, err := d.one(ctx, v, 10, "exact")
		if err != nil {
			return 0, err
		}
		got, err := d.one(ctx, v, 10, "")
		if err != nil {
			return 0, err
		}
		sum += client.Recall(want.Results, got.Results)
	}
	return sum / queries, nil
}

func (d *demo) primary(ctx context.Context, id string) (*vector.ShardStatus, error) {
	var st vector.ClusterStatus
	if _, err := d.Call(ctx, http.MethodGet, "/api/v1/admin/cluster", nil, &st); err != nil {
		return nil, err
	}
	for i := range st.Shards {
		if st.Shards[i].Collection == id && st.Shards[i].Shard == 0 {
			return &st.Shards[i], nil
		}
	}
	return nil, errors.New("the shard is not in the cluster status")
}

// writes remembers what the API acknowledged.
type writes struct {
	mu       sync.Mutex
	acked    map[string]int
	failed   int
	last     time.Time
	gap      time.Duration // the longest time without an acknowledged write
	searches int
	broken   int // searches that failed
	stale    int
	partial  int
}

func (d *demo) write(ctx context.Context, w *writes, writer int) {
	m := d.embed.Model()
	for n := 0; ctx.Err() == nil; n++ {
		points := make([]model.Point, perBatch)
		for i := range points {
			id := fmt.Sprintf("demo-%d-%d", writer, n*perBatch+i)
			v, err := d.embed.Embed(ctx, []string{id})
			if err != nil {
				return
			}
			a := dish.Attributes{City: "demo", Diet: "veg", PricePaise: int64(n), Name: id}
			attrs, err := a.JSON()
			if err != nil {
				return
			}
			points[i] = model.Point{ID: id, Vector: v[0], Attributes: attrs}
		}
		var res model.WriteResponse
		_, err := d.Once(ctx, http.MethodPost, "/api/v1/collections/"+collection+"/points",
			map[string]any{"model": model.EmbeddingModel{Name: m.Name, Version: m.Version}, "points": points}, &res)
		w.mu.Lock()
		if err != nil {
			w.failed += perBatch
		}
		all := err == nil
		for _, it := range res.Items {
			if it.Status == "ok" {
				w.acked[it.ID] = n
			} else {
				w.failed, all = w.failed+1, false
			}
		}
		if all { // a batch touches several shards, so all of them must work
			w.gap, w.last = max(w.gap, time.Since(w.last)), time.Now()
		}
		w.mu.Unlock()
	}
}

func (d *demo) keepSearching(ctx context.Context, w *writes) {
	for ctx.Err() == nil {
		v, err := d.embed.Embed(ctx, []string{"spicy biryani"})
		if err != nil {
			return
		}
		m := d.embed.Model()
		var res model.SearchResponse
		_, err = d.Once(ctx, http.MethodPost, "/api/v1/collections/"+collection+"/search", model.Search{
			Model: model.EmbeddingModel{Name: m.Name, Version: m.Version}, Vector: v[0], SearchOptions: model.SearchOptions{K: 10},
		}, &res)
		if ctx.Err() != nil {
			return
		}
		w.mu.Lock()
		w.searches++
		switch {
		case err != nil:
			w.broken++
		case !res.Complete:
			w.partial++
		case res.Stale:
			w.stale++
		}
		w.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

func (d *demo) failover(ctx context.Context) (*writes, error) {
	var col model.Collection
	if _, err := d.Call(ctx, http.MethodGet, "/api/v1/collections/"+collection, nil, &col); err != nil {
		return nil, err
	}
	id := col.ID.String()
	step("Kill a primary while %d writers are busy", writers)
	w := &writes{acked: map[string]int{}, last: time.Now()}
	busy, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() { d.write(busy, w, i) })
	}
	wg.Go(func() { d.keepSearching(busy, w) })
	if err := sleep(ctx, steady); err != nil {
		return nil, err
	}
	old, err := d.primary(ctx, id)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	count := len(w.acked)
	w.gap = 0
	w.mu.Unlock()
	fmt.Printf("  %d writes acknowledged so far; killing %s, the primary of shard 0 (epoch %d)\n", count, old.Primary, old.Epoch)
	killed := time.Now()
	if _, err := d.docker(ctx, "kill", old.Primary); err != nil {
		return nil, err
	}
	for {
		s, err := d.primary(ctx, id)
		if err != nil {
			return nil, err
		}
		if s.Primary != "" && s.Primary != old.Primary {
			fmt.Printf("  %s is the new primary (epoch %d), seen %.1f s after the kill command\n", s.Primary, s.Epoch, time.Since(killed).Seconds())
			break
		}
		if time.Since(killed) > patience {
			return nil, errors.New("no new primary")
		}
		if err := sleep(ctx, 50*time.Millisecond); err != nil {
			return nil, err
		}
	}
	if err := sleep(ctx, steady); err != nil {
		return nil, err
	}
	stop()
	wg.Wait()
	fmt.Printf("  longest time without a complete batch: %.1f s; %d writes acknowledged, %d not confirmed\n", w.gap.Seconds(), len(w.acked), w.failed)
	fmt.Printf("  %d searches meanwhile: %d failed, %d partial, %d marked stale\n", w.searches, w.broken, w.partial, w.stale)

	step("Start %s again and wait until it has caught up", old.Primary)
	start := time.Now()
	if _, err := d.docker(ctx, "start", old.Primary); err != nil {
		return nil, err
	}
	for {
		s, err := d.primary(ctx, id)
		if err != nil {
			return nil, err
		}
		if inSync(s) {
			fmt.Printf("  all replicas of shard 0 are equal after %.1f s\n", time.Since(start).Seconds())
			return w, nil
		}
		if time.Since(start) > patience {
			return nil, errors.New("the node did not catch up")
		}
		if err := sleep(ctx, 100*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

func inSync(s *vector.ShardStatus) bool {
	for _, r := range s.Replicas {
		if r.Lag > 0 || (r.State != "primary" && r.State != "follower") {
			return false
		}
	}
	return s.Primary != "" && len(s.Replicas) == 3
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func (d *demo) verify(ctx context.Context, w *writes) error {
	ids := make(chan string)
	lost := make(chan string, len(w.acked))
	var wg sync.WaitGroup
	for range verifiers {
		wg.Go(func() {
			for id := range ids {
				var it struct {
					Attributes dish.Attributes `json:"attributes"`
				}
				_, err := d.Call(ctx, http.MethodGet, "/api/v1/collections/"+collection+"/points/"+id+"?consistency=primary", nil, &it)
				if err != nil || it.Attributes.PricePaise != int64(w.acked[id]) {
					lost <- id
				}
			}
		})
	}
	for id := range w.acked {
		ids <- id
	}
	close(ids)
	wg.Wait()
	close(lost)
	fmt.Printf("  %d acknowledged writes read from the primaries, %d lost\n", len(w.acked), len(lost))
	if n := len(lost); n > 0 {
		return fmt.Errorf("%d acknowledged writes are missing, for example %s", n, <-lost)
	}
	return nil
}
