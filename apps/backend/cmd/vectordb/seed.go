package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"vectordb/internal/config"
	"vectordb/internal/database"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
	"vectordb/internal/model"
	"vectordb/internal/repository"
)

func runTenant(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("tenant", flag.ContinueOnError)
	name := f.String("name", "Demo", "name of the tenant")
	org := f.String("org", "org_demo", "organisation in the identity provider; an existing one gets another key")
	scopes := f.String("scopes", auth.ScopeAdmin, "scopes of the API key, separated by commas")
	vectors := f.Int64("max-vectors", 2_000_000, "quota")
	rate := f.Int("rate", 1000, "requests per second")
	out := f.String("out", "", "write the key to this file instead of printing it")
	if err := f.Parse(args); err != nil {
		return err
	}
	c, err := config.Load(nil)
	if err != nil {
		return err
	}
	key, err := createTenant(ctx, c, &repository.Tenant{Name: *name, Org: *org, MaxVectors: *vectors, Rate: *rate, Scopes: list(*scopes)})
	if err != nil {
		return err
	}
	if *out != "" {
		return os.WriteFile(*out, []byte(key), 0o600)
	}
	fmt.Println(key) // shown once; only its hash is stored
	return nil
}

func createTenant(ctx context.Context, c *config.Config, t *repository.Tenant) (string, error) {
	db, err := database.New(ctx, c.Database)
	if err != nil {
		return "", err
	}
	defer db.Close()
	key, prefix, hash := auth.NewAPIKey()
	t.ID, t.KeyID, t.KeyPrefix, t.KeyHash = uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), prefix, hash
	return key, repository.NewJobs(db).CreateTenant(ctx, t)
}

type client struct {
	url, key string
	http     *http.Client
}

var errRetry = errors.New("try again")

// call sends JSON, and tries again while the server is busy or starting.
func (c *client) call(ctx context.Context, method, path string, in, out any) (int, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	for {
		status, err := c.once(ctx, method, path, body, out)
		if !errors.Is(err, errRetry) {
			return status, err
		}
		select {
		case <-ctx.Done():
			return status, errors.Join(ctx.Err(), err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (c *client) once(ctx context.Context, method, path string, body []byte, out any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.key)
	res, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", errRetry, err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return res.StatusCode, fmt.Errorf("%w: %w", errRetry, err)
	}
	switch {
	case res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= http.StatusInternalServerError:
		return res.StatusCode, fmt.Errorf("%w: %s: %s", errRetry, res.Status, b)
	case res.StatusCode >= http.StatusBadRequest:
		return res.StatusCode, fmt.Errorf("%s: %s", res.Status, b)
	case out == nil:
		return res.StatusCode, nil
	}
	return res.StatusCode, json.Unmarshal(b, out)
}

func runSeed(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("seed", flag.ContinueOnError)
	url := f.String("api", "http://localhost:19200", "address of the API")
	keyFile := f.String("key-file", "", "file with the API key; VECTORDB_KEY is used otherwise")
	create := f.Bool("create-tenant", false, "create the demo tenant first and print its new key; needs access to the database")
	name := f.String("collection", "dishes", "collection to fill")
	count := f.Int("count", 20_000, "number of dishes")
	shards := f.Int("shards", 4, "shards of a new collection")
	replicas := f.Int("replicas", 3, "copies of each shard")
	writers := f.Int("writers", 4, "batches sent at the same time")
	seed := f.Uint64("seed", 1, "the same seed gives the same dishes")
	if err := f.Parse(args); err != nil {
		return err
	}
	key := os.Getenv("VECTORDB_KEY")
	if *keyFile != "" {
		b, err := os.ReadFile(*keyFile)
		if err != nil {
			return err
		}
		key = strings.TrimSpace(string(b))
	}
	c, err := config.Load(nil)
	if err != nil {
		return err
	}
	if *create {
		t := &repository.Tenant{Name: "Demo", Org: "org_demo", MaxVectors: 2_000_000, Rate: 1000, Scopes: []string{auth.ScopeAdmin, auth.ScopeOperator}}
		if key, err = createTenant(ctx, c, t); err != nil {
			return err
		}
	}
	if key == "" {
		return errors.New("an API key is needed: use -create-tenant, -key-file or VECTORDB_KEY")
	}
	e, err := embed.New(c.Embedding)
	if err != nil {
		return err
	}
	cl := &client{url: strings.TrimSuffix(*url, "/"), key: key, http: &http.Client{Timeout: 30 * time.Second}}
	if err := createDishes(ctx, cl, *name, e.Model(), *shards, *replicas); err != nil {
		return err
	}
	start := time.Now()
	if err := load(ctx, cl, *name, e, dish.NewSynthetic(*seed, *count), *writers); err != nil {
		return err
	}
	fmt.Printf("stored %d dishes in %q in %v\n", *count, *name, time.Since(start).Round(time.Millisecond))
	if *create {
		fmt.Println("API key (shown once):", key)
	}
	return nil
}

func createDishes(ctx context.Context, cl *client, name string, m embed.Model, shards, replicas int) error {
	var a model.Accepted
	status, err := cl.call(ctx, http.MethodPost, "/api/v1/collections", map[string]any{
		"name": name, "dimensions": m.Dim, "metric": "cosine", "model": model.EmbeddingModel{Name: m.Name, Version: m.Version},
		"fields": dish.Fields, "shards": shards, "replicas": replicas,
	}, &a)
	if status == http.StatusConflict {
		return nil // it exists
	}
	if err != nil {
		return err
	}
	for {
		var op model.Operation
		if _, err := cl.call(ctx, http.MethodGet, "/api/v1/operations/"+a.OperationID.String(), nil, &op); err != nil {
			return err
		}
		switch op.State {
		case "succeeded":
			return nil
		case "failed":
			return fmt.Errorf("the collection could not be created: %s", op.Error)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

const (
	batchSize   = 200
	maxAttempts = 50
)

// load embeds and stores the catalogue. Batches can be repeated, because every dish has a fixed ID.
func load(ctx context.Context, cl *client, name string, e embed.Embedder, src dish.CatalogueSource, writers int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	batches := make(chan []dish.Dish)
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for b := range batches {
				if err := store(ctx, cl, name, e, b); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	err := func() error {
		defer close(batches)
		for {
			b, err := src.Next(ctx, batchSize)
			if err != nil || len(b) == 0 {
				return err
			}
			select {
			case batches <- b:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}()
	wg.Wait()
	return errors.Join(context.Cause(ctx), err)
}

func store(ctx context.Context, cl *client, name string, e embed.Embedder, dishes []dish.Dish) error {
	texts := make([]string, len(dishes))
	for i, d := range dishes {
		texts[i] = d.Text
	}
	vectors, err := e.Embed(ctx, texts)
	if err != nil {
		return err
	}
	points := make([]model.Point, len(dishes))
	for i, d := range dishes {
		attrs, err := d.Attributes.JSON()
		if err != nil {
			return err
		}
		points[i] = model.Point{ID: d.ID, Vector: vectors[i], Attributes: attrs}
	}
	m := e.Model()
	body := map[string]any{"model": model.EmbeddingModel{Name: m.Name, Version: m.Version}, "points": points}
	var last model.ItemStatus
	for range maxAttempts {
		var res model.WriteResponse
		if _, err := cl.call(ctx, http.MethodPost, "/api/v1/collections/"+name+"/points", body, &res); err != nil {
			return err
		}
		last = model.ItemStatus{}
		for _, it := range res.Items {
			if it.Status != "ok" {
				last = it
			}
		}
		if last.ID == "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("dish %s was not stored: %s", last.ID, last.Error)
}
