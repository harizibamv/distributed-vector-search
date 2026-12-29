package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"vectordb/internal/client"
	"vectordb/internal/config"
	"vectordb/internal/database"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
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
	cl := client.New(*url, key)
	if err := cl.CreateDishes(ctx, *name, e.Model(), *shards, *replicas); err != nil {
		return err
	}
	start := time.Now()
	if err := cl.LoadDishes(ctx, *name, e, dish.NewSynthetic(*seed, *count), *writers); err != nil {
		return err
	}
	fmt.Printf("stored %d dishes in %q in %v\n", *count, *name, time.Since(start).Round(time.Millisecond))
	if *create {
		fmt.Println("API key (shown once):", key)
	}
	return nil
}
