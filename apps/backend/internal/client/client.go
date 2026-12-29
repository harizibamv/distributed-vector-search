// Package client is a small client of the public API. The seed command, the demo and the load generator use it.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"vectordb/internal/lib/dish"
	"vectordb/internal/lib/embed"
	"vectordb/internal/model"
	"vectordb/internal/vector"
)

// Client sends requests with one API key.
type Client struct {
	url, key string
	http     *http.Client
}

const (
	timeout  = 30 * time.Second
	maxConns = 256
)

// New returns a client for the API at url.
func New(url, key string) *Client {
	t := &http.Transport{MaxIdleConns: maxConns, MaxIdleConnsPerHost: maxConns, IdleConnTimeout: time.Minute}
	return &Client{url: strings.TrimSuffix(url, "/"), key: key, http: &http.Client{Timeout: timeout, Transport: t}}
}

// ErrTemporary means that the server is busy, starting or unreachable, or did not confirm a write in time.
var ErrTemporary = errors.New("try again")

// Call sends JSON, and tries again while the server is busy or starting.
func (c *Client) Call(ctx context.Context, method, path string, in, out any) (int, error) {
	for {
		status, err := c.Once(ctx, method, path, in, out)
		if !errors.Is(err, ErrTemporary) {
			return status, err
		}
		select {
		case <-ctx.Done():
			return status, errors.Join(ctx.Err(), err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Once sends JSON one time.
func (c *Client) Once(ctx context.Context, method, path string, in, out any) (int, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.key)
	res, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %w", ErrTemporary, err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return res.StatusCode, fmt.Errorf("%w: %w", ErrTemporary, err)
	}
	switch {
	case res.StatusCode == http.StatusTooManyRequests || res.StatusCode >= http.StatusInternalServerError:
		return res.StatusCode, fmt.Errorf("%w: %s: %s", ErrTemporary, res.Status, b)
	case res.StatusCode >= http.StatusBadRequest:
		return res.StatusCode, fmt.Errorf("%s: %s", res.Status, b)
	case out == nil:
		return res.StatusCode, nil
	}
	return res.StatusCode, json.Unmarshal(b, out)
}

// CreateDishes makes a dish collection and waits until it is ready. An existing one is kept.
func (c *Client) CreateDishes(ctx context.Context, name string, m embed.Model, shards, replicas int) error {
	return c.Create(ctx, map[string]any{
		"name": name, "dimensions": m.Dim, "metric": "cosine", "model": model.EmbeddingModel{Name: m.Name, Version: m.Version},
		"fields": dish.Fields, "shards": shards, "replicas": replicas,
	})
}

// Create makes a collection and waits until it is ready. An existing one is kept.
func (c *Client) Create(ctx context.Context, collection map[string]any) error {
	var a model.Accepted
	status, err := c.Call(ctx, http.MethodPost, "/api/v1/collections", collection, &a)
	if status == http.StatusConflict {
		return nil // it exists
	}
	if err != nil {
		return err
	}
	for {
		var op model.Operation
		if _, err := c.Call(ctx, http.MethodGet, "/api/v1/operations/"+a.OperationID.String(), nil, &op); err != nil {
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

// LoadDishes embeds and stores the catalogue. Batches can be repeated, because every dish has a fixed ID.
func (c *Client) LoadDishes(ctx context.Context, name string, e embed.Embedder, src dish.CatalogueSource, writers int) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	batches := make(chan []dish.Dish)
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for b := range batches {
				if err := c.storeDishes(ctx, name, e, b); err != nil {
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

func (c *Client) storeDishes(ctx context.Context, name string, e embed.Embedder, dishes []dish.Dish) error {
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
	return c.Upsert(ctx, name, model.EmbeddingModel{Name: m.Name, Version: m.Version}, points)
}

// Upsert stores items and sends them again until each one is confirmed.
func (c *Client) Upsert(ctx context.Context, name string, m model.EmbeddingModel, points []model.Point) error {
	body := map[string]any{"model": m, "points": points}
	var last model.ItemStatus
	for range maxAttempts {
		var res model.WriteResponse
		if _, err := c.Call(ctx, http.MethodPost, "/api/v1/collections/"+name+"/points", body, &res); err != nil {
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
	return fmt.Errorf("item %s was not stored: %s", last.ID, last.Error)
}

// Recall returns the share of got that is as near as the true nearest items want. It compares distances, not IDs,
// because items at equal distances are equally right.
func Recall(want, got []vector.Hit) float64 {
	if len(want) == 0 {
		return 1
	}
	const tolerance = 1e-6
	limit, right := want[len(want)-1].Distance+tolerance, 0
	for _, h := range got[:min(len(got), len(want))] {
		if h.Distance <= limit {
			right++
		}
	}
	return float64(right) / float64(len(want))
}
