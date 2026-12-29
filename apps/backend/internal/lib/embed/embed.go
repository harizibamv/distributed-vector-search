// Package embed turns text into vectors.
package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"unicode"

	"vectordb/internal/config"
	"vectordb/internal/engine/distance"
)

// Model identifies an embedding model. Vectors of different models must never be compared.
type Model struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Dim     int    `json:"dimensions"`
}

// ErrUnavailable means that the model could not be reached.
var ErrUnavailable = errors.New("embedding model unavailable")

// Embedder converts text.
type Embedder interface {
	Model() Model
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// New returns the configured embedder.
func New(c config.Embedding) (Embedder, error) {
	if c.Provider == "fake" {
		return Fake{Dim: c.Dim}, nil
	}
	if c.URL == "" || c.Model == "" || c.Version == "" {
		return nil, errors.New("embed: ollama needs embedding.url, model and version")
	}
	return &Ollama{url: strings.TrimSuffix(c.URL, "/"), model: Model{c.Model, c.Version, c.Dim}, client: &http.Client{Timeout: c.Timeout}}, nil
}

// Fake is a deterministic bag of words: texts that share words get similar vectors. It costs nothing and
// needs no network, but it knows nothing about meaning.
type Fake struct{ Dim int }

// Model implements Embedder.
func (f Fake) Model() Model { return Model{"fake-bag-of-words", "1", f.Dim} }

// Embed implements Embedder.
func (f Fake) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		v := make([]float32, f.Dim)
		words := strings.FieldsFunc(strings.ToLower(t), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
		if len(words) == 0 {
			words = []string{""}
		}
		for _, w := range words {
			h := fnv.New64a()
			_, _ = h.Write([]byte(w))
			rng := rand.New(rand.NewPCG(h.Sum64(), 1)) //nolint:gosec // must be repeatable
			for d := range v {
				v[d] += float32(rng.NormFloat64())
			}
		}
		if err := distance.Cosine.Prepare(v); err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// Ollama calls a local Ollama server.
type Ollama struct {
	url    string
	model  Model
	client *http.Client
}

// Model implements Embedder.
func (o *Ollama) Model() Model { return o.model }

const maxResponse = 64 << 20

// Embed implements Embedder. It checks the size of every vector, so a wrong model cannot fill an index.
func (o *Ollama) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	body, err := json.Marshal(map[string]any{"model": o.model.Name, "input": texts})
	if err != nil {
		return nil, fmt.Errorf("embed: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.url+"/api/embed", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("embed: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := o.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: status %d", ErrUnavailable, res.StatusCode)
	}
	var out struct {
		Embeddings [][]float32 `json:"embeddings"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxResponse)).Decode(&out); err != nil {
		return nil, fmt.Errorf("%w: bad response", ErrUnavailable)
	}
	if len(out.Embeddings) != len(texts) {
		return nil, fmt.Errorf("%w: %d vectors for %d texts", ErrUnavailable, len(out.Embeddings), len(texts))
	}
	for _, v := range out.Embeddings {
		if err := distance.Validate(v, o.model.Dim); err != nil {
			return nil, fmt.Errorf("embed: model %s: %w", o.model.Name, err)
		}
	}
	return out.Embeddings, nil
}
