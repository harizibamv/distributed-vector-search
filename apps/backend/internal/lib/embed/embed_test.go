package embed

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vectordb/internal/config"
	"vectordb/internal/engine/distance"
)

func TestFakeIsDeterministicAndGroupsSimilarText(t *testing.T) {
	f := Fake{Dim: 384}
	v, err := f.Embed(context.Background(), []string{"light spicy salad", "Spicy, LIGHT soup", "chocolate cake", "light spicy salad", ""})
	require.NoError(t, err)
	d := distance.Cosine.Func()
	require.Equal(t, v[0], v[3])
	require.Less(t, d(v[0], v[1]), d(v[0], v[2]))
	require.NoError(t, distance.Validate(v[4], 384))
}

func TestOllamaChecksDimensions(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/embed", r.URL.Path)
		_, _ = w.Write([]byte(`{"embeddings":[[0.1,0.2,0.3]]}`))
	}))
	defer s.Close()
	c := config.Embedding{Provider: "ollama", URL: s.URL, Model: "all-minilm", Version: "v2", Dim: 3, Timeout: time.Second}
	e, err := New(c)
	require.NoError(t, err)
	v, err := e.Embed(context.Background(), []string{"x"})
	require.NoError(t, err)
	require.Len(t, v[0], 3)
	c.Dim = 384
	e, err = New(c)
	require.NoError(t, err)
	_, err = e.Embed(context.Background(), []string{"x"})
	require.ErrorIs(t, err, distance.ErrDimension)
	s.Close()
	_, err = e.Embed(context.Background(), []string{"x"})
	require.ErrorIs(t, err, ErrUnavailable)
}
