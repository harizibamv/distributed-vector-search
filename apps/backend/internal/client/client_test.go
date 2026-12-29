package client

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/model"
	"vectordb/internal/vector"
)

func TestUpsertRepeatsUntilEveryItemIsConfirmed(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		item := model.ItemStatus{ID: "1", Status: "ok"}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case 2:
			item.Status = "unknown"
		}
		_ = json.NewEncoder(w).Encode(model.WriteResponse{Items: []model.ItemStatus{item}})
	}))
	defer s.Close()
	require.NoError(t, New(s.URL, "key").Upsert(t.Context(), "c", model.EmbeddingModel{}, []model.Point{{ID: "1"}}))
	require.Equal(t, int32(3), calls.Load())
	require.Error(t, New(s.URL, "wrong").Upsert(t.Context(), "c", model.EmbeddingModel{}, nil))
}

func TestRecall(t *testing.T) {
	want := []vector.Hit{{ID: "a", Distance: 0}, {ID: "b", Distance: 1}}
	require.InDelta(t, 1, Recall(want, want), 0)
	require.InDelta(t, 1, Recall(want, []vector.Hit{{ID: "a"}, {ID: "c", Distance: 1}}), 0, "equally near")
	require.InDelta(t, 0.5, Recall(want, []vector.Hit{{ID: "a"}, {ID: "d", Distance: 2}}), 0)
	require.InDelta(t, 0.5, Recall(want, want[:1]), 0, "missing results count")
}
