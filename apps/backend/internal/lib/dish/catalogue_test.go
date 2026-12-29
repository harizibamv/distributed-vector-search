package dish

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/model"
)

func TestSyntheticCatalogue(t *testing.T) {
	read := func(seed uint64, batch int) []Dish {
		var all []Dish
		for s := NewSynthetic(seed, 1000); ; {
			b, err := s.Next(t.Context(), batch)
			require.NoError(t, err)
			if len(b) == 0 {
				return all
			}
			all = append(all, b...)
		}
	}
	a := read(1, 7)
	require.Len(t, a, 1000)
	require.Equal(t, a, read(1, 300), "the same seed gives the same dishes")
	require.NotEqual(t, a, read(2, 300))

	c := model.CreateCollection{Name: "dishes", Dimensions: 8, Metric: "cosine", Fields: Fields, Model: model.EmbeddingModel{Name: "m", Version: "1"}}
	require.NoError(t, c.Validate())
	stored := model.Collection{Dimensions: 8, Metric: "cosine", Fields: Fields}
	def, err := stored.Definition()
	require.NoError(t, err)
	o, err := def.ShardOptions()
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, d := range a {
		require.False(t, seen[d.ID])
		seen[d.ID] = true
		b, err := d.Attributes.JSON()
		require.NoError(t, err)
		_, err = o.Schema.ParseAttrs("tenant", b)
		require.NoError(t, err, string(b))
		require.Greater(t, d.Attributes.ClosesMin, d.Attributes.OpensMin)
	}
}
