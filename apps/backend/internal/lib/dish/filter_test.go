package dish

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/filter"
	"vectordb/internal/engine/schema"
	"vectordb/internal/model"
)

func dishSchema(t *testing.T) *schema.Schema {
	t.Helper()
	var fields []schema.Field
	for _, f := range Fields {
		k, err := schema.ParseKind(f.Type)
		require.NoError(t, err)
		fields = append(fields, schema.Field{Name: f.Name, Kind: k})
	}
	s, err := schema.New(fields)
	require.NoError(t, err)
	return s
}

func TestOpenNow(t *testing.T) {
	s := dishSchema(t)
	at := func(h, m int) time.Time { return time.Date(2026, 1, 2, h, m, 0, 0, time.UTC) }
	open := func(attrs string, now time.Time, r model.DishSearch) bool {
		raw, err := Filter(&r, now)
		require.NoError(t, err)
		e, err := filter.Parse(s, raw)
		require.NoError(t, err)
		a, err := s.ParseAttrs("t", []byte(attrs))
		require.NoError(t, err)
		return e.Match(a)
	}
	day := `{"accepting_orders":true,"opens_min":660,"closes_min":1380}`    // 11:00 to 23:00
	night := `{"accepting_orders":true,"opens_min":1080,"closes_min":1560}` // 18:00 to 02:00
	for _, c := range []struct {
		attrs string
		now   time.Time
		want  bool
	}{
		{day, at(10, 59), false}, {day, at(11, 0), true}, {day, at(22, 59), true}, {day, at(23, 0), false}, {day, at(1, 0), false},
		{night, at(17, 59), false}, {night, at(18, 0), true}, {night, at(23, 59), true}, {night, at(0, 0), true}, {night, at(1, 59), true}, {night, at(2, 0), false},
		{`{"accepting_orders":false,"opens_min":0,"closes_min":1440}`, at(12, 0), false},
	} {
		require.Equal(t, c.want, open(c.attrs, c.now, model.DishSearch{}), "%s at %s", c.attrs, c.now)
	}
}

func TestAllConditions(t *testing.T) {
	r := &model.DishSearch{City: "Pune", Diet: []string{"veg"}, MaxPrice: 20000, MinRating: 4, Near: &model.Near{Lat: 18.5, Lon: 73.8, RadiusM: 5000}}
	raw, err := Filter(r, time.Now())
	require.NoError(t, err)
	_, err = filter.Parse(dishSchema(t), raw)
	require.NoError(t, err)
	raw, err = Filter(&model.DishSearch{IncludeClosed: true}, time.Now())
	require.NoError(t, err)
	require.Nil(t, raw)
}
