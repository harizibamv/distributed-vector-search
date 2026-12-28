package filter

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"vectordb/internal/engine/bin"
	"vectordb/internal/engine/schema"
)

func dishSchema(t testing.TB) *schema.Schema {
	s, err := schema.New([]schema.Field{
		{Name: "city", Kind: schema.Keyword}, {Name: "price", Kind: schema.Int},
		{Name: "rating", Kind: schema.Float}, {Name: "open", Kind: schema.Bool}, {Name: "loc", Kind: schema.Geo},
	})
	require.NoError(t, err)
	return s
}

func randomRows(rng *rand.Rand, s *schema.Schema, n int) []*schema.Attrs {
	rows := make([]*schema.Attrs, n)
	for i := range rows {
		a := &schema.Attrs{Values: make([]schema.Value, len(s.Fields))}
		a.Values[0] = schema.KeywordValue("t1")
		vals := []schema.Value{
			schema.KeywordValue(fmt.Sprintf("c%d", rng.IntN(5))), schema.IntValue(int64(rng.IntN(20))),
			schema.FloatValue(float64(rng.IntN(10)) / 2), schema.BoolValue(rng.IntN(2) == 0),
			schema.GeoValue(18+rng.Float64(), 73+rng.Float64()),
		}
		for j, v := range vals {
			if rng.IntN(8) != 0 { // some values are missing
				a.Values[j+1] = v
			}
		}
		if i%3 == 0 {
			a.Payload = fmt.Appendf(nil, `{"name":"dish %d"}`, i)
		}
		rows[i] = a
	}
	return rows
}

func randomFilter(rng *rand.Rand, depth int) string {
	if depth < 3 && rng.IntN(2) == 0 {
		switch rng.IntN(3) {
		case 0:
			return fmt.Sprintf(`{"not":%s}`, randomFilter(rng, depth+1))
		case 1:
			return fmt.Sprintf(`{"or":[%s,%s]}`, randomFilter(rng, depth+1), randomFilter(rng, depth+1))
		default:
			return fmt.Sprintf(`{"and":[%s,%s]}`, randomFilter(rng, depth+1), randomFilter(rng, depth+1))
		}
	}
	switch rng.IntN(8) {
	case 0:
		return fmt.Sprintf(`{"field":"city","eq":"c%d"}`, rng.IntN(7))
	case 1:
		return `{"field":"city","in":["c1","c3","zz"]}`
	case 2:
		return fmt.Sprintf(`{"field":"price","gte":%d,"lt":%d}`, rng.IntN(20), rng.IntN(20))
	case 3:
		return fmt.Sprintf(`{"field":"price","in":[%d,%d]}`, rng.IntN(20), rng.IntN(20))
	case 4:
		return fmt.Sprintf(`{"field":"rating","gt":%g}`, float64(rng.IntN(10))/2)
	case 5:
		return fmt.Sprintf(`{"field":"rating","lte":%g}`, float64(rng.IntN(10))/2)
	case 6:
		return fmt.Sprintf(`{"field":"open","eq":%t}`, rng.IntN(2) == 0)
	default:
		return fmt.Sprintf(`{"field":"loc","geo_radius":{"lat":18.5,"lon":73.5,"radius_m":%d}}`, 100+rng.IntN(60000))
	}
}

func TestIndexMatchesRowEvaluation(t *testing.T) {
	s := dishSchema(t)
	rng := rand.New(rand.NewPCG(11, 12))
	for _, n := range []int{0, 1, 63, 64, 65, 1000} {
		rows := randomRows(rng, s, n)
		built := BuildColumns(s, len(rows), Rows(rows))
		cols, err := DecodeColumns(s, built.Encode())
		require.NoError(t, err)
		for i, a := range rows {
			require.Equal(t, a, cols.Attrs(uint32(i)))
		}
		for range 300 {
			raw := randomFilter(rng, 0)
			e, err := Parse(s, json.RawMessage(raw))
			require.NoError(t, err, raw)
			got := cols.Eval(e)
			for i, a := range rows {
				require.Equal(t, e.Match(a), got.Contains(uint32(i)), "row %d, filter %s", i, raw)
				require.Equal(t, e.Match(a), cols.Match(e, uint32(i)))
			}
			require.LessOrEqual(t, int(got.GetCardinality()), n)
			est := cols.Estimate(e)
			require.GreaterOrEqual(t, est, -1e-9)
			require.LessOrEqual(t, est, 1.0)
		}
	}
}

func TestEstimateIsExactForOneCondition(t *testing.T) {
	s := dishSchema(t)
	cols := BuildColumns(s, 2000, Rows(randomRows(rand.New(rand.NewPCG(1, 1)), s, 2000)))
	for _, raw := range []string{`{"field":"city","eq":"c1"}`, `{"field":"price","lt":5}`, `{"field":"open","eq":true}`} {
		e, err := Parse(s, json.RawMessage(raw))
		require.NoError(t, err)
		require.InDelta(t, float64(cols.Eval(e).GetCardinality())/2000, cols.Estimate(e), 1e-9)
	}
}

func TestParseRejectsBadFilters(t *testing.T) {
	s := dishSchema(t)
	deep := strings.Repeat(`{"not":`, 5) + `{"field":"open","eq":true}` + strings.Repeat(`}`, 5)
	many := `{"or":[` + strings.Repeat(`{"field":"open","eq":true},`, 32) + `{"field":"open","eq":true}]}`
	for _, raw := range []string{
		`[]`, `{}`, `{"and":[]}`, `{"field":"nope","eq":1}`, `{"field":"city","lt":"a"}`, `{"field":"price","eq":"x"}`,
		`{"field":"price","eq":1.5}`, `{"field":"price","eq":null}`, `{"field":"price","eq":1,"lt":3}`, `{"field":"price","unknown":1}`,
		`{"field":"loc","eq":1}`, `{"field":"loc","geo_radius":{"lat":99,"lon":0,"radius_m":5}}`,
		`{"field":"loc","geo_radius":{"lat":9,"lon":0,"radius_m":-5}}`, `{"field":"open","eq":true,"and":[]}`, deep, many,
	} {
		_, err := Parse(s, json.RawMessage(raw))
		require.ErrorIs(t, err, ErrFilter, raw)
	}
	e, err := Parse(s, nil)
	require.NoError(t, err)
	require.Nil(t, e)
}

func TestR7_FilterCannotNameTheTenant(t *testing.T) {
	s := dishSchema(t)
	for _, raw := range []string{
		`{"field":"_tenant","eq":"other"}`, `{"field":"tenant_id","eq":"other"}`,
		`{"or":[{"field":"open","eq":true},{"not":{"field":"_tenant","eq":"mine"}}]}`,
	} {
		_, err := Parse(s, json.RawMessage(raw))
		require.ErrorIs(t, err, ErrTenant, raw)
	}
	_, err := s.ParseAttrs("mine", json.RawMessage(`{"_tenant":"other"}`))
	require.ErrorIs(t, err, schema.ErrValue)
	// A patch built by hand cannot change the owner either.
	a, err := s.ParseAttrs("mine", nil)
	require.NoError(t, err)
	p := &schema.Patch{Fields: []schema.FieldValue{{Field: 0, Value: schema.KeywordValue("other")}}}
	require.Equal(t, "mine", a.Apply(p).Tenant())
}

func TestPatchMergesFieldsAndPayload(t *testing.T) {
	s := dishSchema(t)
	a, err := s.ParseAttrs("t", json.RawMessage(`{"city":"c1","price":5,"name":"dosa","tags":["a"]}`))
	require.NoError(t, err)
	p, err := s.ParsePatch(json.RawMessage(`{"price":7,"city":null,"name":"idli","tags":null}`))
	require.NoError(t, err)
	r := bin.NewReader(schema.AppendPatch(nil, p))
	p2, err := s.ReadPatch(r)
	require.NoError(t, err)
	require.NoError(t, r.Done())
	require.JSONEq(t, `{"price":7,"name":"idli"}`, string(s.JSON(a.Apply(p2))))
	require.JSONEq(t, `{"city":"c1","price":5,"name":"dosa","tags":["a"]}`, string(s.JSON(a)), "the original is unchanged")
}

func FuzzParse(f *testing.F) {
	s := dishSchema(f)
	f.Add(`{"and":[{"field":"city","eq":"c1"},{"field":"price","lt":5}]}`)
	f.Add(`{"field":"loc","geo_radius":{"lat":1,"lon":1,"radius_m":10}}`)
	rows := randomRows(rand.New(rand.NewPCG(1, 2)), s, 70)
	cols := BuildColumns(s, len(rows), Rows(rows))
	f.Fuzz(func(t *testing.T, raw string) {
		e, err := Parse(s, json.RawMessage(raw))
		if err != nil {
			return
		}
		got := cols.Eval(e)
		for i, a := range rows {
			if e.Match(a) != got.Contains(uint32(i)) {
				t.Fatalf("row %d disagrees for %s", i, raw)
			}
		}
	})
}

func FuzzDecodeColumns(f *testing.F) {
	s := dishSchema(f)
	f.Add(BuildColumns(s, 20, Rows(randomRows(rand.New(rand.NewPCG(1, 2)), s, 20))).Encode())
	f.Fuzz(func(_ *testing.T, b []byte) {
		if c, err := DecodeColumns(s, b); err == nil {
			for i := range c.Len() {
				c.Attrs(uint32(i))
			}
		}
	})
}
