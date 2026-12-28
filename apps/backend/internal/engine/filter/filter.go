// Package filter evaluates conditions on attributes, either on one row or on a segment's column index.
// Both ways must agree, and TestIndexMatchesRowEvaluation checks that they do.
package filter

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"vectordb/internal/engine/schema"
)

// Limits on a client's filter.
const (
	MaxConditions = 32
	MaxDepth      = 5
	MaxInValues   = 256
	MaxRadius     = 1_000_000 // metres

	earthRadius = 6_371_008.8
)

// ErrFilter reports a filter the client must correct.
var ErrFilter = errors.New("invalid filter")

type op uint8

const (
	opIn op = iota
	opRange
	opGeo
	opAnd
	opOr
	opNot
)

// Expr is a parsed filter. A nil *Expr matches everything.
type Expr struct {
	op       op
	field    int
	values   []schema.Value // opIn
	lo, hi   schema.Value   // opRange, both inclusive
	lat, lon float64        // opGeo
	radius   float64
	children []*Expr
}

// Tenant returns the condition the server adds to every request.
func Tenant(tenant string) *Expr {
	return &Expr{op: opIn, field: 0, values: []schema.Value{schema.KeywordValue(tenant)}}
}

// And combines filters. Nil filters are ignored.
func And(list ...*Expr) *Expr {
	var c []*Expr
	for _, e := range list {
		if e != nil {
			c = append(c, e)
		}
	}
	switch len(c) {
	case 0:
		return nil
	case 1:
		return c[0]
	}
	return &Expr{op: opAnd, children: c}
}

// node is the JSON form. Exactly one of And, Or, Not and Field is set.
type node struct {
	And   []json.RawMessage `json:"and"`
	Or    []json.RawMessage `json:"or"`
	Not   json.RawMessage   `json:"not"`
	Field string            `json:"field"`

	Eq        json.RawMessage   `json:"eq"`
	In        []json.RawMessage `json:"in"`
	Lt        json.RawMessage   `json:"lt"`
	Lte       json.RawMessage   `json:"lte"`
	Gt        json.RawMessage   `json:"gt"`
	Gte       json.RawMessage   `json:"gte"`
	GeoRadius *struct {
		Lat     *float64 `json:"lat"`
		Lon     *float64 `json:"lon"`
		RadiusM float64  `json:"radius_m"`
	} `json:"geo_radius"`
}

type parser struct {
	schema     *schema.Schema
	conditions int
}

// Parse reads a filter such as
//
//	{"and": [{"field": "city", "eq": "Pune"}, {"field": "price_paise", "lt": 20000}]}
//
// Empty input and null match everything. The tenant field is refused with ErrTenant.
func Parse(s *schema.Schema, raw json.RawMessage) (*Expr, error) {
	if raw = bytes.TrimSpace(raw); len(raw) == 0 || string(raw) == "null" {
		return nil, nil //nolint:nilnil // nil is the filter that matches everything
	}
	return (&parser{schema: s}).parse(raw, 1)
}

// ErrTenant reports a client that tried to set the tenant condition itself.
var ErrTenant = errors.New("the tenant comes from the identity and cannot be filtered")

func (p *parser) parse(raw json.RawMessage, depth int) (*Expr, error) {
	if depth > MaxDepth {
		return nil, fmt.Errorf("%w: more than %d levels", ErrFilter, MaxDepth)
	}
	var n node
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&n); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFilter, "malformed condition")
	}
	set := 0
	for _, b := range []bool{n.And != nil, n.Or != nil, n.Not != nil, n.Field != ""} {
		if b {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("%w: use exactly one of and, or, not, field", ErrFilter)
	}
	if n.Field != "" {
		return p.leaf(&n)
	}
	e := &Expr{op: opAnd}
	list := n.And
	if n.Or != nil {
		e.op, list = opOr, n.Or
	} else if n.Not != nil {
		e.op, list = opNot, []json.RawMessage{n.Not}
	}
	if len(list) == 0 {
		return nil, fmt.Errorf("%w: empty list", ErrFilter)
	}
	for _, c := range list {
		child, err := p.parse(c, depth+1)
		if err != nil {
			return nil, err
		}
		e.children = append(e.children, child)
	}
	return e, nil
}

func (p *parser) leaf(n *node) (*Expr, error) {
	if n.Field == schema.TenantField || n.Field == "tenant_id" {
		return nil, ErrTenant
	}
	if p.conditions++; p.conditions > MaxConditions {
		return nil, fmt.Errorf("%w: more than %d conditions", ErrFilter, MaxConditions)
	}
	i := p.schema.Index(n.Field)
	if i < 0 {
		return nil, fmt.Errorf("%w: unknown field %q", ErrFilter, n.Field)
	}
	kind := p.schema.Fields[i].Kind
	ranged := n.Lt != nil || n.Lte != nil || n.Gt != nil || n.Gte != nil
	set := 0
	for _, b := range []bool{n.Eq != nil, n.In != nil, ranged, n.GeoRadius != nil} {
		if b {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("%w: field %q needs exactly one kind of condition", ErrFilter, n.Field)
	}
	wrong := fmt.Errorf("%w: field %q (%s) does not support this condition", ErrFilter, n.Field, kind)
	switch {
	case n.GeoRadius != nil:
		g := n.GeoRadius
		if kind != schema.Geo {
			return nil, wrong
		}
		if g.Lat == nil || g.Lon == nil || !schema.ValidPoint(*g.Lat, *g.Lon) || !(g.RadiusM > 0 && g.RadiusM <= MaxRadius) {
			return nil, fmt.Errorf("%w: geo_radius needs lat, lon and radius_m up to %d", ErrFilter, MaxRadius)
		}
		return &Expr{op: opGeo, field: i, lat: *g.Lat, lon: *g.Lon, radius: g.RadiusM}, nil
	case ranged:
		if kind != schema.Int && kind != schema.Float {
			return nil, wrong
		}
		return p.bounds(n, i, kind)
	}
	if kind == schema.Geo {
		return nil, wrong
	}
	list := n.In
	if n.Eq != nil {
		list = []json.RawMessage{n.Eq}
	}
	if len(list) == 0 || len(list) > MaxInValues {
		return nil, fmt.Errorf("%w: in needs 1 to %d values", ErrFilter, MaxInValues)
	}
	e := &Expr{op: opIn, field: i}
	for _, raw := range list {
		v, err := schema.ParseValue(kind, raw)
		if err != nil || v.Kind == schema.Null {
			return nil, fmt.Errorf("%w: field %q expects %s", ErrFilter, n.Field, kind)
		}
		e.values = append(e.values, v)
	}
	return e, nil
}

// bounds turns every range into one inclusive interval.
func (p *parser) bounds(n *node, field int, kind schema.Kind) (*Expr, error) {
	e := &Expr{op: opRange, field: field}
	e.lo, e.hi = schema.IntValue(math.MinInt64), schema.IntValue(math.MaxInt64)
	if kind == schema.Float {
		e.lo, e.hi = schema.FloatValue(math.Inf(-1)), schema.FloatValue(math.Inf(1))
	}
	empty := false
	for _, b := range []struct {
		raw           json.RawMessage
		upper, strict bool
	}{{n.Lt, true, true}, {n.Lte, true, false}, {n.Gt, false, true}, {n.Gte, false, false}} {
		if b.raw == nil {
			continue
		}
		v, err := schema.ParseValue(kind, b.raw)
		if err != nil || v.Kind == schema.Null {
			return nil, fmt.Errorf("%w: field %q expects %s", ErrFilter, n.Field, kind)
		}
		if b.strict {
			switch {
			case kind == schema.Float && b.upper:
				v.F = math.Nextafter(v.F, math.Inf(-1))
			case kind == schema.Float:
				v.F = math.Nextafter(v.F, math.Inf(1))
			case b.upper && v.I == math.MinInt64, !b.upper && v.I == math.MaxInt64:
				empty = true
			case b.upper:
				v.I--
			default:
				v.I++
			}
		}
		if b.upper {
			e.hi.I, e.hi.F = min(e.hi.I, v.I), min(e.hi.F, v.F)
		} else {
			e.lo.I, e.lo.F = max(e.lo.I, v.I), max(e.lo.F, v.F)
		}
	}
	if kind == schema.Int { // the unused half must not affect comparisons
		e.lo.F, e.hi.F = 0, 0
	} else {
		e.lo.I, e.hi.I = 0, 0
	}
	if empty {
		e.lo.I, e.hi.I = 1, 0
	}
	return e, nil
}

// Match evaluates the filter on one item. A missing value matches no condition.
func (e *Expr) Match(a *schema.Attrs) bool {
	return e.match(func(field int) schema.Value { return a.Values[field] })
}

func (e *Expr) match(value func(field int) schema.Value) bool {
	if e == nil {
		return true
	}
	switch e.op {
	case opAnd:
		for _, c := range e.children {
			if !c.match(value) {
				return false
			}
		}
		return true
	case opOr:
		for _, c := range e.children {
			if c.match(value) {
				return true
			}
		}
		return false
	case opNot:
		return !e.children[0].match(value)
	}
	v := value(e.field)
	if v.Kind == schema.Null {
		return false
	}
	switch e.op {
	case opIn:
		for _, w := range e.values {
			if v == w {
				return true
			}
		}
		return false
	case opRange:
		if v.Kind == schema.Int {
			return v.I >= e.lo.I && v.I <= e.hi.I
		}
		return v.F >= e.lo.F && v.F <= e.hi.F
	default: // opGeo
		return Distance(e.lat, e.lon, v.F, v.G) <= e.radius
	}
}

// Distance returns the great-circle distance in metres.
func Distance(lat1, lon1, lat2, lon2 float64) float64 {
	const rad = math.Pi / 180
	dLat, dLon := (lat2-lat1)*rad/2, (lon2-lon1)*rad/2
	h := math.Sin(dLat)*math.Sin(dLat) + math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon)*math.Sin(dLon)
	return 2 * earthRadius * math.Asin(math.Sqrt(min(h, 1)))
}
