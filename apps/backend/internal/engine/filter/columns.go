package filter

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/RoaringBitmap/roaring/v2"

	"vectordb/internal/engine/bin"
	"vectordb/internal/engine/schema"
)

// Columns stores the attributes of a segment's rows by column, with an index for each column. The
// columns are durable. The indexes are derived, and are rebuilt whenever the columns are loaded.
type Columns struct {
	schema     *schema.Schema
	n          int
	cols       []column
	payloadEnd []uint64
	payload    []byte
}

type column struct {
	kind  schema.Kind
	valid []uint64 // one bit per row

	// Keyword and Bool: each row holds a position in dict.
	dict  []string
	codes []uint32
	// Int, Float, and Geo (latitude in floats, longitude in lons).
	ints   []int64
	floats []float64
	lons   []float64

	postings []*roaring.Bitmap // derived: rows per dictionary entry
	order    []uint32          // derived: valid rows sorted by value
	lonSpan  float64           // derived: used only for estimates
}

func bit(words []uint64, i int) bool { return words[i/64]&(1<<(i%64)) != 0 }

// Source supplies the rows of a new set of columns, so that they need not all be in memory.
type Source interface {
	Value(row, field int) schema.Value
	Payload(row int) []byte
}

// Rows is a Source over attributes held in memory.
type Rows []*schema.Attrs

// Value returns one attribute.
func (r Rows) Value(row, field int) schema.Value { return r[row].Values[field] }

// Payload returns a row's undeclared attributes.
func (r Rows) Payload(row int) []byte { return r[row].Payload }

// BuildColumns copies and indexes n rows.
func BuildColumns(s *schema.Schema, n int, src Source) *Columns {
	c := &Columns{schema: s, n: n, cols: make([]column, len(s.Fields)), payloadEnd: make([]uint64, n)}
	for i := range n {
		c.payload = append(c.payload, src.Payload(i)...)
		c.payloadEnd[i] = uint64(len(c.payload))
	}
	for f := range c.cols {
		col := &c.cols[f]
		col.kind = s.Fields[f].Kind
		col.valid = make([]uint64, (n+63)/64)
		col.alloc(n)
		codes := map[string]uint32{}
		for i := range n {
			v := src.Value(i, f)
			if v.Kind == schema.Null {
				continue
			}
			col.valid[i/64] |= 1 << (i % 64)
			switch col.kind {
			case schema.Keyword, schema.Bool:
				key := v.S
				if col.kind == schema.Bool {
					key = boolKey(v.I)
				}
				code, ok := codes[key]
				if !ok {
					code = uint32(len(col.dict))
					codes[key] = code
					col.dict = append(col.dict, key)
				}
				col.codes[i] = code
			case schema.Int:
				col.ints[i] = v.I
			case schema.Float:
				col.floats[i] = v.F
			case schema.Geo:
				col.floats[i], col.lons[i] = v.F, v.G
			case schema.Null:
			}
		}
		col.index(n)
	}
	return c
}

func boolKey(i int64) string {
	if i == 1 {
		return "true"
	}
	return "false"
}

func (c *column) alloc(n int) {
	switch c.kind {
	case schema.Keyword, schema.Bool:
		c.codes = make([]uint32, n)
	case schema.Int:
		c.ints = make([]int64, n)
	case schema.Geo:
		c.floats, c.lons = make([]float64, n), make([]float64, n)
	case schema.Float:
		c.floats = make([]float64, n)
	case schema.Null:
	}
}

func (c *column) index(n int) {
	if c.codes != nil {
		lists := make([][]uint32, len(c.dict))
		for i, code := range c.codes {
			if bit(c.valid, i) {
				lists[code] = append(lists[code], uint32(i))
			}
		}
		c.postings = make([]*roaring.Bitmap, len(c.dict))
		for i, l := range lists {
			c.postings[i] = roaring.BitmapOf(l...)
			c.postings[i].RunOptimize()
		}
		return
	}
	for i := range n {
		if bit(c.valid, i) {
			c.order = append(c.order, uint32(i))
		}
	}
	if c.kind == schema.Int {
		slices.SortFunc(c.order, func(a, b uint32) int { return cmp.Compare(c.ints[a], c.ints[b]) })
		return
	}
	slices.SortFunc(c.order, func(a, b uint32) int { return cmp.Compare(c.floats[a], c.floats[b]) })
	if c.kind == schema.Geo && len(c.order) > 0 {
		lo, hi := math.Inf(1), math.Inf(-1)
		for _, r := range c.order {
			lo, hi = min(lo, c.lons[r]), max(hi, c.lons[r])
		}
		c.lonSpan = hi - lo
	}
}

// Len returns the number of rows.
func (c *Columns) Len() int { return c.n }

// Attrs rebuilds the attributes of one row.
func (c *Columns) Attrs(row uint32) *schema.Attrs {
	a := &schema.Attrs{Values: make([]schema.Value, len(c.cols))}
	i := int(row)
	for f := range c.cols {
		a.Values[f] = c.Value(i, f)
	}
	a.Payload = c.Payload(i)
	return a
}

// Payload returns a row's undeclared attributes.
func (c *Columns) Payload(row int) []byte {
	start := uint64(0)
	if row > 0 {
		start = c.payloadEnd[row-1]
	}
	if end := c.payloadEnd[row]; end > start {
		return c.payload[start:end:end]
	}
	return nil
}

// Value returns one attribute.
func (c *Columns) Value(row, field int) schema.Value {
	col := &c.cols[field]
	if !bit(col.valid, row) {
		return schema.Value{}
	}
	switch col.kind {
	case schema.Keyword:
		return schema.KeywordValue(col.dict[col.codes[row]])
	case schema.Bool:
		return schema.BoolValue(col.dict[col.codes[row]] == "true")
	case schema.Int:
		return schema.IntValue(col.ints[row])
	case schema.Float:
		return schema.FloatValue(col.floats[row])
	case schema.Geo:
		return schema.GeoValue(col.floats[row], col.lons[row])
	case schema.Null:
	}
	return schema.Value{}
}

// Match evaluates the filter on one row without rebuilding its attributes.
func (c *Columns) Match(e *Expr, row uint32) bool {
	return e.match(func(field int) schema.Value { return c.Value(int(row), field) })
}

// span returns the part of order whose values are inside [lo, hi].
func (c *column) span(lo, hi schema.Value) []uint32 {
	var from, to int
	if c.kind == schema.Int {
		from = sort.Search(len(c.order), func(i int) bool { return c.ints[c.order[i]] >= lo.I })
		to = sort.Search(len(c.order), func(i int) bool { return c.ints[c.order[i]] > hi.I })
	} else {
		from = sort.Search(len(c.order), func(i int) bool { return c.floats[c.order[i]] >= lo.F })
		to = sort.Search(len(c.order), func(i int) bool { return c.floats[c.order[i]] > hi.F })
	}
	if to < from { // an empty interval
		return nil
	}
	return c.order[from:to]
}

func (c *column) posting(v schema.Value) *roaring.Bitmap {
	key := v.S
	if v.Kind == schema.Bool {
		key = boolKey(v.I)
	}
	if i := slices.Index(c.dict, key); i >= 0 {
		return c.postings[i]
	}
	return nil
}

// latBand returns the latitudes a circle can touch.
func (e *Expr) latBand() (lo, hi schema.Value) {
	d := e.radius / earthRadius * 180 / math.Pi * 1.000001 // a margin for rounding; rows are checked exactly
	return schema.FloatValue(e.lat - d), schema.FloatValue(e.lat + d)
}

// Estimate returns the expected fraction of rows that match, without visiting them. It treats
// conditions as independent.
func (c *Columns) Estimate(e *Expr) float64 {
	if e == nil || c.n == 0 {
		return 1
	}
	n := float64(c.n)
	switch e.op {
	case opAnd:
		p := 1.0
		for _, ch := range e.children {
			p *= c.Estimate(ch)
		}
		return p
	case opOr:
		p := 1.0
		for _, ch := range e.children {
			p *= 1 - c.Estimate(ch)
		}
		return 1 - p
	case opNot:
		return 1 - c.Estimate(e.children[0])
	case opRange:
		return float64(len(c.cols[e.field].span(e.lo, e.hi))) / n
	case opGeo:
		col := &c.cols[e.field]
		p := float64(len(col.span(e.latBand()))) / n
		width := 2 * e.radius / (earthRadius * math.Max(math.Cos(e.lat*math.Pi/180), 0.01)) * 180 / math.Pi
		if col.lonSpan > width {
			p *= width / col.lonSpan
		}
		return p * math.Pi / 4
	default: // opIn
		col := &c.cols[e.field]
		count := 0
		for _, v := range e.values {
			if col.codes == nil {
				count += len(col.span(v, v))
			} else if p := col.posting(v); p != nil {
				count += int(p.GetCardinality())
			}
		}
		return min(1, float64(count)/n)
	}
}

// Eval returns the matching rows. The caller owns the result.
func (c *Columns) Eval(e *Expr) *roaring.Bitmap {
	if e == nil {
		out := roaring.New()
		out.AddRange(0, uint64(c.n))
		return out
	}
	switch e.op {
	case opAnd:
		// The rarest condition first, so that the rest work on fewer rows.
		list := slices.Clone(e.children)
		est := make(map[*Expr]float64, len(list))
		for _, ch := range list {
			est[ch] = c.Estimate(ch)
		}
		slices.SortStableFunc(list, func(a, b *Expr) int { return cmp.Compare(est[a], est[b]) })
		out := c.Eval(list[0])
		for _, ch := range list[1:] {
			if out.IsEmpty() {
				break
			}
			out.And(c.Eval(ch))
		}
		return out
	case opOr:
		out := roaring.New()
		for _, ch := range e.children {
			out.Or(c.Eval(ch))
		}
		return out
	case opNot:
		out := c.Eval(e.children[0])
		out.Flip(0, uint64(c.n))
		return out
	case opRange:
		return c.cols[e.field].rangeRows(e.lo, e.hi, c.n)
	case opGeo:
		out := roaring.New()
		col := &c.cols[e.field]
		for _, r := range col.span(e.latBand()) {
			if Distance(e.lat, e.lon, col.floats[r], col.lons[r]) <= e.radius {
				out.Add(r)
			}
		}
		return out
	default: // opIn
		out := roaring.New()
		col := &c.cols[e.field]
		for _, v := range e.values {
			if col.codes == nil {
				out.Or(col.rangeRows(v, v, c.n))
			} else if p := col.posting(v); p != nil {
				out.Or(p)
			}
		}
		return out
	}
}

// rangeRows adds rows one by one when there are few. For wide ranges it is faster to scan the column in
// row order than to insert rows in value order.
func (c *column) rangeRows(lo, hi schema.Value, n int) *roaring.Bitmap {
	rows := c.span(lo, hi)
	if len(rows) < n/32 {
		out := roaring.New()
		out.AddMany(rows)
		return out
	}
	words := make([]uint64, len(c.valid))
	if c.kind == schema.Int {
		for i, v := range c.ints {
			if v >= lo.I && v <= hi.I {
				words[i/64] |= 1 << (i % 64)
			}
		}
	} else {
		for i, v := range c.floats {
			if v >= lo.F && v <= hi.F {
				words[i/64] |= 1 << (i % 64)
			}
		}
	}
	for i := range words {
		words[i] &= c.valid[i]
	}
	return roaring.FromDense(words, true)
}

const columnsVersion = 1

// Encode returns the durable part.
func (c *Columns) Encode() []byte {
	b := binary.LittleEndian.AppendUint32(nil, columnsVersion)
	b = binary.LittleEndian.AppendUint32(b, uint32(c.n))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(c.cols)))
	for i := range c.cols {
		col := &c.cols[i]
		b = append(b, byte(col.kind))
		b = bin.AppendSlice(b, col.valid)
		if col.codes != nil {
			b = binary.LittleEndian.AppendUint32(b, uint32(len(col.dict)))
			for _, s := range col.dict {
				b = bin.AppendString16(b, s)
			}
			b = bin.AppendSlice(b, col.codes)
		}
		b = bin.AppendSlice(b, col.ints)
		b = bin.AppendSlice(b, col.floats)
		b = bin.AppendSlice(b, col.lons)
	}
	b = bin.AppendSlice(b, c.payloadEnd)
	return append(b, c.payload...)
}

// DecodeColumns reads the durable part and rebuilds the indexes.
func DecodeColumns(s *schema.Schema, b []byte) (*Columns, error) {
	r := bin.NewReader(b)
	version, n, count := r.U32(), int(r.U32()), int(r.U32())
	if r.Err() != nil || version != columnsVersion || count != len(s.Fields) || n > len(b) {
		return nil, fmt.Errorf("filter: columns header: %w", bin.ErrShort)
	}
	c := &Columns{schema: s, n: n, cols: make([]column, count)}
	for i := range c.cols {
		col := &c.cols[i]
		col.kind = schema.Kind(r.U8())
		if col.kind != s.Fields[i].Kind {
			return nil, fmt.Errorf("filter: column %d has kind %d: %w", i, col.kind, bin.ErrShort)
		}
		col.valid = bin.ReadSlice[uint64](r, (n+63)/64)
		switch col.kind {
		case schema.Keyword, schema.Bool:
			size := int(r.U32())
			for range size {
				if r.Err() != nil {
					break
				}
				col.dict = append(col.dict, r.String16())
			}
			col.codes = bin.ReadSlice[uint32](r, n)
			for row, code := range col.codes {
				if int(code) >= len(col.dict) && bit(col.valid, row) {
					return nil, fmt.Errorf("filter: column %d: bad code: %w", i, bin.ErrShort)
				}
			}
		case schema.Int:
			col.ints = bin.ReadSlice[int64](r, n)
		case schema.Float:
			col.floats = bin.ReadSlice[float64](r, n)
		case schema.Geo:
			col.floats = bin.ReadSlice[float64](r, n)
			col.lons = bin.ReadSlice[float64](r, n)
		case schema.Null:
		}
		if err := r.Err(); err != nil {
			return nil, fmt.Errorf("filter: column %d: %w", i, err)
		}
		col.index(n)
	}
	c.payloadEnd = bin.ReadSlice[uint64](r, n)
	c.payload = slices.Clone(r.Bytes(r.Len()))
	if err := r.Err(); err != nil {
		return nil, fmt.Errorf("filter: payload: %w", err)
	}
	last := uint64(0)
	for _, end := range c.payloadEnd {
		if end < last || end > uint64(len(c.payload)) {
			return nil, fmt.Errorf("filter: payload offsets: %w", bin.ErrShort)
		}
		last = end
	}
	return c, nil
}
