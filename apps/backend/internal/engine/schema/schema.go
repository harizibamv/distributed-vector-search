// Package schema describes the typed attributes of a collection's items.
package schema

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"

	"vectordb/internal/engine/bin"
)

// Kind is the type of a field. Its numeric value is stored on disk.
type Kind uint8

// Field types. Null marks a missing value.
const (
	Null    Kind = 0
	Keyword Kind = 1
	Int     Kind = 2
	Float   Kind = 3
	Bool    Kind = 4
	Geo     Kind = 5
)

var kindNames = map[Kind]string{Keyword: "keyword", Int: "int", Float: "float", Bool: "bool", Geo: "geo"}

func (k Kind) String() string { return kindNames[k] }

// ParseKind converts a type name.
func ParseKind(s string) (Kind, error) {
	for k, n := range kindNames {
		if n == s {
			return k, nil
		}
	}
	return Null, fmt.Errorf("%w: unknown field type %q", ErrSchema, s)
}

// Limits.
const (
	MaxFields       = 64
	MaxKeywordBytes = 512
	MaxPayloadBytes = 64 << 10

	// TenantField is the hidden first field of every schema. Each row stores its tenant there.
	TenantField = "_tenant"
)

// Errors.
var (
	ErrSchema = errors.New("invalid schema")
	ErrValue  = errors.New("invalid attribute")
)

// Field is one declared attribute.
type Field struct {
	Name string `json:"name"`
	Kind Kind   `json:"kind"`
}

// Schema is an ordered list of fields. Field 0 is always the tenant.
type Schema struct {
	Fields []Field `json:"fields"`
}

var fieldName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// New checks the declared fields and adds the tenant field.
func New(fields []Field) (*Schema, error) {
	if len(fields) > MaxFields {
		return nil, fmt.Errorf("%w: more than %d fields", ErrSchema, MaxFields)
	}
	s := &Schema{Fields: []Field{{TenantField, Keyword}}}
	for _, f := range fields {
		if !fieldName.MatchString(f.Name) {
			return nil, fmt.Errorf("%w: field name %q", ErrSchema, f.Name)
		}
		if _, ok := kindNames[f.Kind]; !ok {
			return nil, fmt.Errorf("%w: type of field %q", ErrSchema, f.Name)
		}
		if s.Index(f.Name) >= 0 {
			return nil, fmt.Errorf("%w: duplicate field %q", ErrSchema, f.Name)
		}
		s.Fields = append(s.Fields, f)
	}
	return s, nil
}

// Index returns the position of a field, or -1.
func (s *Schema) Index(name string) int {
	return slices.IndexFunc(s.Fields, func(f Field) bool { return f.Name == name })
}

// Value is one attribute value. It is comparable with ==.
type Value struct {
	Kind Kind
	S    string  // Keyword
	I    int64   // Int; Bool as 0 or 1
	F    float64 // Float; latitude for Geo
	G    float64 // longitude for Geo
}

// Constructors.

// KeywordValue returns a keyword.
func KeywordValue(s string) Value { return Value{Kind: Keyword, S: s} }

// IntValue returns an integer.
func IntValue(i int64) Value { return Value{Kind: Int, I: i} }

// FloatValue returns a float.
func FloatValue(f float64) Value { return Value{Kind: Float, F: f} }

// BoolValue returns a bool.
func BoolValue(b bool) Value {
	if b {
		return Value{Kind: Bool, I: 1}
	}
	return Value{Kind: Bool}
}

// GeoValue returns a point.
func GeoValue(lat, lon float64) Value { return Value{Kind: Geo, F: lat, G: lon} }

// Any converts a value for JSON output.
func (v Value) Any() any {
	switch v.Kind {
	case Keyword:
		return v.S
	case Int:
		return v.I
	case Float:
		return v.F
	case Bool:
		return v.I == 1
	case Geo:
		return map[string]float64{"lat": v.F, "lon": v.G}
	case Null:
	}
	return nil
}

// ParseValue reads a JSON value of the given kind.
func ParseValue(k Kind, raw json.RawMessage) (Value, error) {
	bad := func() (Value, error) { return Value{}, fmt.Errorf("%w: expected %s", ErrValue, k) }
	if string(bytes.TrimSpace(raw)) == "null" {
		return Value{}, nil
	}
	switch k {
	case Keyword:
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return bad()
		}
		if len(s) > MaxKeywordBytes {
			return Value{}, fmt.Errorf("%w: keyword longer than %d bytes", ErrValue, MaxKeywordBytes)
		}
		return KeywordValue(s), nil
	case Int:
		var i int64
		if json.Unmarshal(raw, &i) != nil {
			return bad()
		}
		return IntValue(i), nil
	case Float:
		var f float64
		if json.Unmarshal(raw, &f) != nil {
			return bad()
		}
		return FloatValue(f), nil
	case Bool:
		var b bool
		if json.Unmarshal(raw, &b) != nil {
			return bad()
		}
		return BoolValue(b), nil
	case Geo:
		var p struct {
			Lat *float64 `json:"lat"`
			Lon *float64 `json:"lon"`
		}
		if json.Unmarshal(raw, &p) != nil || p.Lat == nil || p.Lon == nil || !ValidPoint(*p.Lat, *p.Lon) {
			return bad()
		}
		return GeoValue(*p.Lat, *p.Lon), nil
	case Null:
	}
	return bad()
}

// ValidPoint checks a latitude and longitude.
func ValidPoint(lat, lon float64) bool {
	return math.Abs(lat) <= 90 && math.Abs(lon) <= 180
}

// Attrs holds an item's attributes: one value per schema field, and the undeclared rest as a JSON
// object. An Attrs is never changed after it is created.
type Attrs struct {
	Values  []Value
	Payload []byte
}

// Tenant returns the owner of the item.
func (a *Attrs) Tenant() string { return a.Values[0].S }

// Patch is a set of attribute changes.
type Patch struct {
	Fields  []FieldValue
	Payload []byte // a JSON object merged into the payload; null removes a key
}

// FieldValue sets one field.
type FieldValue struct {
	Field int
	Value Value
}

func (s *Schema) split(raw json.RawMessage) (map[string]json.RawMessage, []FieldValue, []byte, error) {
	var in map[string]json.RawMessage
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: attributes must be an object", ErrValue)
		}
	}
	if _, ok := in[TenantField]; ok {
		return nil, nil, nil, fmt.Errorf("%w: %q is set by the server", ErrValue, TenantField)
	}
	var fields []FieldValue
	for i, f := range s.Fields {
		if v, ok := in[f.Name]; ok {
			val, err := ParseValue(f.Kind, v)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("field %q: %w", f.Name, err)
			}
			fields = append(fields, FieldValue{i, val})
			delete(in, f.Name)
		}
	}
	var payload []byte
	if len(in) > 0 {
		var err error
		if payload, err = json.Marshal(in); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: payload", ErrValue)
		}
		if len(payload) > MaxPayloadBytes {
			return nil, nil, nil, fmt.Errorf("%w: payload larger than %d bytes", ErrValue, MaxPayloadBytes)
		}
	}
	return in, fields, payload, nil
}

// ParseAttrs reads the attributes of a new item. The tenant comes from the caller, never from raw.
func (s *Schema) ParseAttrs(tenant string, raw json.RawMessage) (*Attrs, error) {
	_, fields, payload, err := s.split(raw)
	if err != nil {
		return nil, err
	}
	a := &Attrs{Values: make([]Value, len(s.Fields)), Payload: payload}
	a.Values[0] = KeywordValue(tenant)
	for _, f := range fields {
		a.Values[f.Field] = f.Value
	}
	return a, nil
}

// ParsePatch reads attribute changes.
func (s *Schema) ParsePatch(raw json.RawMessage) (*Patch, error) {
	_, fields, payload, err := s.split(raw)
	if err != nil {
		return nil, err
	}
	if len(fields) == 0 && payload == nil {
		return nil, fmt.Errorf("%w: the patch is empty", ErrValue)
	}
	return &Patch{Fields: fields, Payload: payload}, nil
}

// Apply returns new attributes with the patch applied.
func (a *Attrs) Apply(p *Patch) *Attrs {
	out := &Attrs{Values: slices.Clone(a.Values), Payload: a.Payload}
	for _, f := range p.Fields {
		if f.Field > 0 && f.Field < len(out.Values) { // the tenant can never be patched
			out.Values[f.Field] = f.Value
		}
	}
	if p.Payload != nil {
		merged := map[string]json.RawMessage{}
		// Both sides were produced by json.Marshal, so they always parse.
		_ = json.Unmarshal(a.Payload, &merged)
		_ = json.Unmarshal(p.Payload, &merged)
		for k, v := range merged {
			if string(v) == "null" {
				delete(merged, k)
			}
		}
		out.Payload = nil
		if len(merged) > 0 {
			out.Payload, _ = json.Marshal(merged) // map keys are sorted, so every replica gets the same bytes
		}
	}
	return out
}

// JSON returns the attributes as one object, without the tenant.
func (s *Schema) JSON(a *Attrs) json.RawMessage {
	out := map[string]any{}
	var rest map[string]json.RawMessage
	_ = json.Unmarshal(a.Payload, &rest)
	for k, v := range rest {
		out[k] = v
	}
	for i, f := range s.Fields {
		if i > 0 && a.Values[i].Kind != Null {
			out[f.Name] = a.Values[i].Any()
		}
	}
	b, _ := json.Marshal(out)
	return b
}

// AppendValue encodes a value.
func AppendValue(b []byte, v Value) []byte {
	b = append(b, byte(v.Kind))
	switch v.Kind {
	case Keyword:
		b = bin.AppendString16(b, v.S)
	case Int, Bool:
		b = binary.LittleEndian.AppendUint64(b, uint64(v.I))
	case Float:
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
	case Geo:
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v.G))
	case Null:
	}
	return b
}

// ReadValue decodes a value and checks its kind.
func (s *Schema) ReadValue(r *bin.Reader, field int) (Value, error) {
	v := Value{Kind: Kind(r.U8())}
	switch v.Kind {
	case Null:
		return v, r.Err()
	case Keyword:
		v.S = r.String16()
	case Int, Bool:
		v.I = int64(r.U64())
	case Float:
		v.F = r.F64()
	case Geo:
		v.F, v.G = r.F64(), r.F64()
	default:
		return Value{}, fmt.Errorf("%w: unknown kind %d", ErrValue, v.Kind)
	}
	if err := r.Err(); err != nil {
		return Value{}, err
	}
	if field >= len(s.Fields) || s.Fields[field].Kind != v.Kind {
		return Value{}, fmt.Errorf("%w: field %d does not hold kind %d", ErrValue, field, v.Kind)
	}
	return v, nil
}

// AppendAttrs encodes attributes.
func AppendAttrs(b []byte, a *Attrs) []byte {
	b = binary.LittleEndian.AppendUint16(b, uint16(len(a.Values)))
	for _, v := range a.Values {
		b = AppendValue(b, v)
	}
	return bin.AppendString(b, string(a.Payload))
}

// ReadAttrs decodes attributes.
func (s *Schema) ReadAttrs(r *bin.Reader) (*Attrs, error) {
	if n := int(r.U16()); n != len(s.Fields) {
		return nil, fmt.Errorf("%w: %d fields, want %d", ErrValue, n, len(s.Fields))
	}
	a := &Attrs{Values: make([]Value, len(s.Fields))}
	for i := range a.Values {
		v, err := s.ReadValue(r, i)
		if err != nil {
			return nil, err
		}
		a.Values[i] = v
	}
	a.Payload = readPayload(r)
	return a, r.Err()
}

func readPayload(r *bin.Reader) []byte {
	if s := r.String(); s != "" {
		return []byte(s)
	}
	return nil
}

// AppendPatch encodes a patch.
func AppendPatch(b []byte, p *Patch) []byte {
	b = binary.LittleEndian.AppendUint16(b, uint16(len(p.Fields)))
	for _, f := range p.Fields {
		b = binary.LittleEndian.AppendUint16(b, uint16(f.Field))
		b = AppendValue(b, f.Value)
	}
	return bin.AppendString(b, string(p.Payload))
}

// ReadPatch decodes a patch.
func (s *Schema) ReadPatch(r *bin.Reader) (*Patch, error) {
	n := int(r.U16())
	if n > len(s.Fields) {
		return nil, fmt.Errorf("%w: patch of %d fields", ErrValue, n)
	}
	p := &Patch{}
	for range n {
		i := int(r.U16())
		v, err := s.ReadValue(r, i)
		if err != nil {
			return nil, err
		}
		p.Fields = append(p.Fields, FieldValue{i, v})
	}
	p.Payload = readPayload(r)
	return p, r.Err()
}
